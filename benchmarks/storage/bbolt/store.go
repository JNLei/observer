// The bbolt layout and its four fixed operations. There is no caller-supplied
// key, prefix or query: every key is built here from checked, typed values.
//
//	<tenant>/batches          batch ID -> digest of the whole batch
//	<tenant>/<signal>/rows    time(8) | id | 0 | sha256(payload) -> promoted, payload
//	<tenant>/<signal>/trace   trace(16) | time(8) | id | 0 | digest -> row key
//	<tenant>/<signal>/id      id | 0 | time(8) | digest -> row key
//
// Payloads are opaque. Versions of one record ID that differ are all kept, and
// identical rows share one key. Batch markers are never removed.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	maxRows  = 1000
	maxLimit = 1000
	// Raw row bytes of one page. Base64 in JSON stays under the adapter's
	// 16 MiB reply cap.
	maxPageBytes = 11 << 20
	maxTenant    = 64
	maxName      = 128
)

var (
	errInvalid  = errors.New("invalid request")
	errConflict = errors.New("batch ID already names other rows")
	errTooLarge = errors.New("page too large")
	errCommit   = errors.New("commit failed")

	batchesBucket = []byte("batches")
	rowsBucket    = []byte("rows")
	traceBucket   = []byte("trace")
	idBucket      = []byte("id")
)

type row struct {
	ID       string `json:"id"`
	TimeNs   uint64 `json:"time_ns"`
	Trace    []byte `json:"trace,omitempty"`
	Promoted []byte `json:"promoted"`
	Payload  []byte `json:"payload"`
}

type page struct {
	Rows      []row `json:"rows"`
	Truncated bool  `json:"truncated"`
}

type window struct {
	Start uint64 `json:"start_ns"`
	End   uint64 `json:"end_ns"`
}

type store struct{ db *bolt.DB }

// openStore leaves NoSync, NoGrowSync and NoFreelistSync at false: a successful
// Update has then asked for its data pages and its meta page to be synced.
func openStore(path string, readOnly bool) (*store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{
		Timeout:      5 * time.Second,
		ReadOnly:     readOnly,
		FreelistType: bolt.FreelistArrayType,
	})
	if err != nil {
		return nil, err
	}
	return &store{db}, nil
}

func (s *store) settings() map[string]any {
	return map[string]any{
		"no_sync":          s.db.NoSync,
		"no_grow_sync":     s.db.NoGrowSync,
		"no_freelist_sync": s.db.NoFreelistSync,
		"freelist":         string(s.db.FreelistType),
		"page_size":        s.db.Info().PageSize,
	}
}

// plainName is the adapter contract's rule, checked again here.
func plainName(value string, max int) bool {
	if value == "" || len(value) > max {
		return false
	}
	for _, b := range []byte(value) {
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9', b == '-', b == '_':
		default:
			return false
		}
	}
	return true
}

func scope(tenant, signal string) error {
	if !plainName(tenant, maxTenant) || (signal != "logs" && signal != "spans") {
		return errInvalid
	}
	return nil
}

func be8(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }

func (r *row) suffix() []byte {
	digest := sha256.Sum256(r.Payload)
	out := append([]byte(r.ID), 0)
	return append(out, digest[:]...)
}

func (r *row) key() []byte { return append(be8(r.TimeNs), r.suffix()...) }

func (r *row) idKey() []byte {
	digest := sha256.Sum256(r.Payload)
	out := append([]byte(r.ID), 0)
	out = append(out, be8(r.TimeNs)...)
	return append(out, digest[:]...)
}

func (r *row) value() []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(r.Promoted)))
	out = append(out, r.Promoted...)
	return append(out, r.Payload...)
}

// decode copies out of the database: bbolt's memory is valid only inside the
// transaction.
func decode(key, value []byte) (row, error) {
	corrupt := errors.New("corrupt row")
	if len(key) < 8+1+sha256.Size || len(value) < 4 {
		return row{}, corrupt
	}
	n := int(binary.BigEndian.Uint32(value))
	if n < 0 || n > len(value)-4 {
		return row{}, corrupt
	}
	return row{
		ID:       string(key[8 : len(key)-1-sha256.Size]),
		TimeNs:   binary.BigEndian.Uint64(key),
		Promoted: bytes.Clone(value[4 : 4+n]),
		Payload:  bytes.Clone(value[4+n:]),
	}, nil
}

// batchDigest does not depend on the order of the rows.
func batchDigest(signal string, rows []row) []byte {
	each := make([][]byte, len(rows))
	for i, r := range rows {
		h := sha256.New()
		for _, part := range [][]byte{[]byte(r.ID), be8(r.TimeNs), r.Trace, r.Promoted, r.Payload} {
			h.Write(be8(uint64(len(part))))
			h.Write(part)
		}
		each[i] = h.Sum(nil)
	}
	slices.SortFunc(each, bytes.Compare)
	h := sha256.New()
	h.Write([]byte(signal))
	h.Write([]byte{0})
	for _, digest := range each {
		h.Write(digest)
	}
	return h.Sum(nil)
}

func validRows(rows []row) error {
	if len(rows) == 0 || len(rows) > maxRows {
		return errInvalid
	}
	for _, r := range rows {
		if !plainName(r.ID, maxName) || r.TimeNs == 0 || (len(r.Trace) != 0 && len(r.Trace) != 16) || len(r.Payload) == 0 {
			return errInvalid
		}
	}
	return nil
}

func putRow(rows, traces, ids *bolt.Bucket, r *row) error {
	key := r.key()
	if err := rows.Put(key, r.value()); err != nil {
		return err
	}
	if len(r.Trace) == 16 {
		index := append(bytes.Clone(r.Trace), key...)
		if err := traces.Put(index, key); err != nil {
			return err
		}
	}
	return ids.Put(r.idKey(), key)
}

func signalBuckets(tenant *bolt.Bucket, signal string) (rows, traces, ids *bolt.Bucket, err error) {
	parent, err := tenant.CreateBucketIfNotExists([]byte(signal))
	if err != nil {
		return nil, nil, nil, err
	}
	for _, each := range []struct {
		name []byte
		to   **bolt.Bucket
	}{{rowsBucket, &rows}, {traceBucket, &traces}, {idBucket, &ids}} {
		if *each.to, err = parent.CreateBucketIfNotExists(each.name); err != nil {
			return nil, nil, nil, err
		}
	}
	return rows, traces, ids, nil
}

// write stores the rows, both indexes and the batch marker in one transaction.
// It returns only after bbolt's commit returned. replayed says the marker was
// already there, and then nothing was written.
func (s *store) write(tenant, signal, batch string, rows []row) (replayed bool, err error) {
	if scope(tenant, signal) != nil || !plainName(batch, maxName) || validRows(rows) != nil {
		return false, errInvalid
	}
	digest := batchDigest(signal, rows)
	// Set when the function succeeded, so that a later error is the commit's.
	committing := false
	err = s.db.Update(func(tx *bolt.Tx) error {
		traceCommit(tx)
		err := func() error {
			root, err := tx.CreateBucketIfNotExists([]byte(tenant))
			if err != nil {
				return err
			}
			batches, err := root.CreateBucketIfNotExists(batchesBucket)
			if err != nil {
				return err
			}
			if known := batches.Get([]byte(batch)); known != nil {
				if !bytes.Equal(known, digest) {
					return errConflict
				}
				replayed = true
				return nil
			}
			dataRows, traces, ids, err := signalBuckets(root, signal)
			if err != nil {
				return err
			}
			for i := range rows {
				if err := putRow(dataRows, traces, ids, &rows[i]); err != nil {
					return err
				}
				if i == 0 {
					failpoint("mid-transaction")
				}
			}
			if err := batches.Put([]byte(batch), digest); err != nil {
				return err
			}
			failpoint("before-commit")
			return nil
		}()
		committing = err == nil
		return err
	})
	if err != nil {
		if committing {
			err = fmt.Errorf("%w: %v", errCommit, err)
		}
		return false, err
	}
	failpoint("after-commit")
	return replayed, nil
}

// read collects up to limit rows of one tenant and signal from one index, from
// prefix+start while the key has the prefix and its time is before end. Reads
// never create a bucket: an unknown tenant looks like an empty one.
func (s *store) read(tenant, signal string, index, prefix []byte, w window, limit int) (page, error) {
	out := page{Rows: []row{}}
	if scope(tenant, signal) != nil || w.Start >= w.End || limit < 1 || limit > maxLimit {
		return out, errInvalid
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		root := tx.Bucket([]byte(tenant))
		if root == nil {
			return nil
		}
		parent := root.Bucket([]byte(signal))
		if parent == nil {
			return nil
		}
		data, from := parent.Bucket(rowsBucket), parent.Bucket(index)
		if data == nil || from == nil {
			return errors.New("missing bucket")
		}
		size := 0
		cursor := from.Cursor()
		first := append(bytes.Clone(prefix), be8(w.Start)...)
		for k, v := cursor.Seek(first); k != nil && bytes.HasPrefix(k, prefix); k, v = cursor.Next() {
			if len(k) < len(prefix)+8 {
				return errors.New("corrupt key")
			}
			if binary.BigEndian.Uint64(k[len(prefix):]) >= w.End {
				break
			}
			if len(out.Rows) == limit {
				out.Truncated = true
				break
			}
			key, value := k, v
			if !bytes.Equal(index, rowsBucket) {
				key, value = v, data.Get(v)
			}
			found, err := decode(key, value)
			if err != nil {
				return err
			}
			if size += len(found.Promoted) + len(found.Payload) + len(found.ID); size > maxPageBytes {
				return errTooLarge
			}
			out.Rows = append(out.Rows, found)
		}
		return nil
	})
	return out, err
}

func (s *store) timeRange(tenant, signal string, w window, limit int) (page, error) {
	return s.read(tenant, signal, rowsBucket, nil, w, limit)
}

func (s *store) trace(tenant, signal string, trace []byte, w window, limit int) (page, error) {
	if len(trace) != 16 {
		return page{}, errInvalid
	}
	return s.read(tenant, signal, traceBucket, trace, w, limit)
}

func (s *store) record(tenant, signal, id string, w window, limit int) (page, error) {
	if !plainName(id, maxName) {
		return page{}, errInvalid
	}
	return s.read(tenant, signal, idBucket, append([]byte(id), 0), w, limit)
}

// check runs bbolt's own page consistency check, then holds every index to its
// rows.
func (s *store) check() (rows int, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		var problems []error
		for problem := range tx.Check() {
			problems = append(problems, problem)
		}
		if len(problems) > 0 {
			return errors.Join(problems...)
		}
		return tx.ForEach(func(_ []byte, tenant *bolt.Bucket) error {
			for _, signal := range []string{"logs", "spans"} {
				parent := tenant.Bucket([]byte(signal))
				if parent == nil {
					continue
				}
				data := parent.Bucket(rowsBucket)
				count := func(b *bolt.Bucket, each func(k, v []byte) error) (n int, err error) {
					err = b.ForEach(func(k, v []byte) error { n++; return each(k, v) })
					return n, err
				}
				inRows, err := count(data, func(k, v []byte) error {
					found, err := decode(k, v)
					if err != nil {
						return err
					}
					if !bytes.Equal(k, found.key()) || parent.Bucket(idBucket).Get(found.idKey()) == nil {
						return errors.New("row without its ID index entry")
					}
					return nil
				})
				if err != nil {
					return err
				}
				dangling := func(_, key []byte) error {
					if data.Get(key) == nil {
						return errors.New("index entry without its row")
					}
					return nil
				}
				inIDs, err := count(parent.Bucket(idBucket), dangling)
				if err != nil {
					return err
				}
				if _, err := count(parent.Bucket(traceBucket), dangling); err != nil {
					return err
				}
				if inIDs != inRows {
					return fmt.Errorf("%d rows, %d ID index entries", inRows, inIDs)
				}
				rows += inRows
			}
			return nil
		})
	})
	return rows, err
}
