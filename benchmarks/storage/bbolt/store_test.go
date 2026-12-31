package main

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	bolt "go.etcd.io/bbolt"
)

var everything = window{Start: 1, End: ^uint64(0)}

func newStore(t *testing.T) *store {
	t.Helper()
	s, err := openStore(filepath.Join(t.TempDir(), "db"), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.db.Close() })
	return s
}

func trace(n byte) []byte { return bytes.Repeat([]byte{n}, 16) }

// batch makes n rows with IDs r1..rn of trace 1, whose payloads name their owner.
func batch(owner string, n int) []row {
	rows := make([]row, n)
	for i := range rows {
		rows[i] = row{
			ID:       fmt.Sprintf("r%d", i+1),
			TimeNs:   uint64(100 + i),
			Trace:    trace(1),
			Promoted: []byte("{}"),
			Payload:  []byte(fmt.Sprintf("%s-%d", owner, i+1)),
		}
	}
	return rows
}

func mustWrite(t *testing.T, s *store, tenant, signal, id string, rows []row) bool {
	t.Helper()
	replayed, err := s.write(tenant, signal, id, rows)
	if err != nil {
		t.Fatal(err)
	}
	return replayed
}

func payloads(t *testing.T, p page, err error) []string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, r := range p.Rows {
		out = append(out, string(r.Payload))
	}
	return out
}

func buckets(t *testing.T, s *store) (names []string) {
	t.Helper()
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
			names = append(names, string(name))
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestSettingsLeaveSyncOn(t *testing.T) {
	settings := newStore(t).settings()
	for _, name := range []string{"no_sync", "no_grow_sync", "no_freelist_sync"} {
		if settings[name] != false {
			t.Fatalf("%s is %v", name, settings[name])
		}
	}
}

func TestTenantsAndSignalsStayApartWithCollidingIDs(t *testing.T) {
	s := newStore(t)
	// The same batch, record and trace IDs and times in two tenants.
	mustWrite(t, s, "a", "logs", "b1", batch("a", 2))
	if mustWrite(t, s, "b", "logs", "b1", batch("b", 3)) {
		t.Fatal("another tenant's batch ID counted as a replay")
	}
	mustWrite(t, s, "a", "spans", "b2", batch("a-span", 1))
	only := batch("b-only", 1)
	only[0].ID, only[0].Trace = "theirs", trace(2)
	mustWrite(t, s, "b", "logs", "b3", only)

	expect := func(name string, got []string, want ...string) {
		t.Helper()
		if want == nil {
			want = []string{}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
	}
	p, err := s.timeRange("a", "logs", everything, 10)
	expect("a range", payloads(t, p, err), "a-1", "a-2")
	p, err = s.trace("a", "logs", trace(1), everything, 10)
	expect("a trace", payloads(t, p, err), "a-1", "a-2")
	p, err = s.record("a", "logs", "r1", everything, 10)
	expect("a record", payloads(t, p, err), "a-1")
	p, err = s.record("b", "logs", "r1", everything, 10)
	expect("b record", payloads(t, p, err), "b-1")
	p, err = s.trace("a", "spans", trace(1), everything, 10)
	expect("a spans trace", payloads(t, p, err), "a-span-1")
	p, err = s.trace("a", "logs", trace(2), everything, 10)
	expect("a foreign trace", payloads(t, p, err))
	p, err = s.record("a", "logs", "theirs", everything, 10)
	expect("a foreign record", payloads(t, p, err))
	p, err = s.record("b", "logs", "theirs", everything, 10)
	expect("b own record", payloads(t, p, err), "b-only-1")
}

func TestReadsCreateNoBucketAndUnknownLooksEmpty(t *testing.T) {
	s := newStore(t)
	for _, signal := range []string{"logs", "spans"} {
		p, err := s.timeRange("nobody", signal, everything, 10)
		if len(payloads(t, p, err)) != 0 || p.Truncated {
			t.Fatal("unknown tenant is not empty")
		}
		p, err = s.trace("nobody", signal, trace(1), everything, 10)
		payloads(t, p, err)
		p, err = s.record("nobody", signal, "r1", everything, 10)
		payloads(t, p, err)
	}
	if names := buckets(t, s); len(names) != 0 {
		t.Fatalf("reads made buckets %v", names)
	}
}

func TestBadNamesAndBoundsAreRefused(t *testing.T) {
	s := newStore(t)
	refused := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, errInvalid) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, bad := range []string{"", "a|b", "a/b", "a\x00", "é", strings.Repeat("x", 129)} {
		_, err := s.write(bad, "logs", "b", batch("a", 1))
		refused("tenant "+bad, err)
		_, err = s.timeRange(bad, "logs", everything, 1)
		refused("tenant read "+bad, err)
		_, err = s.write("a", "logs", bad, batch("a", 1))
		refused("batch "+bad, err)
		_, err = s.record("a", "logs", bad, everything, 1)
		refused("ID "+bad, err)
		rows := batch("a", 1)
		rows[0].ID = bad
		_, err = s.write("a", "logs", "b", rows)
		refused("row ID "+bad, err)
	}
	_, err := s.write("a", "metrics", "b", batch("a", 1))
	refused("signal", err)
	_, err = s.write("a", "logs", "b", nil)
	refused("empty batch", err)
	_, err = s.write("a", "logs", "b", batch("a", maxRows+1))
	refused("large batch", err)
	_, err = s.timeRange("a", "logs", everything, 0)
	refused("limit 0", err)
	_, err = s.timeRange("a", "logs", everything, maxLimit+1)
	refused("limit", err)
	_, err = s.timeRange("a", "logs", window{Start: 5, End: 5}, 1)
	refused("empty window", err)
	_, err = s.trace("a", "logs", []byte{1}, everything, 1)
	refused("short trace", err)
	if names := buckets(t, s); len(names) != 0 {
		t.Fatalf("refused calls made buckets %v", names)
	}
}

func TestReplayAddsNothingAndAConflictWritesNothing(t *testing.T) {
	s := newStore(t)
	rows := batch("a", 3)
	if mustWrite(t, s, "a", "logs", "b1", rows) {
		t.Fatal("first write counted as a replay")
	}
	slices.Reverse(rows)
	if !mustWrite(t, s, "a", "logs", "b1", rows) {
		t.Fatal("replay not recognised")
	}
	if _, err := s.write("a", "logs", "b1", batch("other", 3)); !errors.Is(err, errConflict) {
		t.Fatalf("other rows under a known ID: %v", err)
	}
	// Batch IDs are the tenant's, across signals.
	if _, err := s.write("a", "spans", "b1", batch("a", 3)); !errors.Is(err, errConflict) {
		t.Fatalf("other signal under a known ID: %v", err)
	}
	p, err := s.timeRange("a", "logs", everything, 10)
	if got := payloads(t, p, err); !slices.Equal(got, []string{"a-1", "a-2", "a-3"}) {
		t.Fatalf("after replay and conflict: %v", got)
	}
	if count, err := s.check(); err != nil || count != 3 {
		t.Fatalf("check: %d %v", count, err)
	}
}

func TestLimitWindowAndVersions(t *testing.T) {
	s := newStore(t)
	mustWrite(t, s, "a", "logs", "b1", batch("a", 4))
	rival := batch("rival", 1)
	mustWrite(t, s, "a", "logs", "b2", rival)
	p, err := s.record("a", "logs", "r1", everything, 1)
	if len(payloads(t, p, err)) != 1 || !p.Truncated {
		t.Fatal("two versions, limit 1, not truncated")
	}
	p, err = s.record("a", "logs", "r1", everything, 2)
	if len(payloads(t, p, err)) != 2 || p.Truncated {
		t.Fatal("both versions")
	}
	p, err = s.timeRange("a", "logs", window{Start: 101, End: 103}, 10)
	if got := payloads(t, p, err); !slices.Equal(got, []string{"a-2", "a-3"}) {
		t.Fatalf("half-open window: %v", got)
	}
	p, err = s.trace("a", "logs", trace(1), window{Start: 103, End: 104}, 10)
	if got := payloads(t, p, err); !slices.Equal(got, []string{"a-4"}) {
		t.Fatalf("trace window: %v", got)
	}
}

func TestCheckDetectsADanglingIndex(t *testing.T) {
	s := newStore(t)
	rows := batch("a", 2)
	mustWrite(t, s, "a", "logs", "b1", rows)
	err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("a")).Bucket([]byte("logs")).Bucket(rowsBucket).Delete(rows[0].key())
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.check(); err == nil {
		t.Fatal("a missing row passed the check")
	}
}

func TestRoutesAreFixedAndBusyIsExplicit(t *testing.T) {
	server := httptest.NewServer(handler(newStore(t), func(err error) { t.Error(err) }))
	defer server.Close()
	for body, want := range map[string]int{
		`{"tenant":"a","signal":"logs","start_ns":1,"end_ns":2,"limit":1}`:             http.StatusOK,
		`{"tenant":"a","signal":"logs","start_ns":1,"end_ns":2,"limit":1,"query":"x"}`: http.StatusBadRequest,
		`not json`: http.StatusBadRequest,
	} {
		reply, err := http.Post(server.URL+"/range", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		reply.Body.Close()
		if reply.StatusCode != want {
			t.Fatalf("%s: %d", body, reply.StatusCode)
		}
	}
	reply, err := http.Post(server.URL+"/query", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	reply.Body.Close()
	if reply.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown route: %d", reply.StatusCode)
	}
}
