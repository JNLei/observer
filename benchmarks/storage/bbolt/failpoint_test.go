//go:build failpoints

package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const rowsInBatch = 5

// perRow is the negative control: one transaction for each row, so a kill in
// the middle leaves part of the batch. It exists only in this test.
func perRow(s *store, rows []row) error {
	for i := range rows {
		err := s.db.Update(func(tx *bolt.Tx) error {
			root, err := tx.CreateBucketIfNotExists([]byte("a"))
			if err != nil {
				return err
			}
			data, traces, ids, err := signalBuckets(root, "logs")
			if err != nil {
				return err
			}
			return putRow(data, traces, ids, &rows[i])
		})
		if err != nil {
			return err
		}
		if i == 1 {
			failpoint("per-row")
		}
	}
	return nil
}

// TestCrashWriter is the process that gets killed. It does nothing on its own.
func TestCrashWriter(t *testing.T) {
	path := os.Getenv("BBOLT_CRASH_DB")
	if path == "" {
		t.Skip("run by the crash tests")
	}
	s, err := openStore(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("BBOLT_FAILPOINT") == "per-row" {
		err = perRow(s, batch("a", rowsInBatch))
	} else {
		_, err = s.write("a", "logs", "crash", batch("a", rowsInBatch))
	}
	t.Fatalf("outlived its failpoint: %v", err)
}

// crash writes a batch in a child process that SIGKILLs itself at point, then
// opens what it left.
func crash(t *testing.T, point string) *store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	s, err := openStore(path, false)
	if err != nil {
		t.Fatal(err)
	}
	// An acknowledged batch of another tenant that must survive.
	mustWrite(t, s, "bystander", "logs", "kept", batch("bystander", 2))
	s.db.Close()

	child := exec.Command(os.Args[0], "-test.run=^TestCrashWriter$", "-test.timeout=20s")
	child.Env = []string{"BBOLT_CRASH_DB=" + path, "BBOLT_FAILPOINT=" + point}
	child.WaitDelay = 30 * time.Second
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("child: %v\n%s", err, output)
	}
	status := exit.Sys().(syscall.WaitStatus)
	if !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("child was not killed: %v\n%s", err, output)
	}

	s, err = openStore(path, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.db.Close() })
	p, err := s.timeRange("bystander", "logs", everything, 10)
	if len(payloads(t, p, err)) != 2 {
		t.Fatal("the bystander's batch is not whole")
	}
	return s
}

// wholeness is the detector: "absent", "whole" or "partial".
func wholeness(t *testing.T, s *store) string {
	t.Helper()
	ranged, err := s.timeRange("a", "logs", everything, 100)
	byTime := len(payloads(t, ranged, err))
	traced, err := s.trace("a", "logs", trace(1), everything, 100)
	byTrace := len(payloads(t, traced, err))
	if byTime != byTrace {
		return "partial"
	}
	switch byTime {
	case 0:
		return "absent"
	case rowsInBatch:
		return "whole"
	default:
		return "partial"
	}
}

func killAndReplay(t *testing.T, point, want string, wantReplayed bool) {
	t.Helper()
	s := crash(t, point)
	// Compared before anything is written again.
	if got := wholeness(t, s); got != want {
		t.Fatalf("after a kill at %s the batch is %s, want %s", point, got, want)
	}
	if _, err := s.check(); err != nil {
		t.Fatal(err)
	}
	replayed := mustWrite(t, s, "a", "logs", "crash", batch("a", rowsInBatch))
	if replayed != wantReplayed {
		t.Fatalf("replayed = %v after a kill at %s", replayed, point)
	}
	if got := wholeness(t, s); got != "whole" {
		t.Fatalf("after replay the batch is %s", got)
	}
}

func TestKillInsideTheTransactionLeavesNothing(t *testing.T) {
	killAndReplay(t, "mid-transaction", "absent", false)
	killAndReplay(t, "before-commit", "absent", false)
}

func TestKillAfterCommitBeforeReplyKeepsTheBatch(t *testing.T) {
	killAndReplay(t, "after-commit", "whole", true)
}

func TestControlOneTransactionPerRowIsDetected(t *testing.T) {
	s := crash(t, "per-row")
	if got := wholeness(t, s); got != "partial" {
		t.Fatalf("the detector called a torn batch %s", got)
	}
}
