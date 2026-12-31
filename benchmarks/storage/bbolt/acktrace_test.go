//go:build acktrace && !failpoints

package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestCommitMarkers(t *testing.T) {
	s, err := openStore(filepath.Join(t.TempDir(), "db"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	marked := func(payload string) (string, error) {
		read, write, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer read.Close()
		markerFD = int(write.Fd())
		defer func() { markerFD = 2 }()
		_, writeErr := s.write("t", "logs", "b", []row{{ID: "r", TimeNs: 1, Payload: []byte(payload)}})
		write.Close()
		out, err := io.ReadAll(read)
		if err != nil {
			t.Fatal(err)
		}
		return string(out), writeErr
	}
	got, err := marked("one")
	want := "ACKTRACE mid-transaction\nACKTRACE before-commit\nACKTRACE on-commit\nACKTRACE after-commit\n"
	if err != nil || got != want {
		t.Fatalf("first write: %q, %v", got, err)
	}
	got, err = marked("other")
	if !errors.Is(err, errConflict) || got != "" {
		t.Fatalf("refused write: %q, %v", got, err)
	}
}
