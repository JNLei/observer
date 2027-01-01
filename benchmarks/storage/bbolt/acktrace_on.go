//go:build acktrace && !failpoints

package main

import (
	"syscall"

	bolt "go.etcd.io/bbolt"
)

// markerFD is stderr. A test points it at a pipe.
var markerFD = 2

// failpoint marks the point with one unbuffered write(2), so that a system call
// trace shows where the store was between bbolt's syncs and the reply. It kills
// nothing.
func failpoint(name string) {
	line := []byte("ACKTRACE " + name + "\n")
	if n, err := syscall.Write(markerFD, line); err != nil || n != len(line) {
		panic("acktrace marker not written")
	}
}

// traceCommit marks the successful commit: bbolt runs the handler inside
// Update, after both syncs and only when neither failed.
func traceCommit(tx *bolt.Tx) {
	tx.OnCommit(func() { failpoint("on-commit") })
}
