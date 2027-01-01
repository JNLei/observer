//go:build !acktrace || failpoints

package main

import bolt "go.etcd.io/bbolt"

// traceCommit does nothing outside the acktrace build.
func traceCommit(*bolt.Tx) {}
