//go:build !failpoints && !acktrace

package main

// failpoint does nothing without the failpoints or acktrace build tag.
func failpoint(string) {}
