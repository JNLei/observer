//go:build !failpoints

package main

// failpoint does nothing without the failpoints build tag.
func failpoint(string) {}
