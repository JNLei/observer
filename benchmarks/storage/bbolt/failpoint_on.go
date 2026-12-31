//go:build failpoints

package main

import (
	"os"
	"syscall"
)

// failpoint kills this process when BBOLT_FAILPOINT names the point.
func failpoint(name string) {
	if os.Getenv("BBOLT_FAILPOINT") == name {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
}
