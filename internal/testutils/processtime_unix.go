//go:build unix

package testutils

import (
	"syscall"
	"time"
)

// processTime is the processor time this process has spent, in its own code and
// in the kernel on its behalf.
func processTime() time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		panic(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
