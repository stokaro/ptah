//go:build !unix

package testutils

import "time"

var started = time.Now()

// processTime is the time since the process started. Windows counts processor
// time in steps of some 15 milliseconds, which is more than a run may take.
func processTime() time.Duration { return time.Since(started) }
