//go:build unix || windows

package dbcontainer

import (
	"os"
	"os/signal"
	"syscall"
)

// failWritesToAClosedPipe makes a write to a closed pipe return an error until
// the function it returns is called. Without a receiver for SIGPIPE such a
// write ends the process, and the container would stay.
func failWritesToAClosedPipe() (restore func()) {
	closedPipe := make(chan os.Signal, 1)
	signal.Notify(closedPipe, syscall.SIGPIPE)
	return func() { signal.Stop(closedPipe) }
}
