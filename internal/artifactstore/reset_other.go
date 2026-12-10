//go:build !windows

package artifactstore

import (
	"errors"
	"syscall"
)

// connectionReset reports whether err says the peer reset the connection.
func connectionReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET)
}
