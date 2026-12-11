//go:build !windows

package artifactstore

import (
	"errors"
	"syscall"
)

// connectionReset reports whether err says the connection was reset or
// aborted under an open read or write.
func connectionReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED)
}
