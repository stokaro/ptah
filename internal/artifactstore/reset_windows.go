//go:build windows

package artifactstore

import (
	"errors"
	"syscall"
)

// connectionReset reports whether err says the peer reset the connection.
// Windows Sockets reports a reset as WSAECONNRESET, which syscall.ECONNRESET
// does not match.
func connectionReset(err error) bool {
	return errors.Is(err, syscall.WSAECONNRESET) || errors.Is(err, syscall.ECONNRESET)
}
