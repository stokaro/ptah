//go:build windows

package artifactstore

import (
	"errors"
	"syscall"
)

// connectionReset reports whether err says the connection was reset or
// aborted under an open read or write. Windows Sockets reports these as
// WSAECONNRESET and WSAECONNABORTED, which syscall.ECONNRESET and
// syscall.ECONNABORTED do not match. A TLS handshake the server ends is
// WSAECONNABORTED on Windows and EOF elsewhere.
func connectionReset(err error) bool {
	return errors.Is(err, syscall.WSAECONNRESET) || errors.Is(err, syscall.WSAECONNABORTED) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED)
}
