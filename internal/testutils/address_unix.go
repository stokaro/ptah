//go:build unix && !darwin

package testutils

import (
	"syscall"

	qt "github.com/frankban/quicktest"
)

// bindWithoutListening binds a TCP socket to a loopback port the kernel
// chooses and returns the port. The socket is closed when the test ends. It
// never listens, so a connection to the port is refused, and it was bound
// without SO_REUSEADDR, so no other socket can bind the port while it is held.
func bindWithoutListening(c *qt.C) int {
	c.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	c.Assert(err, qt.IsNil)
	syscall.CloseOnExec(fd)
	c.Cleanup(func() { _ = syscall.Close(fd) })
	c.Assert(syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}), qt.IsNil)
	bound, err := syscall.Getsockname(fd)
	c.Assert(err, qt.IsNil)
	inet, ok := bound.(*syscall.SockaddrInet4)
	c.Assert(ok, qt.IsTrue, qt.Commentf("bound to %#v", bound))
	return inet.Port
}
