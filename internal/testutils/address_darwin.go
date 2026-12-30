package testutils

import (
	"net"
	"time"

	qt "github.com/frankban/quicktest"
)

// Darwin silently drops connection attempts on a bound, unconnected socket.
// Holding the client end of a loopback connection reserves its local port
// for the test while the kernel actively refuses new connections to it.
func bindWithoutListening(c *qt.C) int {
	c.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	defer listener.Close()
	client, err := net.DialTimeout("tcp4", listener.Addr().String(), 5*time.Second)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = client.Close() })
	peer, err := listener.Accept()
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = peer.Close() })
	local, ok := client.LocalAddr().(*net.TCPAddr)
	c.Assert(ok, qt.IsTrue)
	return local.Port
}
