//go:build unix || windows

package testutils

import (
	"net"
	"strconv"

	qt "github.com/frankban/quicktest"
)

// RefusedAddress is a loopback address that refuses every connection for as
// long as the test runs. A socket is bound to its port and never listens, so
// a dial is refused and no other socket can take the port. A port read off a
// listener and then closed is free again at once, and a fake server another
// parallel test starts on 127.0.0.1:0 could be given it; the dial then reaches
// that server and is not refused.
func RefusedAddress(c *qt.C) string {
	c.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(bindWithoutListening(c)))
}
