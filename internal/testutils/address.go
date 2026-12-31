//go:build unix || windows

package testutils

import (
	"net"
	"strconv"

	qt "github.com/frankban/quicktest"
)

// RefusedAddress returns a loopback address that refuses connections. Keep
// its port allocated until cleanup so a parallel test listening on port zero
// cannot receive it between the address lookup and the dial.
func RefusedAddress(c *qt.C) string {
	c.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(bindWithoutListening(c)))
}
