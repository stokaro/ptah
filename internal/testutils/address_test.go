//go:build unix || windows

package testutils_test

import (
	"net"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/testutils"
)

// TestRefusedAddressHoldsItsPort checks both exclusive port allocation and
// active refusal. A socket that silently drops incoming connections fails.
func TestRefusedAddressHoldsItsPort(t *testing.T) {
	t.Parallel()
	c := qt.New(t)
	address := testutils.RefusedAddress(c)

	listener, err := exclusiveListen(t.Context(), address)

	c.Assert(err, qt.IsNotNil)
	c.Assert(listener, qt.IsNil)
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	c.Assert(conn, qt.IsNil)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, testutils.RefusedConnection)
}
