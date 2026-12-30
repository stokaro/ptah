//go:build unix || windows

package testutils_test

import (
	"net"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/testutils"
)

// TestRefusedAddressHoldsItsPort holds the property the refused-dial tests
// rest on: for as long as the test runs, no listener can take the port of a
// refused address, so a fake server another parallel test starts cannot be
// given it and answer the dial.
func TestRefusedAddressHoldsItsPort(t *testing.T) {
	t.Parallel()
	c := qt.New(t)
	address := testutils.RefusedAddress(c)

	listener, err := net.Listen("tcp", address)

	c.Assert(err, qt.IsNotNil)
	c.Assert(listener, qt.IsNil)
}
