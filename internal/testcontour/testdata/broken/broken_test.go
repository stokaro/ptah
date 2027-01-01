//go:build testcontour_fixture

// Package broken does not compile, for the test of a listing that fails.
package broken_test

import "testing"

func TestTaggedBroken(_ *testing.T) {
	var n int = "text"
	_ = n
}
