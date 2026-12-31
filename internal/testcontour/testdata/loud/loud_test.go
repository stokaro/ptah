//go:build testcontour_fixture

// Package loud prints about a megabyte, more than a pipe holds.
package loud_test

import (
	"strings"
	"testing"
)

func TestTaggedLoud(t *testing.T) {
	line := strings.Repeat("x", 1024)
	for range 1024 {
		t.Log(line)
	}
}
