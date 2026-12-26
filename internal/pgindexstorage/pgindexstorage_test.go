package pgindexstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgindexstorage"
)

// TestHasCompatibleSlot pins the one parameter the Atlas-compatible document
// has an attribute for.
func TestHasCompatibleSlot(t *testing.T) {
	tests := []struct {
		name  string
		param string
		want  bool
	}{
		{name: "pages_per_range has an attribute", param: "pages_per_range", want: true},
		{name: "fillfactor has none", param: "fillfactor", want: false},
		{name: "m has none", param: "m", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(pgindexstorage.HasCompatibleSlot(test.param), qt.Equals, test.want)
		})
	}
}
