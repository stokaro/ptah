package pgscratch_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/scratchdb/pgscratch"
)

// TestDrop_FailurePath refuses a name a scratch database is never given
// before it touches the connection, which is nil here.
func TestDrop_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		database string
	}{
		{name: "a quote", database: "odd'name"},
		{name: "the block's dollar-quote tag", database: "x$ptah$y"},
		{name: "a double quote", database: `x"y`},
		{name: "a backslash", database: `x\y`},
		{name: "an uppercase letter", database: "Ptah_scratch"},
		{name: "a space", database: "ptah scratch"},
		{name: "an empty name", database: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := pgscratch.Drop(context.Background(), nil, test.database)

			c.Assert(err, qt.ErrorIs, pgscratch.ErrNameNotGenerated)
		})
	}
}
