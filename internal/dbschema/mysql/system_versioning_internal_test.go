package mysql

// White-box testing required: the refusal is decided over the table list
// readTables builds, and the exported Reader reaches that list only through a
// complete catalog read of a server, which the engine test under integration/
// drives.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/readscope"
)

// systemVersionedRead is a read of the database app holding the ordinary
// table plain and the system-versioned table sv.
var systemVersionedRead = []catalog.Table{
	{Name: "plain", Type: "BASE TABLE"},
	{Name: "sv", Type: systemVersionedTableType},
}

// leavesOut is a selector that keeps no object of a read.
func leavesOut(read readscope.Read) []bool { return make([]bool, len(read.Objects)) }

func TestRefuseSystemVersionedTables_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := refuseSystemVersionedTables(t.Context(), platform.MariaDB, "app", "app", systemVersionedRead)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `unsupported feature: table "app.sv" is system-versioned \(WITH SYSTEM VERSIONING\), `+
		`which Ptah does not model; leave the table out of the run with --exclude`)
}

func TestRefuseSystemVersionedTables_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		tables []catalog.Table
	}{
		{name: "only ordinary tables", ctx: t.Context(), tables: systemVersionedRead[:1]},
		{name: "a selector leaves the table out", ctx: readscope.Selecting(t.Context(), leavesOut), tables: systemVersionedRead},
		{name: "the run reads no tables", ctx: readscope.Without(t.Context(), readscope.Tables), tables: systemVersionedRead},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := refuseSystemVersionedTables(test.ctx, platform.MariaDB, "app", "app", test.tables)

			c.Assert(err, qt.IsNil)
		})
	}
}
