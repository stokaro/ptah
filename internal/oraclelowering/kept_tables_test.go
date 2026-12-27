package oraclelowering_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/internal/oraclelowering"
)

// keptDeclaration declares the table BASE, the materialized view MV and one
// table more.
func keptDeclaration(table string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:            []schemamodel.Table{{Name: "base", StructName: "Base"}, {Name: table, StructName: "Kept"}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: "mv", Body: "SELECT id FROM base"}},
	}
}

func lowerKept(c *qt.C, table string, current *catalog.Database) (*schemamodel.Database, error) {
	c.Helper()
	return oraclelowering.Service{}.LowerDesired(c.Context(), schemapreparation.LoweringRequest{
		Target: "oracle", Desired: keptDeclaration(table), Current: current, Semantics: accountNames(),
	})
}

// TestLowerDesired_KeptTable_FailurePath refuses a table only another statement
// creates, and says which.
func TestLowerDesired_KeptTable_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{name: "the log of a materialized view", table: "MLOG$_BASE", want: `table MLOG\$_BASE: .*; create the log with CREATE MATERIALIZED VIEW LOG ON BASE, and remove its CREATE TABLE .*`},
		{name: "its name in lower case", table: "mlog$_base", want: `table MLOG\$_BASE: .*`},
		{name: "the update log of a materialized view", table: "USLOG$_MV", want: `table USLOG\$_MV: .*; create the view FOR UPDATE, and remove .*`},
		{name: "the overflow of an index-organized table", table: "SYS_IOT_OVER_73001", want: `table SYS_IOT_OVER_73001: .* with ORGANIZATION INDEX, and remove .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := lowerKept(c, test.table, &catalog.Database{Tables: []catalog.Table{{Name: "BASE"}}})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestLowerDesired_KeptTable_HappyPath leaves alone a table the database holds,
// whoever made it, a name the user may have chosen, and a schema compared with
// no database.
func TestLowerDesired_KeptTable_HappyPath(t *testing.T) {
	unread := objectidentity.NewBuilder(accountNames()).TablePartsVerbatim("", "MLOG$_BASE")
	tests := []struct {
		name    string
		table   string
		current *catalog.Database
	}{
		{name: "held as a table", table: "MLOG$_BASE", current: &catalog.Database{Tables: []catalog.Table{{Name: "MLOG$_BASE"}}}},
		{name: "held for another object", table: "MLOG$_BASE", current: &catalog.Database{UnreadTables: []catalog.UnreadTable{{Identity: unread, Reason: "a log", Kept: true}}}},
		{name: "no table of the rest of the name", table: "MLOG$_X", current: &catalog.Database{}},
		{name: "no database", table: "MLOG$_BASE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := lowerKept(c, test.table, test.current)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, keptDeclaration(test.table))
		})
	}
}
