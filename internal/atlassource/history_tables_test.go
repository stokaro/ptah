package atlassource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlassource"
)

// historyState is a state of kind that holds the Atlas history table, on both
// of its forms, beside the table q.
func historyState(kind atlassource.Kind) atlassource.State {
	return atlassource.State{
		Kind: kind,
		Schema: &schemamodel.Database{Tables: []schemamodel.Table{
			{Name: "atlas_schema_revisions", StructName: "R"}, {Name: "q", StructName: "Q"},
		}},
		DB: &catalog.Database{Tables: []catalog.Table{{Name: "atlas_schema_revisions"}, {Name: "q"}}},
	}
}

func stateTables(state atlassource.State) (declared, read []string) {
	for _, table := range state.Schema.Tables {
		declared = append(declared, table.Name)
	}
	for _, table := range state.DB.Tables {
		read = append(read, table.Name)
	}
	return declared, read
}

// A schema taken from a database, to push it as an artifact or to diff a
// directory with it, does not ask for the history of that database. Any other
// source declares what it holds.
func TestState_WithoutHistoryTables(t *testing.T) {
	tests := []struct {
		name string
		kind atlassource.Kind
		want []string
	}{
		{name: "a database", kind: atlassource.KindDatabase, want: []string{"q"}},
		{name: "a schema file", kind: atlassource.KindLocalFile, want: []string{"atlas_schema_revisions", "q"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := historyState(test.kind).WithoutHistoryTables(selectext.None(), platform.SQLite)

			c.Assert(err, qt.IsNil)
			declared, read := stateTables(got)
			c.Assert(declared, qt.DeepEquals, test.want)
			c.Assert(read, qt.DeepEquals, test.want)
		})
	}
}
