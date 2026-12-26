package atlasfilter_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

// unlistedSchemaRow is a selector, the tables it keeps, sorted by name, and the
// selectors reported as naming nothing.
type unlistedSchemaRow struct {
	name          string
	pattern       string
	wantTables    []string
	wantUnmatched []string
}

// unlistedSchemaRows name the schema main of a state that does not list it, by
// every spelling that means the schema, and its tables by the ones that mean
// them. A table in another schema stays whatever is said about main.
var unlistedSchemaRows = []unlistedSchemaRow{
	{name: "a table and the schema with one name", pattern: "main", wantTables: []string{"aux.users", "users"}},
	{name: "a glob, which meets every qualified name", pattern: "m*", wantTables: []string{"aux.users"}},
	{name: "the schema by type", pattern: "main[type=schema]", wantTables: []string{"aux.users"}},
	{name: "everything in the schema", pattern: "main.*", wantTables: []string{"aux.users"}},
	{name: "a table of the schema", pattern: "main.users", wantTables: []string{"aux.users", "main"}},
	{name: "a table with the name of the schema", pattern: "main[type=table]", wantTables: []string{"aux.users", "users"}},
	{name: "another schema", pattern: "aux.*", wantTables: []string{"main", "users"}},
	{
		name: "a schema nothing is in", pattern: "other",
		wantTables: []string{"aux.users", "main", "users"}, wantUnmatched: []string{"other"},
	},
}

// TestExcludeDatabase_ReachesADefaultSchemaTheReadDoesNotList filters the read
// of an SQLite file, which reports no schema main.
func TestExcludeDatabase_ReachesADefaultSchemaTheReadDoesNotList(t *testing.T) {
	for _, test := range unlistedSchemaRows {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := &catalog.Database{
				Tables:  []catalog.Table{{Name: "users"}, {Name: "main"}, {Schema: "aux", Name: "users"}},
				Indexes: []catalog.Index{{TableName: "users", Name: "users_by_id"}},
			}

			got, report, err := atlasfilter.ExcludeDatabaseReport(selectext.None(), state, []string{test.pattern}, "main")

			c.Assert(err, qt.IsNil)
			names := tableNames(got.Tables)
			slices.Sort(names)
			c.Assert(names, qt.DeepEquals, test.wantTables)
			c.Assert(report.Unmatched, qt.DeepEquals, test.wantUnmatched)
		})
	}
}

// TestExcludeGenerated_ReachesADefaultSchemaTheDocumentDoesNotList filters a
// SQL document, which declares no schema for the tables it creates.
func TestExcludeGenerated_ReachesADefaultSchemaTheDocumentDoesNotList(t *testing.T) {
	for _, test := range unlistedSchemaRows {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "users"}, {Name: "main"}, {Schema: "aux", Name: "users"}},
			}

			got, report, err := atlasfilter.ExcludeGeneratedReport(selectext.None(), state, []string{test.pattern}, "main")

			c.Assert(err, qt.IsNil)
			names := make([]string, 0, len(got.Tables))
			for _, table := range got.Tables {
				names = append(names, table.QualifiedName())
			}
			slices.Sort(names)
			c.Assert(names, qt.DeepEquals, test.wantTables)
			c.Assert(report.Unmatched, qt.DeepEquals, test.wantUnmatched)
		})
	}
}

// TestExcludeDatabase_TakesTheIndexesOfAnUnlistedDefaultSchema leaves nothing
// of the schema behind: an index without its table would be planned for a DROP.
func TestExcludeDatabase_TakesTheIndexesOfAnUnlistedDefaultSchema(t *testing.T) {
	c := qt.New(t)
	state := &catalog.Database{
		Tables:   []catalog.Table{{Name: "users"}},
		Indexes:  []catalog.Index{{TableName: "users", Name: "users_by_id"}},
		Views:    []catalog.View{{Name: "names"}},
		Triggers: []catalog.Trigger{{Table: "users", Name: "users_audit"}},
	}

	got, _, err := atlasfilter.ExcludeDatabaseReport(selectext.None(), state, []string{"main"}, "main")

	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 0)
	c.Assert(got.Indexes, qt.HasLen, 0)
	c.Assert(got.Views, qt.HasLen, 0)
	c.Assert(got.Triggers, qt.HasLen, 0)
}
