package atlasfilter_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

func historyServer(dialect, schema string) catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: dialect, Schema: schema, IdentifierSemantics: identifier.ForDialect(dialect)}
}

func historyRead(schemas []string, tables ...catalog.Table) *catalog.Database {
	read := &catalog.Database{Tables: tables}
	for _, name := range schemas {
		read.Schemas = append(read.Schemas, catalog.Schema{Name: name})
	}
	return read
}

func declaredTables(tables ...schemamodel.Table) *schemamodel.Database {
	return &schemamodel.Database{Tables: tables}
}

// keptTables is the tables of read in "schema.name" form, or "name" where the
// read states no schema.
func keptTables(read *catalog.Database) []string {
	var names []string
	for _, table := range read.Tables {
		names = append(names, strings.TrimPrefix(table.Schema+"."+table.Name, "."))
	}
	return names
}

func keptSchemas(read *catalog.Database) []string {
	var names []string
	for _, schema := range read.Schemas {
		names = append(names, schema.Name)
	}
	return names
}

func TestHistoryTables_Observed(t *testing.T) {
	postgres := historyServer(platform.Postgres, "public")
	revisions := catalog.Table{Name: "atlas_schema_revisions"}
	ownSchema := catalog.Table{Schema: "atlas_schema_revisions", Name: "atlas_schema_revisions"}
	users := catalog.Table{Name: "users"}
	usersDeclared := declaredTables(schemamodel.Table{Name: "users"})
	tests := []struct {
		name        string
		info        catalog.ServerInfo
		configured  []string
		read        *catalog.Database
		declared    *schemamodel.Database
		wantTables  []string
		wantSchemas []string
	}{
		{
			name:        "the Atlas table beside the user's",
			info:        postgres,
			read:        historyRead([]string{"public"}, revisions, users),
			declared:    usersDeclared,
			wantTables:  []string{"users"},
			wantSchemas: []string{"public"},
		},
		{
			name:        "two databases compared with each other declare nothing",
			info:        postgres,
			read:        historyRead([]string{"public"}, revisions, users),
			wantTables:  []string{"users"},
			wantSchemas: []string{"public"},
		},
		{
			name:        "the schema that holds only the history leaves with it",
			info:        postgres,
			read:        historyRead([]string{"atlas_schema_revisions", "public"}, ownSchema, users),
			declared:    usersDeclared,
			wantTables:  []string{"users"},
			wantSchemas: []string{"public"},
		},
		{
			name: "a schema that holds another table stays",
			info: postgres,
			read: historyRead([]string{"atlas_schema_revisions", "public"}, ownSchema,
				catalog.Table{Schema: "atlas_schema_revisions", Name: "notes"}),
			declared:    usersDeclared,
			wantTables:  []string{"atlas_schema_revisions.notes"},
			wantSchemas: []string{"atlas_schema_revisions", "public"},
		},
		{
			name:        "a schema the desired state names stays",
			info:        postgres,
			read:        historyRead([]string{"app", "public"}, catalog.Table{Schema: "app", Name: "atlas_schema_revisions"}),
			declared:    declaredTables(schemamodel.Table{Schema: "app", Name: "users"}),
			wantSchemas: []string{"app", "public"},
		},
		{
			name:        "the connection's own schema stays",
			info:        postgres,
			read:        historyRead([]string{"public"}, revisions),
			declared:    declaredTables(),
			wantSchemas: []string{"public"},
		},
		{
			name:        "a declared history table is compared",
			info:        postgres,
			read:        historyRead([]string{"public"}, revisions, users),
			declared:    declaredTables(schemamodel.Table{Schema: "public", Name: "atlas_schema_revisions"}),
			wantTables:  []string{"atlas_schema_revisions", "users"},
			wantSchemas: []string{"public"},
		},
		{
			name:        "a declaration in one schema does not cover the table of another",
			info:        postgres,
			read:        historyRead([]string{"atlas_schema_revisions", "public"}, revisions, ownSchema),
			declared:    declaredTables(schemamodel.Table{Name: "atlas_schema_revisions"}),
			wantTables:  []string{"atlas_schema_revisions"},
			wantSchemas: []string{"public"},
		},
		{
			name:       "configured names, and not one that starts with them",
			info:       postgres,
			configured: []string{"custom_revs", "custom_revs_log"},
			read: historyRead([]string{"public"}, catalog.Table{Name: "custom_revs"},
				catalog.Table{Name: "custom_revs_log"}, catalog.Table{Name: "custom_revs_notes"}),
			declared:    usersDeclared,
			wantTables:  []string{"custom_revs_notes"},
			wantSchemas: []string{"public"},
		},
		{
			name:       "characters a selector reads as its own stand for themselves",
			info:       postgres,
			configured: []string{"revs*[1]", "a.b", `q"r`, "s t", `u\v`, "w?", "c,d", "e.f.g.h", "x[type=table]"},
			read: historyRead([]string{"public"},
				catalog.Table{Name: "revs*[1]"}, catalog.Table{Name: "revsx1"}, catalog.Table{Name: "a.b"},
				catalog.Table{Name: `q"r`}, catalog.Table{Name: "s t"},
				catalog.Table{Name: `u\v`}, catalog.Table{Name: "uv"}, catalog.Table{Name: "w?"}, catalog.Table{Name: "wx"},
				catalog.Table{Name: "c,d"}, catalog.Table{Name: "c"}, catalog.Table{Name: "d"}, catalog.Table{Name: "e.f.g.h"},
				catalog.Table{Name: "x[type=table]"}, catalog.Table{Name: "x"}),
			wantTables:  []string{"revsx1", "uv", "wx", "c", "d", "x"},
			wantSchemas: []string{"public"},
		},
		{
			name:        "PostgreSQL keeps names apart by case",
			info:        postgres,
			configured:  []string{"custom_revs"},
			read:        historyRead([]string{"public"}, catalog.Table{Name: "Custom_Revs"}, catalog.Table{Name: "custom_revs"}),
			wantTables:  []string{"Custom_Revs"},
			wantSchemas: []string{"public"},
		},
		{
			name:       "SQLite does not",
			info:       historyServer(platform.SQLite, ""),
			read:       historyRead(nil, catalog.Table{Name: "Atlas_Schema_Revisions"}, users),
			wantTables: []string{"users"},
		},
		{
			name:        "a whole MySQL server",
			info:        historyServer(platform.MySQL, ""),
			read:        historyRead([]string{"app", "atlas_schema_revisions"}, ownSchema, catalog.Table{Schema: "app", Name: "users"}),
			declared:    declaredTables(schemamodel.Table{Schema: "app", Name: "users"}),
			wantTables:  []string{"app.users"},
			wantSchemas: []string{"app"},
		},
		{
			name:        "a schema whose name holds dots",
			info:        postgres,
			read:        historyRead([]string{"a.b.c.d", "public"}, catalog.Table{Schema: "a.b.c.d", Name: "atlas_schema_revisions"}, revisions),
			declared:    declaredTables(schemamodel.Table{Name: "atlas_schema_revisions"}),
			wantTables:  []string{"atlas_schema_revisions"},
			wantSchemas: []string{"public"},
		},
		{
			name:        "no history table",
			info:        postgres,
			read:        historyRead([]string{"public"}, users),
			wantTables:  []string{"users"},
			wantSchemas: []string{"public"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			rule := atlasfilter.NewHistoryTables(selectext.None(), test.info, test.configured)
			selectors, err := rule.In(test.read, test.declared)
			c.Assert(err, qt.IsNil)

			got, err := rule.Observed(test.read, selectors)

			c.Assert(err, qt.IsNil)
			c.Assert(keptTables(got), qt.DeepEquals, test.wantTables)
			c.Assert(keptSchemas(got), qt.DeepEquals, test.wantSchemas)
		})
	}
}

// A comparison with no database side asks with no read.
func TestHistoryTables_NoRead(t *testing.T) {
	c := qt.New(t)
	rule := atlasfilter.NewHistoryTables(selectext.None(), historyServer(platform.Postgres, "public"), nil)

	selectors, err := rule.In(nil, declaredTables())

	c.Assert(err, qt.IsNil)
	c.Assert(selectors, qt.HasLen, 0)
}

// The parts of the table leave with it, or a plan drops an index or a
// constraint of a table it does not name.
func TestHistoryTables_ObservedTakesTheWholeTable(t *testing.T) {
	c := qt.New(t)
	rule := atlasfilter.NewHistoryTables(selectext.None(), historyServer(platform.Postgres, "public"), nil)
	read := historyRead([]string{"atlas_schema_revisions", "public"},
		catalog.Table{Schema: "atlas_schema_revisions", Name: "atlas_schema_revisions"}, catalog.Table{Name: "users"})
	read.Indexes = []catalog.Index{
		{Schema: "atlas_schema_revisions", TableName: "atlas_schema_revisions", Name: "atlas_schema_revisions_pkey"},
		{TableName: "users", Name: "users_name"},
	}
	read.Constraints = []catalog.Constraint{
		{Schema: "atlas_schema_revisions", TableName: "atlas_schema_revisions", Name: "atlas_schema_revisions_pkey"},
		{TableName: "users", Name: "users_pkey"},
	}
	selectors, err := rule.In(read, declaredTables(schemamodel.Table{Name: "users"}))
	c.Assert(err, qt.IsNil)

	got, err := rule.Observed(read, selectors)

	c.Assert(err, qt.IsNil)
	c.Assert(keptTables(got), qt.DeepEquals, []string{"users"})
	c.Assert(got.Indexes, qt.DeepEquals, []catalog.Index{{TableName: "users", Name: "users_name"}})
	c.Assert(got.Constraints, qt.DeepEquals, []catalog.Constraint{{TableName: "users", Name: "users_pkey"}})
	c.Assert(read.Tables, qt.HasLen, 2)
}

// A desired state read from a database holds the history of that database, and
// a plan made from it would create the table in the target.
func TestHistoryTables_DesiredTakesTheWholeTable(t *testing.T) {
	c := qt.New(t)
	rule := atlasfilter.NewHistoryTables(selectext.None(), historyServer(platform.SQLite, ""), nil)
	desired := declaredTables(schemamodel.Table{Name: "atlas_schema_revisions", StructName: "R"},
		schemamodel.Table{Name: "users", StructName: "U"})
	desired.Fields = []schemamodel.Field{{StructName: "R", Name: "version"}, {StructName: "U", Name: "id"}}

	got, err := rule.Desired(desired, []string{"atlas_schema_revisions[type=table]"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 1)
	c.Assert(got.Tables[0].Name, qt.Equals, "users")
	c.Assert(got.Fields, qt.DeepEquals, []schemamodel.Field{{StructName: "U", Name: "id"}})
	c.Assert(desired.Tables, qt.HasLen, 2)
}

// A MySQL plan refuses to drop a database that holds an object the user
// excluded. The history of the database is no such object.
func TestHistoryTables_ObservedAddsNoRemovalBlocker(t *testing.T) {
	c := qt.New(t)
	rule := atlasfilter.NewHistoryTables(selectext.None(), historyServer(platform.MySQL, ""), nil)
	read := historyRead([]string{"old"}, catalog.Table{Schema: "old", Name: "atlas_schema_revisions"},
		catalog.Table{Schema: "old", Name: "users"})
	selectors, err := rule.In(read, declaredTables())
	c.Assert(err, qt.IsNil)

	got, err := rule.Observed(read, selectors)

	c.Assert(err, qt.IsNil)
	c.Assert(keptTables(got), qt.DeepEquals, []string{"old.users"})
	c.Assert(got.SchemaRemovalBlockers, qt.HasLen, 0)
}
