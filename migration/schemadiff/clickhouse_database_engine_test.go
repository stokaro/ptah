package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// A declared database engine that is not the one the database has is reported,
// once, and changes nothing. The declared text may hold a password, so the
// report names the engine alone. What the server hides of its own engine is not
// compared, and a target whose databases have no engine compares none.
func TestCompare_ClickHouseDatabaseEngine(t *testing.T) {
	const held = "PostgreSQL('h:1', 'db', 'u', '[HIDDEN]')"
	for _, test := range []struct {
		name, dialect string
		declared      schemamodel.Schema
		held          catalog.Schema
		want          []string
	}{
		{
			name: "the same engine in another spelling", dialect: "clickhouse",
			declared: schemamodel.Schema{Name: "app", Engine: "Lazy( 60 )"}, held: catalog.Schema{Name: "app", Engine: "Lazy(60)"},
		},
		{
			name: "the default engine, which a read leaves out", dialect: "clickhouse",
			declared: schemamodel.Schema{Name: "app", Engine: "Atomic()"}, held: catalog.Schema{Name: "app"},
		},
		{
			name: "a hidden argument", dialect: "clickhouse",
			declared: schemamodel.Schema{Name: "app", Engine: "PostgreSQL('h:1', 'db', 'u', 'hunter2')"}, held: catalog.Schema{Name: "app", Engine: held},
		},
		{
			name: "nothing declared", dialect: "clickhouse",
			declared: schemamodel.Schema{Name: "app"}, held: catalog.Schema{Name: "app", Engine: "Memory", Comment: "kept"},
		},
		{
			name: "another engine and another comment", dialect: "clickhouse",
			declared: schemamodel.Schema{Name: "app", Engine: "PostgreSQL('h:2', 'db', 'u', 'hunter2')", Comment: "mine"}, held: catalog.Schema{Name: "app", Engine: held},
			want: []string{
				"database app: the comment is kept, and the schema declares another; no plan changes the comment of a database",
				"database app: the engine " + held + " is kept, and the schema declares PostgreSQL with other arguments; no plan changes the engine of a database",
			},
		},
		{
			name: "a target whose databases have no engine", dialect: "postgres",
			declared: schemamodel.Schema{Name: "app", Engine: "Memory"}, held: catalog.Schema{Name: "app"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Schemas: []schemamodel.Schema{test.declared}}
			current := &catalog.Database{ConnectedSchema: &test.held}

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			var notes []string
			for _, object := range diff.UnmanagedFeatures {
				notes = append(notes, object.Note())
			}
			c.Assert(notes, qt.DeepEquals, test.want)
			c.Assert(diff.SchemasModified, qt.HasLen, 0)
		})
	}
}
