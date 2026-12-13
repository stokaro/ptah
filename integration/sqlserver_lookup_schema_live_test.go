//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestPlannerFindsASQLServerServerNamedKeyIntoDboAsAnotherUserLive_HappyPath
// reads a database through a reader no schema list scopes, as an embedder
// does, so the read writes dbo.u as u. It plans a drop, or an enable, of a
// key of t into u that the server named, and runs the plan as a login whose
// default schema app holds a table u too. The plan finds the key by its
// columns and the table it references, in a lookup the server resolves when
// it runs: written as [u], the lookup resolves app.u for that login, counts
// no key, and refuses with "expects 1 foreign key ... finds 0".
func TestPlannerFindsASQLServerServerNamedKeyIntoDboAsAnotherUserLive_HappyPath(t *testing.T) {
	key := schemamodel.Constraint{
		StructName: "t", Type: "FOREIGN KEY", Table: "t", Columns: []string{"a"}, ForeignTable: "u", ForeignColumns: []string{"id"},
	}
	tests := []struct {
		name        string
		setup       []string
		constraints []schemamodel.Constraint
		want        string
	}{
		{
			name: "a key the schema drops",
			want: "0:",
		},
		{
			name:        "a disabled key the schema enables",
			setup:       []string{"ALTER TABLE dbo.t NOCHECK CONSTRAINT ALL"},
			constraints: []schemamodel.Constraint{key},
			want:        "1:0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := sqlServerTableOf(c, append([]string{
				"CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY)",
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, a int NULL REFERENCES dbo.u (id))",
			}, test.setup...)...)
			login := sqlServerAppLogin(c, admin)
			server := connectDevDialect(c, admin)
			_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (id int NOT NULL PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			read, err := server.Reader().ReadSchemaContext(c.Context())
			c.Assert(err, qt.IsNil)
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "u", Name: "u"}, {StructName: "t", Name: "t"}},
				Fields: []schemamodel.Field{
					{StructName: "u", Name: "id", Type: "int", Primary: true},
					{StructName: "t", Name: "id", Type: "int", Primary: true},
					{StructName: "t", Name: "a", Type: "int", Nullable: true},
				},
				Constraints: test.constraints,
			}
			diff, err := schemadiff.CompareWithDatabase(
				c.Context(), server, desired, read, config.DefaultCompareOptions(), must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), diff, server.Info().Dialect)
			c.Assert(err, qt.IsNil)

			app := connectDevDialect(c, login)
			for _, statement := range statements {
				_, err := app.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			var keys string
			c.Assert(server.QueryRowContext(c.Context(),
				"SELECT CONCAT(COUNT(*), ':', SUM(CAST(is_disabled AS int))) FROM sys.foreign_keys "+
					"WHERE referenced_object_id = OBJECT_ID(N'dbo.u')",
			).Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, test.want)
			c.Assert(statements, qt.Not(qt.HasLen), 0)
		})
	}
}
