//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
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

// TestPlannerAddsBackASQLServerKeyIntoDboAsAnotherUserLive_FailurePath reads
// a database through a reader no schema list scopes, as an embedder does, so
// the read writes dbo.u as u, and plans the widening of u.code and t.code.
// The key of t.code into u comes off for the change and goes back on
// afterward, under the name the server chooses or the name its author gave
// it. The plan runs as a login whose default schema app holds a table u.
//
// Every statement of such a plan names its own table without a schema, so
// for that login ALTER TABLE [u] widens app.u and leaves dbo.u as it was.
// Written as REFERENCES [u], the key then comes back on app.u, which now
// matches, and the run ends without an error with the key moved to another
// table. The key the database holds references dbo.u, so the re-add names
// it so: SQL Server refuses it, since dbo.u.code is still nvarchar(10), and
// no key of dbo.t lands on app.u.
func TestPlannerAddsBackASQLServerKeyIntoDboAsAnotherUserLive_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		setup string
		key   string
	}{
		{name: "a key the server named", setup: "ALTER TABLE dbo.t ADD FOREIGN KEY (code) REFERENCES dbo.u (code)"},
		{
			name:  "a key its author named",
			setup: "ALTER TABLE dbo.t ADD CONSTRAINT fk_t_code FOREIGN KEY (code) REFERENCES dbo.u (code)",
			key:   "fk_t_code",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := sqlServerTableOf(c,
				"CREATE TABLE dbo.u (code nvarchar(10) CONSTRAINT pk_u PRIMARY KEY)",
				"CREATE TABLE dbo.t (id int CONSTRAINT pk_t PRIMARY KEY, code nvarchar(10))",
				test.setup,
			)
			login := sqlServerAppLogin(c, admin)
			server := connectDevDialect(c, admin)
			_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (code nvarchar(10) CONSTRAINT pk_app_u PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			read, err := server.Reader().ReadSchemaContext(c.Context())
			c.Assert(err, qt.IsNil)
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "u", Name: "u"}, {StructName: "t", Name: "t"}},
				Fields: []schemamodel.Field{
					{StructName: "u", Name: "code", Type: "nvarchar(20)", Primary: true},
					{StructName: "t", Name: "id", Type: "int", Primary: true},
					{StructName: "t", Name: "code", Type: "nvarchar(20)", Nullable: true},
				},
				Constraints: []schemamodel.Constraint{{
					StructName: "t", Name: test.key, Type: "FOREIGN KEY", Table: "t", Columns: []string{"code"},
					ForeignTable: "u", ForeignColumns: []string{"code"},
				}},
			}
			diff, err := schemadiff.CompareWithDatabase(
				c.Context(), server, desired, read, config.DefaultCompareOptions(), must.Must(builtin.New()))
			c.Assert(err, qt.IsNil)
			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), diff, server.Info().Dialect)
			c.Assert(err, qt.IsNil)

			failed, err := runUntilRefused(c, connectDevDialect(c, login), statements)

			c.Assert(err, qt.ErrorMatches, `(?s).*Column 'dbo\.u\.code' is not the same length or scale.*`)
			c.Assert(failed, qt.Matches, `(?s)ALTER TABLE \[t\] (WITH NOCHECK )?ADD .*REFERENCES \[dbo\]\.\[u\] \(\[code\]\)`)
			var moved int
			c.Assert(server.QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM sys.foreign_keys "+
					"WHERE parent_object_id = OBJECT_ID(N'dbo.t') AND referenced_object_id = OBJECT_ID(N'app.u')",
			).Scan(&moved), qt.IsNil)
			c.Assert(moved, qt.Equals, 0)
		})
	}
}

// runUntilRefused runs statements on conn in order and stops at the first
// one the server refuses, returning it with the error. It returns "" and nil
// when every statement runs.
func runUntilRefused(c *qt.C, conn *dbschema.DatabaseConnection, statements []string) (string, error) {
	c.Helper()
	for _, statement := range statements {
		if _, err := conn.ExecContext(c.Context(), statement); err != nil {
			return statement, err
		}
	}
	return "", nil
}

// TestRollbackAddsASQLServerKeyBackOnDboAsAnotherUserLive_HappyPath reads a
// database through a reader no schema list scopes, as an embedder does, so
// the read writes dbo.u as u. It plans the removal of two keys of t into u,
// one its author named and one the server named, in both directions, and
// runs the change and then its rollback as a login whose default schema app
// holds a table u with the same columns. The rollback adds the keys back
// from the read; written as REFERENCES [u], each would land on app.u without
// an error, since a bare name resolves in the session's default schema
// before dbo. Both are read back on dbo.u.
func TestRollbackAddsASQLServerKeyBackOnDboAsAnotherUserLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c,
		"CREATE TABLE dbo.u (id int CONSTRAINT pk_u PRIMARY KEY)",
		"CREATE TABLE dbo.t (id int CONSTRAINT pk_t PRIMARY KEY, a int NULL)",
		"ALTER TABLE dbo.t ADD CONSTRAINT fk_t_a FOREIGN KEY (a) REFERENCES dbo.u (id)",
		"ALTER TABLE dbo.t ADD FOREIGN KEY (a) REFERENCES dbo.u (id)",
	)
	login := sqlServerAppLogin(c, admin)
	server := connectDevDialect(c, admin)
	_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (id int CONSTRAINT pk_app_u PRIMARY KEY)")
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
	}
	runtime := must.Must(builtin.New())
	diff, err := schemadiff.CompareWithDatabase(c.Context(), server, desired, read, config.DefaultCompareOptions(), runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: read,
		Dialect: server.Info().Dialect, Capabilities: server.Info().Capabilities,
	})
	c.Assert(err, qt.IsNil)
	forward, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, plan.Forward.Diff, server.Info().Dialect)
	c.Assert(err, qt.IsNil)
	rollback, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, plan.Reverse.Diff, server.Info().Dialect)
	c.Assert(err, qt.IsNil)

	app := connectDevDialect(c, login)
	for _, statement := range append(forward, rollback...) {
		_, err := app.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	var referenced string
	c.Assert(server.QueryRowContext(c.Context(),
		"SELECT STRING_AGG(CONCAT(OBJECT_SCHEMA_NAME(referenced_object_id), '.', OBJECT_NAME(referenced_object_id)), ',') "+
			"FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID(N'dbo.t')",
	).Scan(&referenced), qt.IsNil)
	c.Assert(referenced, qt.Equals, "dbo.u,dbo.u")
	c.Assert(rollback, qt.HasLen, 2)
}

// TestPlannerFindsASQLServerKeyIntoDboReadByAnotherUserLive_HappyPath reads,
// plans and applies everything as a login whose default schema is app. The
// connection reads app, writes app.t with its schema, and leaves dbo out of
// the key of app.t into dbo.u, which it writes as u, as it does for any read.
// The plan drops the key, which the server named, by its columns and the
// table it references. The lookup names [dbo].[u], the schema the reader
// left out; filled with the session's default schema it names [app].[u],
// counts no key and refuses with "expects 1 foreign key ... finds 0".
func TestPlannerFindsASQLServerKeyIntoDboReadByAnotherUserLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c, "CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY)")
	login := sqlServerAppLogin(c, admin)
	server := connectDevDialect(c, admin)
	_, err := server.ExecContext(c.Context(),
		"CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, a int NULL REFERENCES dbo.u (id))")
	c.Assert(err, qt.IsNil)
	app := connectDevDialect(c, login)
	read, err := app.Reader().ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "t", Name: "t", Schema: "app"}},
		Fields: []schemamodel.Field{
			{StructName: "t", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "a", Type: "int", Nullable: true},
		},
	}
	runtime := must.Must(builtin.New())
	diff, err := schemadiff.CompareWithDatabase(c.Context(), app, desired, read, config.DefaultCompareOptions(), runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, app.Info().Dialect)
	c.Assert(err, qt.IsNil)

	for _, statement := range statements {
		_, err := app.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	var keys int
	c.Assert(server.QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID(N'app.t')",
	).Scan(&keys), qt.IsNil)
	c.Assert(keys, qt.Equals, 0)
	c.Assert(statements, qt.Not(qt.HasLen), 0)
}
