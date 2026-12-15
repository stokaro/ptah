//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// commentedPlan reads, as sa and through a reader no schema list scopes, a
// database whose dbo and app schemas each hold a table u, and plans a column
// c and a comment on u and on c. The read writes dbo.u as u, so every
// statement of the plan names u without a schema, as a migration file does.
// It returns the plan, the admin connection, and the URL of a login whose
// default schema is app.
func commentedPlan(c *qt.C) (statements []string, server *dbschema.DatabaseConnection, appLogin string) {
	c.Helper()
	admin := sqlServerTableOf(c, "CREATE TABLE dbo.u (id int NOT NULL CONSTRAINT pk_u PRIMARY KEY)")
	appLogin = sqlServerAppLogin(c, admin)
	server = connectDevDialect(c, admin)
	_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (id int NOT NULL CONSTRAINT pk_app_u PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	read, err := server.Reader().ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "u", Name: "u", Comment: "users of record"}},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "id", Type: "int", Primary: true},
			{StructName: "u", Name: "c", Type: "int", Nullable: true, Comment: "added"},
		},
	}
	runtime := must.Must(builtin.New())
	diff, err := schemadiff.CompareWithDatabase(c.Context(), server, desired, read, config.DefaultCompareOptions(), runtime)
	c.Assert(err, qt.IsNil)
	statements, err = planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, server.Info().Dialect)
	c.Assert(err, qt.IsNil)
	return statements, server, appLogin
}

// tableCensus is the columns of schema.u with their types and comments, in
// column order, and the table's own comment.
func tableCensus(c *qt.C, server *dbschema.DatabaseConnection, schema string) string {
	c.Helper()
	var census string
	c.Assert(server.QueryRowContext(c.Context(), `
		SELECT CONCAT(
			(SELECT STRING_AGG(CONCAT(col.name, ' ', TYPE_NAME(col.user_type_id), ' ', CONVERT(nvarchar(400), ep.value)), ', ')
			        WITHIN GROUP (ORDER BY col.column_id)
			 FROM sys.columns AS col
			 LEFT JOIN sys.extended_properties AS ep
			   ON ep.class = 1 AND ep.major_id = col.object_id AND ep.minor_id = col.column_id AND ep.name = N'MS_Description'
			 WHERE col.object_id = OBJECT_ID(@p1)),
			' | ',
			(SELECT CONVERT(nvarchar(400), ep.value) FROM sys.extended_properties AS ep
			 WHERE ep.class = 1 AND ep.major_id = OBJECT_ID(@p1) AND ep.minor_id = 0 AND ep.name = N'MS_Description'))`,
		schema+".u",
	).Scan(&census), qt.IsNil)
	return census
}

// TestSQLServerBareCommentFollowsTheTableForAnAppLoginLive_HappyPath runs a
// plan that names u without a schema as a login whose default schema app
// holds a u beside dbo.u. ALTER TABLE [u] changes app.u, and the comments
// land there too, since their batch reads the schema from the table [u]
// resolves to when it runs. dbo.u is left as it was. With the schema written
// as a literal dbo, the column's comment addresses a column dbo.u does not
// have and the run fails, and the table's comment lands on dbo.u.
func TestSQLServerBareCommentFollowsTheTableForAnAppLoginLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	statements, server, appLogin := commentedPlan(c)
	before := tableCensus(c, server, "dbo")

	app := connectDevDialect(c, appLogin)
	for _, statement := range statements {
		_, err := app.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	c.Assert(tableCensus(c, server, "app"), qt.Equals, "id int , c int added | users of record")
	c.Assert(tableCensus(c, server, "dbo"), qt.Equals, before)
	c.Assert(before, qt.Equals, "id int  | ")
}

// TestSQLServerBareCommentFollowsTheTableForSALive_HappyPath runs the same
// plan as sa, whose default schema is dbo: the column and both comments land
// on dbo.u, and app.u is left as it was.
func TestSQLServerBareCommentFollowsTheTableForSALive_HappyPath(t *testing.T) {
	c := qt.New(t)
	statements, server, _ := commentedPlan(c)
	before := tableCensus(c, server, "app")

	for _, statement := range statements {
		_, err := server.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	c.Assert(tableCensus(c, server, "dbo"), qt.Equals, "id int , c int added | users of record")
	c.Assert(tableCensus(c, server, "app"), qt.Equals, before)
	c.Assert(before, qt.Equals, "id int  | ")
}

// TestSQLServerBareSequenceGuardReadsTheLoginsSchemaLive_HappyPath runs, twice
// and as a login whose default schema is app, the guarded CREATE SEQUENCE of
// a sequence written without a schema, where dbo already holds one of that
// name. CREATE SEQUENCE [s] creates app.s for that login, so the guard looks
// in app: app.s is created once and dbo.s is left alone. A guard that looks
// in dbo finds dbo.s and creates nothing.
func TestSQLServerBareSequenceGuardReadsTheLoginsSchemaLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS bigint START WITH 1")
	app := connectDevDialect(c, sqlServerAppLogin(c, admin))
	guarded, err := builtin.RenderSQL(platform.SQLServer, ast.NewCreateSequence("s").SetAs("bigint").SetIfNotExists())
	c.Assert(err, qt.IsNil)

	for range 2 {
		_, err := app.ExecContext(c.Context(), guarded)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", guarded))
	}

	var sequences string
	c.Assert(connectDevDialect(c, admin).QueryRowContext(c.Context(),
		"SELECT STRING_AGG(CONCAT(SCHEMA_NAME(schema_id), '.', name), ',') WITHIN GROUP (ORDER BY SCHEMA_NAME(schema_id)) "+
			"FROM sys.sequences WHERE name = N's'",
	).Scan(&sequences), qt.IsNil)
	c.Assert(sequences, qt.Equals, "app.s,dbo.s")
}
