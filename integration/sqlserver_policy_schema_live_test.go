//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/goschema"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// TestSQLServerPolicyBindsTheTableTheLoginResolvesLive_HappyPath renders a
// table t written without a schema and a security policy p on it, and applies
// the file as a login whose default schema is app, and as sa. A schema-bound
// policy takes only a two-part table name, so the statement reads the schema
// [t] resolves to when it runs: the policy binds the table the CREATE TABLE
// beside it created, and is created in that table's schema. The other schema
// holds a t of its own, which keeps no policy; a dbo filled in for the bare
// table would bind dbo.t for the app login.
func TestSQLServerPolicyBindsTheTableTheLoginResolvesLive_HappyPath(t *testing.T) {
	tests := []struct {
		name, login, held, want string
	}{
		{name: "as app", login: "app", held: "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NULL)", want: "app.p -> app.t"},
		{name: "as sa", login: "sa", held: "CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, n int NULL)", want: "dbo.p -> dbo.t"},
	}
	const source = `package t

//ptah:schema:table name="t"
//ptah:schema:rls:policy name="p" table="t" using="dbo.fn(n)" dialects="sqlserver"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="n" type="INT"
	N int
}
`
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			description, err := goschema.ParseSource(builtintest.Annotations(), "t.go", source)
			c.Assert(err, qt.IsNil)
			statements, err := builtin.GetOrderedCreateStatements(&description, platform.SQLServer)
			c.Assert(err, qt.IsNil)
			admin := sqlServerTableOf(c,
				"EXEC('CREATE FUNCTION dbo.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0')")
			app := sqlServerAppLogin(c, admin)
			server := connectDevDialect(c, admin)
			_, err = server.ExecContext(c.Context(), test.held)
			c.Assert(err, qt.IsNil)

			failed, err := runUntilRefused(c, connectDevDialect(c, map[string]string{"app": app, "sa": admin}[test.login]), statements)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", failed))
			var bound string
			c.Assert(server.QueryRowContext(c.Context(), `
				SELECT STRING_AGG(CONCAT(OBJECT_SCHEMA_NAME(p.object_id), '.', p.name, ' -> ',
				                         OBJECT_SCHEMA_NAME(sp.target_object_id), '.', OBJECT_NAME(sp.target_object_id)), ', ')
				FROM sys.security_policies AS p JOIN sys.security_predicates AS sp ON sp.object_id = p.object_id`,
			).Scan(&bound), qt.IsNil)
			c.Assert(bound, qt.Equals, test.want)
		})
	}
}

// TestSQLServerPolicyOnABareTableConvergesLive_HappyPath applies, as sa, the
// table t written without a schema and the policy p on it, reads dbo back,
// and compares again. The predicate function sits in a schema the read leaves
// out, as the author's own. The statement read the schema when it ran, and the
// declaration compares its table in dbo, where the read reports it, so the
// second comparison plans nothing.
func TestSQLServerPolicyOnABareTableConvergesLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c, "EXEC('CREATE SCHEMA rls')",
		"EXEC('CREATE FUNCTION rls.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0')")
	server := connectDevDialect(c, admin)
	description, err := goschema.ParseSource(builtintest.Annotations(), "t.go", `package t

//ptah:schema:table name="t"
//ptah:schema:rls:policy name="p" table="t" using="rls.fn(n)" dialects="sqlserver"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="n" type="INT"
	N int
}
`)
	c.Assert(err, qt.IsNil)
	statements, err := builtin.GetOrderedCreateStatements(&description, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	failed, err := runUntilRefused(c, server, statements)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", failed))
	read, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), server, []string{"dbo"})
	c.Assert(err, qt.IsNil)

	diff, err := schemadiff.CompareWithDatabase(c.Context(), server, &description, read, config.DefaultCompareOptions(), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.FeatureChanges, qt.HasLen, 0)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}
