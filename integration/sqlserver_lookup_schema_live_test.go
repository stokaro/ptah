//go:build integration

package integration_test

import (
	"fmt"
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

// A plan read through a reader no schema list scopes, as an embedder reads,
// writes dbo.t and dbo.u as t and u, and every statement of the plan names
// them so, the lookup that finds a server-named key among them: the lookup
// asks for a key of [t] into [u], which the server resolves when it runs, as
// it resolves ALTER TABLE [t] beside it. For a login whose default schema app
// holds both tables, the whole plan changes app and leaves dbo as it was;
// for sa it changes dbo. A lookup into [dbo].[u] would look for a key of
// app.t into dbo.u for that login, count none, and refuse.

// lookupSchemaTables creates, in dbo and in app, a table u keyed by code and
// a table t whose code the server-named key t_code references, with the
// statements of setup run for each schema. The two schemas hold the same
// shape, names included, so the census tells them apart by their schema
// alone. It returns the admin URL and the URL of a login whose default schema
// is app.
func lookupSchemaTables(c *qt.C, setup ...string) (admin, app string) {
	c.Helper()
	admin = sqlServerTableOf(c)
	app = sqlServerAppLogin(c, admin)
	server := connectDevDialect(c, admin)
	for _, schema := range []string{"dbo", "app"} {
		statements := append([]string{
			"CREATE TABLE %[1]s.u (code nvarchar(10) NOT NULL CONSTRAINT pk_u PRIMARY KEY)",
			"CREATE TABLE %[1]s.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY, code nvarchar(10) NULL)",
			"ALTER TABLE %[1]s.t ADD FOREIGN KEY (code) REFERENCES %[1]s.u (code)",
		}, setup...)
		for _, statement := range statements {
			_, err := server.ExecContext(c.Context(), fmt.Sprintf(statement, schema))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
		}
	}
	return admin, app
}

// lookupSchemaCensus is the columns of the tables of schema, and its foreign
// keys with the table each references and its state. A key the server named
// is written as server-named, since its name differs between two runs.
func lookupSchemaCensus(c *qt.C, server *dbschema.DatabaseConnection, schema string) string {
	c.Helper()
	var census string
	c.Assert(server.QueryRowContext(c.Context(), `
		SELECT CONCAT(
			(SELECT STRING_AGG(CONCAT(t.name, '.', col.name, ' ', TYPE_NAME(col.user_type_id), '(', col.max_length, ')'), ', ')
			        WITHIN GROUP (ORDER BY t.name, col.column_id)
			 FROM sys.tables AS t JOIN sys.columns AS col ON col.object_id = t.object_id
			 WHERE t.schema_id = SCHEMA_ID(@p1)),
			' | ',
			(SELECT STRING_AGG(k.description, ', ') WITHIN GROUP (ORDER BY k.description)
			 FROM (SELECT CONCAT(OBJECT_NAME(fk.parent_object_id), ' -> ', OBJECT_SCHEMA_NAME(fk.referenced_object_id), '.',
			                     OBJECT_NAME(fk.referenced_object_id), ' ',
			                     IIF(fk.is_system_named = 1, 'server-named', fk.name), IIF(fk.is_disabled = 1, ' disabled', '')) AS description
			       FROM sys.foreign_keys AS fk WHERE OBJECT_SCHEMA_NAME(fk.parent_object_id) = @p1) AS k))`,
		schema,
	).Scan(&census), qt.IsNil)
	return census
}

// lookupSchemaPlan reads the admin connection through a reader no schema
// list scopes and plans desired against it.
func lookupSchemaPlan(c *qt.C, server *dbschema.DatabaseConnection, desired *schemamodel.Database) []string {
	c.Helper()
	read, err := server.Reader().ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	runtime := must.Must(builtin.New())
	diff, err := schemadiff.CompareWithDatabase(c.Context(), server, desired, read, config.DefaultCompareOptions(), runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, server.Info().Dialect)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.Not(qt.HasLen), 0)
	return statements
}

// lookupSchemaKey is the key of t.code into u, declared without a name.
var lookupSchemaKey = schemamodel.Constraint{
	StructName: "t", Type: "FOREIGN KEY", Table: "t", Columns: []string{"code"}, ForeignTable: "u", ForeignColumns: []string{"code"},
}

// lookupSchemaDesired declares u and t with code of the given type, and the
// constraints given.
func lookupSchemaDesired(codeType string, constraints ...schemamodel.Constraint) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "u", Name: "u"}, {StructName: "t", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "u", Name: "code", Type: codeType, Primary: true},
			{StructName: "t", Name: "id", Type: "int", Primary: true},
			{StructName: "t", Name: "code", Type: codeType, Nullable: true},
		},
		Constraints: constraints,
	}
}

// TestPlannerChangesTheSQLServerSchemaTheLoginResolvesLive_HappyPath plans,
// as sa, the drop of the server-named key, the enabling of the key held
// disabled, and the widening of u.code and t.code with the key dropped and
// added back around it. It runs each plan as the app login and as sa. The
// schema the login resolves changes as the plan says, and the other one
// keeps every column and key it held.
func TestPlannerChangesTheSQLServerSchemaTheLoginResolvesLive_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		setup    []string
		desired  *schemamodel.Database
		login    string
		changed  string
		kept     string
		wantKeys string
	}{
		{
			name: "a server-named key the schema drops, as app", desired: lookupSchemaDesired("nvarchar(10)"),
			login: "app", changed: "app", kept: "dbo", wantKeys: "t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | ",
		},
		{
			name: "a server-named key the schema drops, as sa", desired: lookupSchemaDesired("nvarchar(10)"),
			login: "sa", changed: "dbo", kept: "app", wantKeys: "t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | ",
		},
		{
			name: "a disabled key the schema enables, as app", setup: []string{"ALTER TABLE %[1]s.t NOCHECK CONSTRAINT ALL"},
			desired: lookupSchemaDesired("nvarchar(10)", lookupSchemaKey), login: "app", changed: "app", kept: "dbo",
			wantKeys: "t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | t -> app.u server-named",
		},
		{
			name: "a disabled key the schema enables, as sa", setup: []string{"ALTER TABLE %[1]s.t NOCHECK CONSTRAINT ALL"},
			desired: lookupSchemaDesired("nvarchar(10)", lookupSchemaKey), login: "sa", changed: "dbo", kept: "app",
			wantKeys: "t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | t -> dbo.u server-named",
		},
		{
			name: "a key around a column change, as app", desired: lookupSchemaDesired("nvarchar(20)", lookupSchemaKey),
			login: "app", changed: "app", kept: "dbo",
			wantKeys: "t.id int(4), t.code nvarchar(40), u.code nvarchar(40) | t -> app.u server-named",
		},
		{
			name: "a key around a column change, as sa", desired: lookupSchemaDesired("nvarchar(20)", lookupSchemaKey),
			login: "sa", changed: "dbo", kept: "app",
			wantKeys: "t.id int(4), t.code nvarchar(40), u.code nvarchar(40) | t -> dbo.u server-named",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin, app := lookupSchemaTables(c, test.setup...)
			server := connectDevDialect(c, admin)
			statements := lookupSchemaPlan(c, server, test.desired)
			kept := lookupSchemaCensus(c, server, test.kept)
			runner := map[string]string{"app": app, "sa": admin}[test.login]

			failed, err := runUntilRefused(c, connectDevDialect(c, runner), statements)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", failed))
			c.Assert(lookupSchemaCensus(c, server, test.changed), qt.Equals, test.wantKeys)
			c.Assert(lookupSchemaCensus(c, server, test.kept), qt.Equals, kept)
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

// TestRollbackAddsASQLServerKeyBackInTheSchemaTheLoginResolvesLive_HappyPath
// plans, as sa, the removal of two keys of t into u, one its author named and
// one the server named, in both directions, and runs the change and then its
// rollback as the app login and as sa. The change drops both keys of the
// schema the login resolves; the rollback adds them back from the read,
// naming u as the read does, so both come back on that schema's u. The other
// schema keeps every column and key it held.
func TestRollbackAddsASQLServerKeyBackInTheSchemaTheLoginResolvesLive_HappyPath(t *testing.T) {
	tests := []struct {
		name, login, changed, kept, wantKeys string
	}{
		{name: "as app", login: "app", changed: "app", kept: "dbo", wantKeys: "t -> app.u fk_t_code, t -> app.u server-named"},
		{name: "as sa", login: "sa", changed: "dbo", kept: "app", wantKeys: "t -> dbo.u fk_t_code, t -> dbo.u server-named"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin, app := lookupSchemaTables(c, "ALTER TABLE %[1]s.t ADD CONSTRAINT fk_t_code FOREIGN KEY (code) REFERENCES %[1]s.u (code)")
			server := connectDevDialect(c, admin)
			read, err := server.Reader().ReadSchemaContext(c.Context())
			c.Assert(err, qt.IsNil)
			desired := lookupSchemaDesired("nvarchar(10)")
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
			kept := lookupSchemaCensus(c, server, test.kept)
			runner := connectDevDialect(c, map[string]string{"app": app, "sa": admin}[test.login])

			forwardFailed, forwardErr := runUntilRefused(c, runner, forward)
			dropped := lookupSchemaCensus(c, server, test.changed)
			rollbackFailed, rollbackErr := runUntilRefused(c, runner, rollback)

			c.Assert(forwardErr, qt.IsNil, qt.Commentf("%s", forwardFailed))
			c.Assert(rollbackErr, qt.IsNil, qt.Commentf("%s", rollbackFailed))
			c.Assert(dropped, qt.Equals, "t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | ")
			c.Assert(lookupSchemaCensus(c, server, test.changed), qt.Equals,
				"t.id int(4), t.code nvarchar(20), u.code nvarchar(20) | "+test.wantKeys)
			c.Assert(lookupSchemaCensus(c, server, test.kept), qt.Equals, kept)
			c.Assert(rollback, qt.HasLen, 2)
		})
	}
}

// TestPlannerRefusesASQLServerLookupTheLoginResolvesAcrossSchemasLive_FailurePath
// runs, as a login whose default schema app holds a table u and no table t,
// the drop of the server-named key of dbo.t into dbo.u that sa planned. The
// server resolves [t] in dbo, where app holds no t, and [u] in app, so the
// lookup asks for a key of dbo.t into app.u, counts none and refuses before
// it drops anything.
func TestPlannerRefusesASQLServerLookupTheLoginResolvesAcrossSchemasLive_FailurePath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c,
		"CREATE TABLE dbo.u (code nvarchar(10) NOT NULL CONSTRAINT pk_u PRIMARY KEY)",
		"CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY, code nvarchar(10) NULL)",
		"ALTER TABLE dbo.t ADD FOREIGN KEY (code) REFERENCES dbo.u (code)",
	)
	app := sqlServerAppLogin(c, admin)
	server := connectDevDialect(c, admin)
	statements := lookupSchemaPlan(c, server, lookupSchemaDesired("nvarchar(10)"))
	_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (code nvarchar(10) NOT NULL CONSTRAINT pk_u PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	kept := lookupSchemaCensus(c, server, "dbo")

	failed, err := runUntilRefused(c, connectDevDialect(c, app), statements)

	c.Assert(err, qt.ErrorMatches, `(?s).*the migration expects 1 foreign key on table .* named by the server.*`)
	c.Assert(failed, qt.Contains, "@referenced nvarchar(max) = N''[u]''")
	c.Assert(lookupSchemaCensus(c, server, "dbo"), qt.Equals, kept)
}

// TestPlannerFindsASQLServerKeyIntoDboReadByAnotherUserLive_HappyPath reads,
// plans and applies everything as a login whose default schema is app. The
// connection reads app, writes app.t with its schema, and leaves dbo out of
// the key of app.t into dbo.u, which it writes as u, as it does for any read.
// The plan drops the key, which the server named, by its columns and the
// table it references. The lookup names [u] as the read does, and the server
// resolves it in dbo, since app holds no u. A schema filled in from the
// session's default schema would name [app].[u], count no key and refuse.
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
