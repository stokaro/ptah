//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// These tests compare a target database through a URL whose search_path
// selects schema a with a desired state read through a URL that selects schema
// b of another database. The target also holds a schema b of its own, with a
// table and a row the desired state does not have. Neither URL selects it, so
// no run may name it. Each test reads the row back.
//
// Every fixture of schema_diff_two_scopes_e2e_test.go keeps both schemas in
// one database, where the desired side holds every object of schema b, and no
// test there applies a plan.

const (
	twoScopesTarget = `CREATE SCHEMA a; CREATE TABLE a.users (id int PRIMARY KEY, email text);
CREATE SCHEMA b; CREATE TABLE b.orders (id int PRIMARY KEY); INSERT INTO b.orders VALUES (1);`
	twoScopesDesired = `CREATE SCHEMA b; CREATE TABLE b.users (id int PRIMARY KEY, email text);`
	twoScopesWider   = `CREATE SCHEMA b; CREATE TABLE b.users (id int PRIMARY KEY, email text, name text);`
	// twoScopesReadBack is the rows of b.orders, the columns of a.users and
	// the schemas users is in.
	twoScopesReadBack = `SELECT (SELECT string_agg(id::text, ',') FROM b.orders) || ' ' ||
(SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'a' AND table_name = 'users') || ' ' ||
(SELECT string_agg(table_schema, ',' ORDER BY table_schema) FROM information_schema.tables WHERE table_name = 'users')`
)

// twoScopes holds the target and the desired database of one run.
type twoScopes struct{ target, desired string }

func newTwoScopes(c *qt.C, engine dbtarget.Engine, desired string) twoScopes {
	c.Helper()
	scopes := twoScopes{target: declaredSchemaTarget(c, engine), desired: declaredSchemaTarget(c, engine)}
	declaredSchemaExec(c, scopes.target, twoScopesTarget)
	declaredSchemaExec(c, scopes.desired, desired)
	return scopes
}

// apply runs the apply of program between the two scopes.
func (s twoScopes) apply(c *qt.C, program clirun.Target, urlFlag string) clirun.Result {
	c.Helper()
	return clirun.Run(c, program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
		urlFlag, planE2ESearchPath(c, s.target, "a"), "--to", planE2ESearchPath(c, s.desired, "b"), "--auto-approve")
}

// twoScopesPrograms are the two binaries that apply a schema.
var twoScopesPrograms = []struct {
	name    string
	program clirun.Target
	urlFlag string
}{
	{name: "ptah", program: clirun.Ptah, urlFlag: "--db-url"},
	{name: "ptah-compat", program: clirun.Compat, urlFlag: "--url"},
}

// TestSchemaApplyBetweenTwoSchemaScopesE2E applies a schema that holds the
// same table: nothing changes. Planned over the name of the desired scope, the
// apply runs DROP TABLE "b"."orders".
func TestSchemaApplyBetweenTwoSchemaScopesE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		for _, binary := range twoScopesPrograms {
			t.Run(engine.name+"/"+binary.name, func(t *testing.T) {
				c := qt.New(t)
				scopes := newTwoScopes(c, engine.engine, twoScopesDesired)

				applied := scopes.apply(c, binary.program, binary.urlFlag)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
				c.Assert(readScopeValue(c, scopes.target, twoScopesReadBack), qt.Equals, "1 id,email a")
			})
		}
	}
}

// TestSchemaApplyWritesToTheTargetScopeE2E applies a schema whose table has a
// column more: the column joins a.users, and schema b stays as it is.
func TestSchemaApplyWritesToTheTargetScopeE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		for _, binary := range twoScopesPrograms {
			t.Run(engine.name+"/"+binary.name, func(t *testing.T) {
				c := qt.New(t)
				scopes := newTwoScopes(c, engine.engine, twoScopesWider)

				applied := scopes.apply(c, binary.program, binary.urlFlag)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(readScopeValue(c, scopes.target, twoScopesReadBack), qt.Equals, "1 id,email,name a")
				settled := scopes.apply(c, binary.program, binary.urlFlag)
				c.Assert(settled.ExitCode, qt.Equals, 0, historyComment(settled))
				c.Assert(settled.Stdout, qt.Contains, "Schema is synced, no changes to be made")
			})
		}
	}
}

// TestSchemaApplyBetweenTwoScopesPairsWhatNamesTheSchemaE2E applies between
// two schemas that hold the same objects, with everything on them that names
// the schema itself: a grant on it, a default privilege in it, an extension
// installed in it and its comment. Only the comments differ, and only the
// target's schema is written to.
func TestSchemaApplyBetweenTwoScopesPairsWhatNamesTheSchemaE2E(t *testing.T) {
	contents := strings.NewReplacer("{role}", twoScopesRole)
	for _, binary := range twoScopesPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			scopes := twoScopes{target: declaredSchemaTarget(c, dbtarget.PostgreSQL), desired: declaredSchemaTarget(c, dbtarget.PostgreSQL)}
			const schema = `CREATE SCHEMA %; COMMENT ON SCHEMA % IS 'the % schema'; CREATE EXTENSION citext SCHEMA %;
CREATE TABLE %.users (id int PRIMARY KEY, email %.citext); GRANT USAGE ON SCHEMA % TO {role};
ALTER DEFAULT PRIVILEGES IN SCHEMA % GRANT SELECT ON TABLES TO {role};`
			declaredSchemaExec(c, scopes.target, contents.Replace(strings.ReplaceAll(schema, "%", "a"))+
				"CREATE SCHEMA b; CREATE TABLE b.orders (id int PRIMARY KEY); INSERT INTO b.orders VALUES (1);")
			declaredSchemaExec(c, scopes.desired, contents.Replace(strings.ReplaceAll(schema, "%", "b")))

			applied := scopes.apply(c, binary.program, binary.urlFlag)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, `COMMENT ON SCHEMA "a" IS 'the b schema';`)
			c.Assert(applied.Stdout, qt.Not(qt.Matches), `(?s).*("b"|REVOKE|GRANT|ALTER EXTENSION|DROP).*`)
			c.Assert(readScopeValue(c, scopes.target, twoScopesReadBack), qt.Equals, "1 id,email a")
		})
	}
}

// twoScopesRole is a role every PostgreSQL server has, so the test creates and
// drops none.
const twoScopesRole = "pg_monitor"

// TestMigrateDiffBetweenTwoSchemaScopesE2E writes a migration for a history
// replayed on a dev database at schema a, from a desired state read at schema
// b. The dev database holds a schema b of its own, which the migration must
// not name: planned over the name of the desired scope, it holds DROP TABLE
// "b"."orders", which every database the directory runs on then executes.
func TestMigrateDiffBetweenTwoSchemaScopesE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scopes := newTwoScopes(c, engine.engine, twoScopesWider)
			declaredSchemaExec(c, scopes.target, "DROP TABLE a.users")
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"),
				[]byte("CREATE TABLE users (id int PRIMARY KEY, email text);\n"), 0o600), qt.IsNil)
			dirURL := "file://" + filepath.ToSlash(dir)
			hashed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "migrate", "hash", "--dir", dirURL)
			c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

			diffed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "migrate", "diff", "name", "--dir", dirURL,
				"--dev-url", planE2ESearchPath(c, scopes.target, "a"), "--to", planE2ESearchPath(c, scopes.desired, "b"))

			c.Assert(diffed.ExitCode, qt.Equals, 0, historyComment(diffed))
			written, err := filepath.Glob(filepath.Join(dir, "*_name.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.HasLen, 1)
			body, err := os.ReadFile(written[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(body), qt.Matches, `(-- [^\n]*\n)*ALTER TABLE "users" ADD COLUMN "name" (text|TEXT)( NULL)?;\n`)
			c.Assert(readScopeValue(c, scopes.target, "SELECT string_agg(id::text, ',') FROM b.orders"), qt.Equals, "1")
		})
	}
}

// TestSchemaApplyOfNamedSchemasBetweenTwoScopesE2E names the schemas of the
// run, over two databases that hold the same a.users and b.orders. Each URL
// reads one schema, and a table the source holds in a named schema is that
// schema's, so nothing changes. Read at the schema of its URL alone, or named
// by the target's scope, the source has no b.orders, and the plan drops the
// one of the target with its row. A source that has no schema of the name is
// compared by the one its URL reads.
func TestSchemaApplyOfNamedSchemasBetweenTwoScopesE2E(t *testing.T) {
	cases := []struct {
		name, desired, target, source, schemas string
	}{
		{name: "both schemas, read at one each", desired: twoScopesTarget, target: "a", source: "b", schemas: "a,b"},
		{name: "the schema the source reads", desired: twoScopesTarget, target: "a", source: "b", schemas: "b"},
		{name: "a schema neither reads", desired: twoScopesTarget, target: "a", source: "a", schemas: "b"},
		{name: "both schemas, read at the same one", desired: twoScopesTarget, target: "a", source: "a", schemas: "a,b"},
		{name: "a schema the source does not have", desired: twoScopesDesired, target: "a", source: "b", schemas: "a"},
	}
	for _, binary := range respelledPrograms {
		for _, tc := range cases {
			t.Run(binary.name+"/"+tc.name, func(t *testing.T) {
				c := qt.New(t)
				scopes := newTwoScopes(c, dbtarget.PostgreSQL, tc.desired)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
					binary.urlFlag, planE2ESearchPath(c, scopes.target, tc.target), "--to", planE2ESearchPath(c, scopes.desired, tc.source),
					binary.schemas, tc.schemas, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
				c.Assert(applied.Stderr, qt.Not(qt.Contains), "could not decide")
				c.Assert(readScopeValue(c, scopes.target, twoScopesReadBack), qt.Equals, "1 id,email a")
			})
		}
	}
}

// readScopeValue runs query on database and returns its one text value.
func readScopeValue(c *qt.C, database, query string) string {
	c.Helper()
	db := openReadScopeDatabase(c, database)
	var value string
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&value), qt.IsNil)
	return value
}

// createdPublic is what a new database gives its schema public, an extension in
// it, and one table in each of two schemas.
const createdPublic = `CREATE SCHEMA a; CREATE EXTENSION hstore SCHEMA public;
CREATE TABLE a.users (id int PRIMARY KEY, h public.hstore); CREATE TABLE public.users (id int PRIMARY KEY, h public.hstore);`

// createdPublicReadBack is whether PUBLIC may use each schema, the comment of
// each, and the schema of the extension.
const createdPublicReadBack = `SELECT concat_ws(' ', has_schema_privilege('public', 'a', 'USAGE'), has_schema_privilege('public', 'public', 'USAGE'),
COALESCE(obj_description('a'::regnamespace, 'pg_namespace'), 'none'), COALESCE(obj_description('public'::regnamespace, 'pg_namespace'), 'none'),
(SELECT extnamespace::regnamespace FROM pg_extension WHERE extname = 'hstore'))`

// TestSchemaApplyBetweenPublicAndAnotherSchemaE2E compares the schema a of one
// database with public of an equal one, and the reverse. The rights of PUBLIC on
// public and its comment come with every database, so neither side declared
// them, and the extension stays where the target has it. Taken for the contents
// of public, they open a to every role and break what uses public.hstore, and
// their absence in a closes public.
func TestSchemaApplyBetweenPublicAndAnotherSchemaE2E(t *testing.T) {
	for _, binary := range twoScopesPrograms {
		for _, scopes := range []struct{ name, target, source, elsewhere string }{
			{name: "a", target: "a", source: "public"},
			{name: "public", target: "public", source: "a"},
			{name: "public and an extension the source has in x", target: "public", source: "a", elsewhere: "CREATE SCHEMA x; ALTER EXTENSION hstore SET SCHEMA x;"},
		} {
			t.Run(binary.name+"/target "+scopes.name, func(t *testing.T) {
				c := qt.New(t)
				target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
				declaredSchemaExec(c, target, createdPublic)
				declaredSchemaExec(c, source, createdPublic+scopes.elsewhere)
				targetURL, sourceURL := planE2ESearchPath(c, target, scopes.target), planE2ESearchPath(c, source, scopes.source)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
					binary.urlFlag, targetURL, "--to", sourceURL, "--auto-approve")
				compared := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "diff", "--from", targetURL, "--to", sourceURL)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(applied))
				c.Assert(compared.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n", historyComment(compared))
				c.Assert(readScopeValue(c, target, createdPublicReadBack), qt.Equals, "f t none standard public schema public")
			})
		}
	}
}
