//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// typesOfPublic declares types whose names differ only in case, one with a
// space, and a composite type, a range type and a function that name others.
const typesOfPublic = `CREATE DOMAIN public."Amount" AS numeric(10,2);
CREATE DOMAIN public.amount AS integer;
CREATE DOMAIN public."my dom" AS public.amount;
CREATE TYPE public.mood AS ENUM ('sad', 'ok');
CREATE FUNCTION public.apart(a integer, b integer) RETURNS double precision
  LANGUAGE sql IMMUTABLE AS 'select (a - b)::float8';
CREATE TYPE public."Span" AS RANGE (subtype = integer, subtype_diff = public.apart);
CREATE TYPE public."Pair" AS ("m" public.mood, n public."Amount"[]);
CREATE FUNCTION public.norm(x public.mood, y public."Amount") RETURNS public.mood
  LANGUAGE sql IMMUTABLE AS 'select x';
CREATE TABLE public.t (a public."Amount", b public.amount, c public."my dom", d public."Pair", e public.mood,
  f public."Span", g public."Amount"[]);
`

// TestMigrateDiffKeepsTheTypesOfAnotherSchema plans SQL that names the schema
// of the dev URL and applies the file in another schema of a database whose
// public schema has no types. The server folds a name without quotes, so a
// column written Amount becomes an integer, and it finds no public.mood. Only
// the catalog says which type each name reached.
func TestMigrateDiffKeepsTheTypesOfAnotherSchema(t *testing.T) {
	c := qt.New(t)
	// The second diff replays the functions of the first one.
	c.Setenv("PTAH_TRUST_REPLAY_SQL", "1")
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	dev := withCleanGateQuery(newCleanGateDatabase(c, postgres, nil), "search_path=public")
	target := newCleanGateDatabase(c, postgres, []string{"CREATE SCHEMA tenant"})
	dir := c.TempDir()

	diffFromSQL(c, dir, "first", typesOfPublic, dev)
	again := diffFromSQL(c, dir, "second", typesOfPublic, dev)
	outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", withCleanGateQuery(target, "search_path=tenant"))

	c.Assert(again, qt.Contains, "The migration directory is synced with the desired state")
	c.Assert(textFrom(c, target, `SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum)
FROM pg_attribute AS a WHERE a.attrelid = 'tenant.t'::regclass AND a.attnum > 0`), qt.Equals,
		`a tenant."Amount", b tenant.amount, c tenant."my dom", d tenant."Pair", e tenant.mood, f tenant."Span", g tenant."Amount"[]`)
	c.Assert(textFrom(c, target, `SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum)
FROM pg_attribute AS a WHERE a.attrelid = 'tenant."Pair"'::regclass`), qt.Equals, `m tenant.mood, n tenant."Amount"[]`)
	c.Assert(textFrom(c, target, `SELECT pg_get_function_arguments(oid) || ' to ' || pg_get_function_result(oid) FROM pg_proc WHERE proname = 'norm'`),
		qt.Equals, `x tenant.mood, y tenant."Amount" to tenant.mood`)
	c.Assert(textFrom(c, target, `SELECT format_type(rngsubtype, NULL) || ' ' || rngsubdiff FROM pg_range WHERE rngtypid = 'tenant."Span"'::regtype`),
		qt.Equals, "integer tenant.apart")
}

// TestMigrateDiffKeepsATypeNamedLikeABuiltInOne holds the one name that needs
// its schema. A session finds the built-in type money before any other, so a
// column written money, with or without quotes, does not have the declared
// type.
func TestMigrateDiffKeepsATypeNamedLikeABuiltInOne(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	dev := withCleanGateQuery(newCleanGateDatabase(c, postgres, nil), "search_path=public")
	target := newCleanGateDatabase(c, postgres, nil)
	dir := c.TempDir()
	const document = `CREATE TYPE public.money AS ENUM ('coin', 'note');
CREATE TABLE public.t (a public.money, b public.money[], c money);
`

	diffFromSQL(c, dir, "first", document, dev)
	again := diffFromSQL(c, dir, "second", document, dev)
	outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", withCleanGateQuery(target, "search_path=public"))

	c.Assert(again, qt.Contains, "The migration directory is synced with the desired state")
	c.Assert(textFrom(c, target, `SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum)
FROM pg_attribute AS a WHERE a.attrelid = 't'::regclass AND a.attnum > 0`), qt.Equals, "a public.money, b public.money[], c money")
}

// diffFromSQL runs `migrate diff` with the SQL document as the desired state
// and returns its output.
func diffFromSQL(c *qt.C, dir, name, document, dev string) string {
	c.Helper()
	schema := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(document), 0o600), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
	return outputOf(c, compatCommand(), "migrate", "diff", name, "--dir", migrationsIn(dir),
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev)
}
