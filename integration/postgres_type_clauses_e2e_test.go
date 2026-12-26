//go:build integration

package integration_test

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// domainClausesQuery is each domain with the clauses that change what it
// accepts and how it sorts.
const domainClausesQuery = `SELECT t.typname || ' ' || COALESCE(c.collname, '') || ' ' || COALESCE(t.typdefault, '') || ' ' ||
	COALESCE((SELECT string_agg(k.conname || ':' || pg_get_expr(k.conbin, 0), ', ' ORDER BY k.conname) FROM pg_constraint k WHERE k.contypid = t.oid), '')
	FROM pg_type t LEFT JOIN pg_collation c ON c.oid = t.typcollation WHERE t.typtype = 'd' AND t.typnamespace = 'public'::regnamespace ORDER BY 1`

// TestSchemaApplyPlansADomainClauseTheServerRefusesToProbeE2E adds a function or
// a sequence and uses it in a domain the database holds.
//
// A CHECK is compared in the server's spelling, and the server refuses to spell
// one that calls a function the same plan creates. What the server refuses is
// not what the catalog holds, so the change is planned, after the object it
// names.
func TestSchemaApplyPlansADomainClauseTheServerRefusesToProbeE2E(t *testing.T) {
	const isEmail = "CREATE FUNCTION is_email(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT t LIKE '%@%' $$;\n"
	tests := []struct {
		name, held, want string
		domains          []string
	}{
		{name: "a check that calls a new function", held: "CREATE DOMAIN email AS text CHECK (VALUE <> ''); CREATE TABLE u (id int PRIMARY KEY, e email);",
			want:    isEmail + "CREATE DOMAIN email AS text CHECK (is_email(VALUE)); CREATE TABLE u (id int PRIMARY KEY, e email);",
			domains: []string{"email default  email_check:is_email(VALUE)"}},
		{name: "a check on a domain that has none", held: "CREATE DOMAIN email AS text; CREATE TABLE u (id int PRIMARY KEY, e email);",
			want:    isEmail + "CREATE DOMAIN email AS text CHECK (is_email(VALUE)); CREATE TABLE u (id int PRIMARY KEY, e email);",
			domains: []string{"email default  email_check:is_email(VALUE)"}},
		{name: "a refused check beside one that did not change", held: "CREATE DOMAIN email AS text CONSTRAINT filled CHECK (VALUE <> ''); CREATE TABLE u (id int PRIMARY KEY, e email);",
			want:    isEmail + "CREATE DOMAIN email AS text CONSTRAINT filled CHECK (VALUE <> '') CONSTRAINT mail CHECK (is_email(VALUE)); CREATE TABLE u (id int PRIMARY KEY, e email);",
			domains: []string{"email default  filled:(VALUE <> ''::text), mail:is_email(VALUE)"}},
		{name: "a default that reads a new sequence", held: "CREATE DOMAIN did AS bigint; CREATE TABLE u (id did PRIMARY KEY);",
			want:    "CREATE SEQUENCE s1; CREATE DOMAIN did AS bigint DEFAULT nextval('s1'); CREATE TABLE u (id did PRIMARY KEY);",
			domains: []string{"did  nextval('s1'::regclass) "}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := databaseBuiltFrom(c, test.held)
			schema := writeSchemaSQL(c, test.want)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, test.domains)
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// TestSchemaApplyReportsAnUnknownFunctionInADomainE2E_FailurePath declares a
// CHECK that calls a function nothing creates. The plan carries it, and the
// server says what is wrong.
func TestSchemaApplyReportsAnUnknownFunctionInADomainE2E_FailurePath(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, "CREATE DOMAIN email AS text;")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--db-url", target,
		"--schema-file", writeSchemaSQL(c, "CREATE DOMAIN email AS text CHECK (no_such_fn(VALUE));"), "--auto-approve")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, "function no_such_fn(text) does not exist")
}

// TestSchemaApplyNamesADomainTheServerDidNotCompareE2E connects as a role that
// may not create the temporary domain the server spells a CHECK in. Nothing says
// whether the declared CHECK is the held one, so the run does not call the
// schema synced.
func TestSchemaApplyNamesADomainTheServerDidNotCompareE2E(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, "CREATE DOMAIN email AS text CHECK (VALUE <> 'a');")
	address, err := url.Parse(target)
	c.Assert(err, qt.IsNil)
	role := address.Path[1:] + "_reader"
	execOnDatabase(c, c.Context(), target, "REVOKE TEMPORARY ON DATABASE "+address.Path[1:]+" FROM PUBLIC", "CREATE ROLE "+role+" LOGIN PASSWORD 'reader'")
	c.Cleanup(func() {
		execOnDatabase(c, context.Background(), dbtarget.URL(c, dbtarget.PostgreSQL), "DROP ROLE IF EXISTS "+role)
	})
	address.User = url.UserPassword(role, "reader")

	out := runPtahNative(c, "schema", "apply", "--db-url", address.String(),
		"--schema-file", writeSchemaSQL(c, "CREATE DOMAIN email AS text CHECK (VALUE <> 'b');"), "--dry-run")

	c.Assert(out, qt.Contains, "domain public.email could not be compared")
	c.Assert(out, qt.Contains, "permission denied to create temporary tables")
	c.Assert(out, qt.Not(qt.Contains), "Schema is synced")
}

// TestSchemaInspectKeepsTheClausesOfATypeE2E reads types with clauses that
// change what they accept, how they sort or what the server creates beside
// them, builds a database from the description, and compares both ways. A
// clause the description leaves out builds another type that reads as synced.
func TestSchemaInspectKeepsTheClausesOfATypeE2E(t *testing.T) {
	const built = `CREATE DOMAIN em AS varchar(100) COLLATE "C" DEFAULT 'x@y' NOT NULL
	CONSTRAINT has_at CHECK (value LIKE '%@%') CONSTRAINT len CHECK (length(value) < 50);
CREATE DOMAIN twice AS text CHECK (value <> 'a') CHECK (value <> 'b');
CREATE TYPE addr AS ("S" text COLLATE "C", n int);
CREATE TYPE fr AS RANGE (subtype = float8, subtype_diff = float8mi, multirange_type_name = fr_many);
CREATE TYPE price_range AS RANGE (subtype = numeric);
CREATE TABLE t (id int PRIMARY KEY, e em, a addr, m fr_many, p price_multirange);`
	facts := []string{
		domainClausesQuery,
		enumTableQuery,
		`SELECT a.attname || ' ' || c.collname FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation WHERE a.attrelid = 'addr'::regclass ORDER BY 1`,
		`SELECT rngtypid::regtype::text || ' ' || rngmultitypid::regtype::text FROM pg_range WHERE rngtypid::regtype::text IN ('fr', 'price_range') ORDER BY 1`,
	}
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			source := databaseBuiltFrom(c, built)
			copied, _ := scratchReplayDatabase(c)
			schema := filepath.Join(c.TempDir(), "schema."+format)
			described := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "inspect", "--db-url", source, "--format", format)
			c.Assert(os.WriteFile(schema, []byte(described.Stdout), 0o600), qt.IsNil)

			same := runPtahNative(c, "schema", "apply", "--db-url", source, "--schema-file", schema, "--dry-run")
			runPtahNative(c, "schema", "apply", "--db-url", copied, "--schema-file", schema, "--auto-approve")

			c.Assert(same, qt.Contains, "Schema is synced")
			for _, fact := range facts {
				held := readStrings(c, source, fact)
				c.Assert(len(held) > 0, qt.IsTrue)
				c.Assert(readStrings(c, copied, fact), qt.DeepEquals, held)
			}
		})
	}
}

// TestMigrationsDownRestoresTheChecksOfADomainE2E replaces the CHECK
// constraints of a domain and rolls back. Each one comes back under its name.
func TestMigrationsDownRestoresTheChecksOfADomainE2E(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, "CREATE DOMAIN em AS text CONSTRAINT a CHECK (value <> 'a') CONSTRAINT b CHECK (value <> 'b'); CREATE TABLE t (id int PRIMARY KEY, e em);")
	held := readStrings(c, target, domainClausesQuery)
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	schema := writeSchemaSQL(c, "CREATE DOMAIN em AS text CONSTRAINT b CHECK (value <> 'b') CHECK (value <> 'c'); CREATE TABLE t (id int PRIMARY KEY, e em);")

	runPtahNative(c, "migrations", "generate", "--db-url", target, "--migrations-dir", dir, "--schema-file", schema, "--name", "checks")
	runPtahNative(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
	c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, []string{"em default  b:(VALUE <> 'b'::text), em_check:(VALUE <> 'c'::text)"})
	runPtahNative(c, "migrations", "down", "--db-url", target, "--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, held)
}

// TestSchemaApplyKeepsACollationTheDeclarationLeavesOutE2E compares a domain and
// a composite type a table uses with a file that states no COLLATE. The server
// has no ALTER for either clause and drops no type a column has, so reading the
// omission as a change would stop every apply over such a database.
func TestSchemaApplyKeepsACollationTheDeclarationLeavesOutE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE t (id int PRIMARY KEY, d dom, p pair);"
	target := databaseBuiltFrom(c, `CREATE DOMAIN dom AS text COLLATE "C"; CREATE TYPE pair AS (a text COLLATE "C", b int);`+table)
	schema := writeSchemaSQL(c, "CREATE DOMAIN dom AS text; CREATE TYPE pair AS (a text, b int);"+table)

	out := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(out, qt.Contains, "Schema is synced")
	c.Assert(out, qt.Contains, "domain public.dom: the declaration leaves out COLLATE C, and the plan keeps it")
	c.Assert(out, qt.Contains, "composite type public.pair: the declaration leaves out COLLATE C of attribute a, and the plan keeps it")
	c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, []string{"dom C  "})
}

// TestSchemaApplyRefusesAnotherCollationOfAUsedTypeE2E_FailurePath states another
// collation. The plan names the type, the clause and the column before it runs,
// and the same change of a type no column has is made.
func TestSchemaApplyRefusesAnotherCollationOfAUsedTypeE2E_FailurePath(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE t (id int PRIMARY KEY, d used);"
	target := databaseBuiltFrom(c, `CREATE DOMAIN used AS text COLLATE "C"; CREATE DOMAIN free AS text COLLATE "C";`+table)
	declare := func(used string) string {
		return writeSchemaSQL(c, `CREATE DOMAIN used AS text COLLATE "`+used+`"; CREATE DOMAIN free AS text COLLATE "POSIX";`+table)
	}

	out, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", declare("POSIX"), "--auto-approve")

	c.Assert(err, qt.ErrorMatches, "(?s).*domain public.used changes its COLLATE clause.* a column has: public.t.d; .*", qt.Commentf("%s", out))
	c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, []string{"free C  ", "used C  "})
	runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", declare("C"), "--auto-approve")
	c.Assert(readStrings(c, target, domainClausesQuery), qt.DeepEquals, []string{"free POSIX  ", "used C  "})
}

// TestSchemaInspectNamesANoInheritClauseE2E reads a constraint that a table
// inheriting from its table does not get. The description has no place for the
// clause, so the read names it.
func TestSchemaInspectNamesANoInheritClauseE2E(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, "CREATE TABLE t (v int, CONSTRAINT ck CHECK (v > 0) NO INHERIT, CONSTRAINT plain CHECK (v < 9));")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "schema", "inspect", "--db-url", target, "--format", "sql")

	c.Assert(run.Stderr, qt.Contains, `NO INHERIT clause "t.ck" in the database is left out: the constraint is described without it`)
	c.Assert(run.Stderr, qt.Not(qt.Contains), "t.plain")
}
