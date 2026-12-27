//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
)

// writeSchemaSQL writes a schema file and returns its path.
func writeSchemaSQL(c *qt.C, sql string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(sql), 0o600), qt.IsNil)
	return path
}

// readStrings runs a query with one text column on the database at url.
func readStrings(c *qt.C, url, query string) []string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", query))
	defer rows.Close()
	values := make([]string, 0)
	for rows.Next() {
		var value string
		c.Assert(rows.Scan(&value), qt.IsNil)
		values = append(values, value)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return values
}

// columnTypesQuery is every column of an ordinary table and every attribute of
// a composite type, with the schema and the name of its type and its modifier
// as the catalog holds them.
const columnTypesQuery = `SELECT concat_ws(' ', cn.nspname, c.relname, a.attname, tn.nspname, t.typname, a.atttypmod::text)
	FROM pg_attribute a
	JOIN pg_class c ON c.oid = a.attrelid AND c.relkind IN ('r', 'c')
	JOIN pg_namespace cn ON cn.oid = c.relnamespace
	JOIN pg_type t ON t.oid = a.atttypid
	JOIN pg_namespace tn ON tn.oid = t.typnamespace
	WHERE a.attnum > 0 AND NOT a.attisdropped AND cn.nspname NOT IN ('pg_catalog', 'information_schema')
		AND c.relname NOT LIKE 'ptah\_%'
	ORDER BY 1`

// TestSchemaApplyKeepsTheIdentityOfACreatedTypeE2E applies a schema file to a
// database that holds a type of nearly the same name, reads the column's type
// back, and compares again.
//
// PostgreSQL finds a type by its schema and by its name in the letter case the
// catalog holds. A comparison that folds the name, or drops the schema, calls
// a column that has to be converted unchanged, and the plan then drops the type
// the column has.
func TestSchemaApplyKeepsTheIdentityOfACreatedTypeE2E(t *testing.T) {
	tests := []struct {
		name string
		held string
		want string
		// types is what columnTypesQuery reads afterwards.
		types []string
	}{
		{name: "a column moves between two enums that differ in letter case",
			held:  `CREATE TYPE "Mood" AS ENUM ('a','b'); CREATE TYPE mood AS ENUM ('a','b','c'); CREATE TABLE t (c "Mood");`,
			want:  `CREATE TYPE "Mood" AS ENUM ('a','b'); CREATE TYPE mood AS ENUM ('a','b','c'); CREATE TABLE t (c mood);`,
			types: []string{"public t c public mood -1"}},
		{name: "an enum is renamed to another letter case",
			held:  `CREATE TYPE "Mood" AS ENUM ('a','b'); CREATE TABLE t (c "Mood");`,
			want:  `CREATE TYPE mood AS ENUM ('a','b'); CREATE TABLE t (c Mood);`,
			types: []string{"public t c public mood -1"}},
		{name: "a domain is renamed to another letter case",
			held:  `CREATE DOMAIN "Status" AS text; CREATE TABLE t (c "Status");`,
			want:  `CREATE DOMAIN status AS text; CREATE TABLE t (c status);`,
			types: []string{"public t c public status -1"}},
		{name: "a domain named float does not capture a bare float",
			held: `CREATE SCHEMA app; CREATE DOMAIN app.float AS text; CREATE DOMAIN app.dec AS text;
				CREATE TABLE t (f float, d dec, n nchar varying(4), own app.float);`,
			want: `CREATE SCHEMA app; CREATE DOMAIN app.float AS text; CREATE DOMAIN app.dec AS text;
				CREATE TABLE t (f float, d dec, n nchar varying(4), own app.float);`,
			types: []string{"public t d pg_catalog numeric -1", "public t f pg_catalog float8 -1", "public t n pg_catalog varchar 8", "public t own app float -1"}},
		{name: "the one-byte type stays, and takes the place of a one-character string",
			held:  `CREATE TABLE t (a "char" NOT NULL DEFAULT 'x', b "char"[], c char, d "char");`,
			want:  `CREATE TABLE t (a "char" NOT NULL DEFAULT 'x', b "char"[], c "char", d char);`,
			types: []string{"public t a pg_catalog char -1", "public t b pg_catalog _char -1", "public t c pg_catalog char -1", "public t d pg_catalog bpchar 5"}},
		{name: "an extension keeps the type a column finds in its schema",
			held:  `CREATE SCHEMA extensions; CREATE EXTENSION citext SCHEMA extensions; CREATE TABLE t (c extensions.citext, a "extensions"."citext"[]);`,
			want:  `CREATE SCHEMA extensions; CREATE TABLE t (c extensions.citext, a extensions.citext[]);`,
			types: []string{"public t a extensions _citext -1", "public t c extensions citext -1"}},
		{name: "an extension keeps an enum it owns",
			held: `CREATE EXTENSION hstore; CREATE TYPE ext_mood AS ENUM ('a','b'); ALTER EXTENSION hstore ADD TYPE ext_mood;
				CREATE TYPE ext_mood_own AS ENUM ('a'); CREATE TABLE t (c ext_mood, h hstore);`,
			want:  `CREATE EXTENSION hstore; CREATE TABLE t (c ext_mood, h hstore);`,
			types: []string{"public t c public ext_mood -1", "public t h public hstore -1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := databaseBuiltFrom(c, test.held)
			schema := writeSchemaSQL(c, test.want)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--schemas", "public,app,extensions", "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--schemas", "public,app,extensions", "--dry-run")

			c.Assert(readStrings(c, target, columnTypesQuery), qt.DeepEquals, test.types)
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// createdTypesSource holds a type under every kind of name PostgreSQL needs
// quotes for, two types of one name, a type outside the search path, and
// built-in types that information_schema misdescribes.
const createdTypesSource = `
	CREATE SCHEMA a; CREATE SCHEMA b; CREATE SCHEMA "My-Schema"; CREATE SCHEMA extensions;
	CREATE EXTENSION citext SCHEMA extensions;
	CREATE TYPE a.st AS ENUM ('x','y'); CREATE TYPE b.st AS ENUM ('x','y','z');
	CREATE TYPE a.c AS (x int); CREATE TYPE b.c AS (x int, s b.st);
	CREATE TYPE "Role" AS ENUM ('USER','ADMIN'); CREATE TYPE role AS ENUM ('x');
	CREATE TYPE "order" AS ENUM ('a','b'); CREATE TYPE "money" AS ENUM ('lo','hi');
	CREATE TYPE "My-Schema"."My Enum" AS ENUM ('q');
	CREATE TYPE "x); DROP TABLE canary; CREATE TABLE zz (a int" AS ENUM ('q');
	CREATE TYPE "Addr" AS (street text);
	CREATE DOMAIN "Email" AS text CHECK (VALUE <> '');
	CREATE TABLE b.t (s b.st, c b.c, ca b.c[]);
	CREATE TABLE "User" (
		id int PRIMARY KEY, role "Role" NOT NULL DEFAULT 'USER', lower role, o "order", os "order"[],
		m public."money", builtin money, e "My-Schema"."My Enum", i "x); DROP TABLE canary; CREATE TABLE zz (a int",
		ad "Addr", em "Email", ci extensions.citext, p bpchar, p1 character(1), p5 character(5),
		n numeric(5,-2), n2 numeric(3,2), one "char", ones "char"[]
	);`

// createdTypesSchemas are the schemas createdTypesSource puts objects in.
const createdTypesSchemas = "public,a,b,My-Schema,extensions"

// TestSchemaInspectKeepsTheTypeOfEveryColumnE2E writes a database out as SQL
// and as HCL, compares each document with the database, and builds an empty
// database from it. The document names each column's own type, so the copy
// holds the same types.
func TestSchemaInspectKeepsTheTypeOfEveryColumnE2E(t *testing.T) {
	c := qt.New(t)
	// The document holds two enums of one name, which HCL reads apart under
	// this variable alone.
	t.Setenv("PTAH_HCL_SCHEMA_SCOPED_ENUMS", "1")
	source := databaseBuiltFrom(c, createdTypesSource)
	want := readStrings(c, source, columnTypesQuery)
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			document := filepath.Join(c.TempDir(), "schema."+format)
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"schema", "inspect", "--db-url", source, "--schemas", createdTypesSchemas, "--format", format)
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
			c.Assert(os.WriteFile(document, []byte(inspected.Stdout), 0o600), qt.IsNil)
			empty, _ := scratchReplayDatabase(c)

			same := runPtahNative(c, "schema", "apply", "--db-url", source, "--schema-file", document, "--schemas", createdTypesSchemas, "--dry-run")
			runPtahNative(c, "schema", "apply", "--db-url", empty, "--schema-file", document, "--schemas", createdTypesSchemas, "--auto-approve")

			c.Assert(same, qt.Contains, "Schema is synced")
			c.Assert(readStrings(c, empty, columnTypesQuery), qt.DeepEquals, want)
		})
	}
}

// TestSchemaApplyFromADatabaseKeepsTheTypeOfEveryColumnE2E builds an empty
// database from another one directly, where no document stands in between.
func TestSchemaApplyFromADatabaseKeepsTheTypeOfEveryColumnE2E(t *testing.T) {
	c := qt.New(t)
	source := databaseBuiltFrom(c, createdTypesSource+` CREATE TABLE canary (id int);`)
	target := databaseBuiltFrom(c, `CREATE TABLE canary (id int);`)

	runPtahNative(c, "schema", "apply", "--db-url", target, "--to", source, "--schemas", createdTypesSchemas, "--auto-approve")

	c.Assert(readStrings(c, target, columnTypesQuery), qt.DeepEquals, readStrings(c, source, columnTypesQuery))
}

// TestSchemaApplyReplansNoSpellingOfAnAttributeTypeE2E declares a domain, a
// composite type and a range over every spelling PostgreSQL has for a built-in
// type, and applies the file twice. A spelling read as another type drops the
// type and creates it again on every run.
func TestSchemaApplyReplansNoSpellingOfAnAttributeTypeE2E(t *testing.T) {
	for _, spelling := range []string{
		"time", "time(0)", "timetz(2)", "timestamp(3)", "timestamptz(3)", "numeric(10)", "numeric(5,-2)", "dec(10,2)", "float", "float(20)",
		"char", "bit", "nchar(3)", "national character varying(5)", "varbit(5)", "bpchar", "int[3]", "int[][]", "interval day to second(3)",
		"public.mood", `"Kind"`,
	} {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			target, _ := scratchReplayDatabase(c)
			schema := writeSchemaSQL(c, `CREATE TYPE mood AS ENUM ('a'); CREATE TYPE "Kind" AS ENUM ('a');
				CREATE DOMAIN d AS `+spelling+`; CREATE TYPE pair AS (f `+spelling+`, g text); CREATE TYPE r AS RANGE (subtype = `+spelling+`);
				CREATE TABLE t (id int PRIMARY KEY, a d, b pair);`)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// TestCompatMigrateDiffWithASchemaKeepsTheEnumItUsesE2E limits a run to one
// schema. An enum a column names as an array, by its schema or in quotes, and
// one only a domain names, stays with the object that names it, so the
// migration creates the type and the second run finds nothing to do.
func TestCompatMigrateDiffWithASchemaKeepsTheEnumItUsesE2E(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "an array", sql: "CREATE TYPE mood AS ENUM ('a'); CREATE TABLE t (id int PRIMARY KEY, m mood[]);"},
		{name: "a schema", sql: "CREATE TYPE mood AS ENUM ('a'); CREATE TABLE t (id int PRIMARY KEY, m public.mood);"},
		{name: "quotes", sql: `CREATE TYPE "Tag" AS ENUM ('a'); CREATE TABLE t (id int PRIMARY KEY, m "Tag");`},
		{name: "a domain", sql: "CREATE TYPE lone AS ENUM ('a'); CREATE DOMAIN d AS lone; CREATE TABLE t (id int PRIMARY KEY, m d);"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schema := "file://" + filepath.ToSlash(writeSchemaSQL(c, test.sql))
			dir := c.TempDir()
			dev, _ := scratchReplayDatabase(c)
			args := []string{"--to", schema, "--dev-url", dev, "--dir", "file://" + filepath.ToSlash(dir), "--schema", "public"}

			first, err := runCompatVerb(append([]string{"migrate", "diff", "init"}, args...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", first))
			again, err := runCompatVerb(append([]string{"migrate", "diff", "again"}, args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(filesMatching(c, dir, "*.sql"), qt.Contains, "CREATE TYPE")
			c.Assert(filesMatching(c, dir, "*_again.sql"), qt.Equals, "")
		})
	}
}
