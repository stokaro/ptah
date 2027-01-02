//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// emptyEnumServers are the engines that accept an enum with no values.
var emptyEnumServers = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "postgresql-13", engine: dbtarget.PostgreSQL13},
	{name: "cockroachdb", engine: dbtarget.CockroachDB},
}

const (
	emptyEnumTable = "CREATE TABLE t (id integer PRIMARY KEY, e e0);\n"
	emptyEnum      = "CREATE TYPE e0 AS ENUM ();\n"
	// emptyEnumLabels names each value of e0. A type with no value gives no row,
	// so the count of the type itself is read beside it.
	emptyEnumLabels = `SELECT e.enumlabel::text FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid
		WHERE t.typname = 'e0' ORDER BY e.enumsortorder`
	emptyEnumTypes = "SELECT count(*)::int FROM pg_type WHERE typname = 'e0' AND typtype = 'e'"
)

// scratchBuiltFrom is an empty database of engine that sql ran on.
func scratchBuiltFrom(c *qt.C, engine dbtarget.Engine, statements ...string) string {
	c.Helper()
	target := dbtarget.Scratch(c, engine)
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	for _, statement := range statements {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return target
}

// TestSchemaApplyE2E_AnEmptyEnumTakesItsFirstValue applies a schema with an enum
// that has no values, applies it again, and then declares the first value.
// pg_enum has no row for such a type, so a read that starts there calls it
// missing, and the second run creates a type the server holds.
func TestSchemaApplyE2E_AnEmptyEnumTakesItsFirstValue(t *testing.T) {
	for _, server := range emptyEnumServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			target := dbtarget.Scratch(c, server.engine)
			schema := writeSchemaSQL(c, emptyEnum+emptyEnumTable)

			created, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", created))
			c.Assert(readInt(c, target, emptyEnumTypes), qt.Equals, 1)

			again, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced, no changes to be made.")

			valued := writeSchemaSQL(c, "CREATE TYPE e0 AS ENUM ('a', 'b');\n"+emptyEnumTable)
			altered, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", valued, "--auto-approve")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", altered))
			c.Assert(altered, qt.Contains, "ADD VALUE 'a'")
			c.Assert(altered, qt.Not(qt.Contains), "CREATE TYPE")
			c.Assert(readStrings(c, target, emptyEnumLabels), qt.DeepEquals, []string{"a", "b"})
		})
	}
}

// TestSchemaInspectE2E_AnEmptyEnumRoundTrips reads a database that holds an enum
// with no values into each format a schema is declared in, and compares the
// database with what was written. HCL and Go annotations state the empty list.
func TestSchemaInspectE2E_AnEmptyEnumRoundTrips(t *testing.T) {
	tests := []struct {
		format, file, want string
	}{
		{format: "sql", file: "schema.sql", want: `CREATE TYPE "e0" AS ENUM ();`},
		{format: "hcl", file: "schema.hcl", want: "values = []"},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			target := scratchBuiltFrom(c, dbtarget.PostgreSQL, emptyEnum, emptyEnumTable)

			document := runPtahStdout(c, "schema", "inspect", "--db-url", target, "--format", test.format)
			c.Assert(string(document), qt.Contains, test.want)
			path := filepath.Join(c.TempDir(), test.file)
			c.Assert(os.WriteFile(path, document, 0o600), qt.IsNil)

			out, err := runPtahNativeOutcome("schema", "compare", "--db-url", target, "--schema-file", path)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "No schema differences detected")
		})
	}
	t.Run("go", func(t *testing.T) {
		c := qt.New(t)
		target := scratchBuiltFrom(c, dbtarget.PostgreSQL, emptyEnum, emptyEnumTable)
		models := filepath.Join(c.TempDir(), "models")

		out, err := runPtahNativeOutcome("introspect", "--db-url", target, "--output", models)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		out, err = runPtahNativeOutcome("schema", "compare", "--db-url", target, "--root-dir", models)

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "No schema differences detected")
	})
}

// TestSchemaInspectE2E_NamesACompositeTypeWithoutAttributes reads a database
// that holds a composite type the model has no form for. The read names it, and
// an apply that declares a type of that name plans no CREATE TYPE the server
// would refuse.
func TestSchemaInspectE2E_NamesACompositeTypeWithoutAttributes(t *testing.T) {
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.PostgreSQL13} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := scratchBuiltFrom(c, engine, "CREATE TYPE c0 AS ()", "CREATE TYPE c1 AS (a integer)")

			run := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "sql")
			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("%s", run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `warning: composite type "c0" in the database is left out: the type holds no attribute`)
			c.Assert(run.Stderr, qt.Not(qt.Contains), `"c1"`)
			c.Assert(run.Stdout, qt.Contains, `CREATE TYPE "c1" AS ("a" integer);`)

			declared := writeSchemaSQL(c, "CREATE TYPE c0 AS (a integer);\nCREATE TYPE c1 AS (a integer);\n")
			applied, err := runPtahNativeOutcome("schema", "apply", "--db-url", target, "--schema-file", declared, "--auto-approve")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(applied, qt.Not(qt.Contains), "CREATE TYPE")
			c.Assert(applied, qt.Contains, "c0 could not be compared")
		})
	}
}
