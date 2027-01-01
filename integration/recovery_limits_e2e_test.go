//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestGeneratedRollbackNamesLostValuesE2E removes an attribute of a composite
// type and an extension by a generated migration, applies both of its files,
// and reads the rows back. The rollback restores the definitions and no value,
// and its file says so before anyone runs it.
func TestGeneratedRollbackNamesLostValuesE2E(t *testing.T) {
	c := qt.New(t)
	target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	execOnDatabase(c, c.Context(), target, `CREATE EXTENSION hstore;
		CREATE TYPE addr AS (street text, zip text);
		CREATE TABLE customers (id integer PRIMARY KEY, address addr);
		INSERT INTO customers VALUES (1, ROW('Main St', '94110'));`)
	schema := writeSchemaSQL(c, "CREATE TYPE addr AS (street text);\nCREATE TABLE customers (id integer PRIMARY KEY, address addr);\n")
	migrations := filepath.Join(c.TempDir(), "migrations")
	conn, err := sql.Open("pgx", target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	// The row, and how many extensions of that name the database holds.
	stored := func() []string {
		return queryStrings(c, conn, `SELECT address::text FROM customers
			UNION ALL SELECT 'hstore ' || count(*) FROM pg_catalog.pg_extension WHERE extname = 'hstore'`)
	}
	held := stored()

	generated := runPtahIn(c, "migrations", "generate", "--db-url", target, "--schema-file", schema, "--migrations-dir", migrations, "--name", "remove")
	assertRunExited(c, generated, 0)
	files, err := filepath.Glob(filepath.Join(migrations, "*.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	down, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	applied := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", migrations, "--allow-destructive")
	assertRunExited(c, applied, 0)
	changed := stored()
	rolledBack := runPtahIn(c, "migrations", "down", "--db-url", target, "--migrations-dir", migrations, "--target", "0", "--confirm")
	assertRunExited(c, rolledBack, 0)

	c.Assert(held, qt.DeepEquals, []string{`("Main St",94110)`, "hstore 1"})
	c.Assert(changed, qt.DeepEquals, []string{`("Main St")`, "hstore 0"})
	c.Assert(stored(), qt.DeepEquals, []string{`("Main St",)`, "hstore 1"})
	c.Assert(string(down), qt.Contains, `-- Recovery limit: "The values that attribute zip held in columns of composite type public.addr are not restored; `+
		`the attribute is NULL in them after the rollback."`)
	c.Assert(string(down), qt.Contains, `-- Recovery limit: "The data in the objects that extension hstore owned is not restored; `+
		`the rollback creates those objects as the extension installs them."`)
}
