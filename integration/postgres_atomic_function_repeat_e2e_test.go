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

// atomicRepeatFunctionFile declares a PostgreSQL function whose BEGIN ATOMIC
// body calls the string function repeat().
const atomicRepeatFunctionFile = "CREATE TABLE t (id int PRIMARY KEY, note text);\n" +
	"CREATE FUNCTION pad3(s text) RETURNS text LANGUAGE sql\n" +
	"BEGIN ATOMIC\n" +
	"  SELECT s || repeat('x', 3);\n" +
	"END;\n"

// TestSchemaApplyCreatesAnAtomicFunctionCallingRepeatE2E applies
// atomicRepeatFunctionFile to PostgreSQL, calls the function, and plans
// nothing on a second apply. Counted as a REPEAT block, the call is never
// closed, and the file is refused as an unterminated SQL function body
// (stokaro/ptah#7258).
func TestSchemaApplyCreatesAnAtomicFunctionCallingRepeatE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "atomic_repeat")
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(atomicRepeatFunctionFile), 0o600), qt.IsNil)

	runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	conn, err := sql.Open("pgx", target)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var padded string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT pad3('a')").Scan(&padded), qt.IsNil)

	c.Assert(padded, qt.Equals, "axxx")
	c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run"),
		qt.Contains, "Schema is synced")
}
