//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerDBReadBigintSequenceReadsBackE2E describes a database holding a
// bigint sequence with the default range with `ptah db read`, and plans the
// description against the database it came from. The description writes the
// most negative 64-bit value as the sequence's MINVALUE, the schema reader
// reads it, and the plan is empty.
func TestSQLServerDBReadBigintSequenceReadsBackE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerBatchScratchDatabase(c)
	db, err := sql.Open("sqlserver", source)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	_, err = db.ExecContext(c.Context(), "CREATE SEQUENCE dbo.s_big AS bigint")
	c.Assert(err, qt.IsNil)

	read := clirun.Run(c, clirun.Ptah, clirun.Options{}, "db", "read", "--db-url", source)
	c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", read.Stderr))
	schema := filepath.Join(c.TempDir(), "described.sql")
	c.Assert(os.WriteFile(schema, []byte(read.Stdout), 0o600), qt.IsNil)
	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", schema)

	c.Assert(read.Stdout, qt.Contains, "MINVALUE -9223372036854775808")
	c.Assert(plan.ExitCode, qt.Equals, 0,
		qt.Commentf("description:\n%s\nstdout:\n%s\nstderr:\n%s", read.Stdout, plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Contains, "Safety: no executable migration statements")
}
