//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// TestSchemaTestDatabaseDesiredSourcePostgresE2E_TextReport covers `ptah schema
// test` with a live PostgreSQL database as the desired-state source, pinning the
// text report.
//
// PostgreSQL is required, not incidental. SQLite introspects no roles and no
// grants, so it can never produce the cluster-scoped state the command has to
// drop, and the note reporting that drop is unreachable without a server. This
// is the only place the note is observed end to end.
//
// The asserted table exists in the source database and in no other input, so a
// pass can only come from having introspected it.
func TestSchemaTestDatabaseDesiredSourcePostgresE2E_TextReport(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := runSchemaTestAgainstADatabaseSource(c, "text")

	c.Assert(stdout, qt.Contains, `PASS  case "db-sourced table exists"`)
	c.Assert(stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	assertDesiredStateNoteOnStderrOnly(c, stdout, stderr)
}

// TestSchemaTestDatabaseDesiredSourcePostgresE2E_JSONReportParsesAlone requires
// the whole of stdout to be one JSON document, not merely to carry the expected
// counts somewhere in it. A note written to the report stream leaves a passing
// run unparseable while still exiting 0.
func TestSchemaTestDatabaseDesiredSourcePostgresE2E_JSONReportParsesAlone(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := runSchemaTestAgainstADatabaseSource(c, "json")

	var report struct {
		Total  int `json:"total"`
		Passed int `json:"passed"`
		Failed int `json:"failed"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil,
		qt.Commentf("stdout is not valid JSON:\n%s", stdout))
	c.Assert(report.Total, qt.Equals, 1)
	c.Assert(report.Passed, qt.Equals, 1)
	c.Assert(report.Failed, qt.Equals, 0)
	assertDesiredStateNoteOnStderrOnly(c, stdout, stderr)
}

// runSchemaTestAgainstADatabaseSource provisions a source and a throwaway
// database of its own and runs the suite against them, returning the two
// streams separately.
//
// Each caller gets its own pair: the runner does not reset a caller-owned
// throwaway between invocations, so a shared one would let a later test pass on
// an earlier test's state.
func runSchemaTestAgainstADatabaseSource(c *qt.C, report string) (stdout, stderr string) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	ctx, cancel := context.WithTimeout(c.Context(), 2*time.Minute)
	c.Cleanup(cancel)

	adminDB, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	// Registered before the per-database cleanups so that LIFO order closes the
	// admin connection last; a deferred Close would run first and leave the
	// drops with no connection.
	c.Cleanup(func() { _ = adminDB.Close() })

	sourceURL := freshSchemaTestE2EDatabase(c, ctx, adminDB, adminURL, "src")
	devURL := freshSchemaTestE2EDatabase(c, ctx, adminDB, adminURL, "dev")
	seedSchemaTestSourceDatabase(c, ctx, sourceURL)

	stdout, stderr, runErr := runPtahSplitStreams(ctx, []string{
		"schema", "test",
		"--dir", writeSchemaTestDatabaseSourceCases(c),
		"--source-db-url", sourceURL,
		"--db-url", devURL,
		"--format", report,
	})
	c.Assert(runErr, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	return stdout, stderr
}

// assertDesiredStateNoteOnStderrOnly pins where the introspected roles/grants
// note is written. A fresh PostgreSQL database always carries the connecting
// role and its own GRANT USAGE ON SCHEMA public TO PUBLIC, so the note is
// always emitted here -- the only question is which stream it lands on.
func assertDesiredStateNoteOnStderrOnly(c *qt.C, stdout, stderr string) {
	c.Helper()
	c.Assert(stderr, qt.Contains, "introspected from the desired-state database")
	c.Assert(stdout, qt.Not(qt.Contains), "introspected from the desired-state database")
}

// freshSchemaTestE2EDatabase creates a uniquely named database and registers
// its removal.
func freshSchemaTestE2EDatabase(c *qt.C, ctx context.Context, adminDB *sql.DB, adminURL, role string) string {
	c.Helper()
	name := fmt.Sprintf("ptah_schema_test_src_e2e_%s_%d", role, time.Now().UnixNano())
	createE2EDatabase(c, ctx, adminDB, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), adminDB, name) })
	return replaceDatabaseName(c, adminURL, name)
}

// seedSchemaTestSourceDatabase creates the table the cases assert on. It exists
// in the source database and nowhere else, which is what makes the fixture
// discriminate: with the table declared in every input, the run would pass
// whether or not the source was read.
func seedSchemaTestSourceDatabase(c *qt.C, ctx context.Context, sourceURL string) {
	c.Helper()
	db, err := sql.Open("pgx", sourceURL)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	_, err = db.ExecContext(ctx,
		"CREATE TABLE orders_from_db (id SERIAL PRIMARY KEY, note TEXT NOT NULL)")
	c.Assert(err, qt.IsNil)
}

func writeSchemaTestDatabaseSourceCases(c *qt.C) string {
	c.Helper()
	return writeLiveTestCases(c, `cases:
  - name: db-sourced table exists
    steps:
      - name: introspected table is present
        assert:
          query: SELECT count(*) FROM orders_from_db
          row_count: 1
`)
}

// runPtahSplitStreams runs the native command with stdout and stderr kept
// apart. The merged-stream helper used elsewhere in this package cannot see the
// difference this test exists to check.
func runPtahSplitStreams(ctx context.Context, args []string) (stdout, stderr string, err error) {
	cmd := root.NewRootCommand()
	var outBuf, errBuf bytes.Buffer
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	cmd.SetArgs(args)
	err = cmd.ExecuteContext(ctx)
	return outBuf.String(), errBuf.String(), err
}
