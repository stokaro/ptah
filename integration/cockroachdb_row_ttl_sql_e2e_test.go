//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplySetsARowLevelTTLWrittenInSQLE2E applies a CockroachDB
// row-level TTL declared in a SQL schema file, reads the table's TTL
// parameters back from pg_class, and plans once more: the plan is empty. A
// string literal in the WITH list is read by its content, as the YAML form
// states the same parameter. Read with its quotes, `'3 days'` was refused as
// an interval Ptah cannot read (stokaro/ptah#6607).
func TestSchemaApplySetsARowLevelTTLWrittenInSQLE2E(t *testing.T) {
	c := qt.New(t)
	target := declaredSchemaTarget(c, dbtarget.CockroachDB)
	file := writeDeclaredSchemaFile(c, "schema.sql", `CREATE TABLE events (
  id INT8 PRIMARY KEY,
  body STRING
) WITH (ttl_expire_after = '3 days', ttl_job_cron = '@hourly', ttl_select_batch_size = 100);
`)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(rowTTLParametersHeld(c, target, "events"), qt.Equals,
		`ttl='on',ttl_expire_after='3 days':::INTERVAL,ttl_job_cron='@hourly',ttl_select_batch_size=100`)
	settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")
	c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(os.WriteFile(file, []byte("CREATE TABLE events (id INT8 PRIMARY KEY, body STRING);\n"), 0o600), qt.IsNil)

	removed := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

	c.Assert(removed.ExitCode, qt.Equals, 0, historyComment(removed))
	c.Assert(removed.Stdout, qt.Contains, "RESET (ttl)")
	c.Assert(rowTTLParametersHeld(c, target, "events"), qt.Equals, "")
}

// TestSchemaApplyOfAFractionalRowLevelTTLConverges_HappyPathE2E declares
// expiry intervals with a point, reads what the server stored, and plans
// once more. The server rounds each to the microsecond, and a comparison that
// loses one plans the same policy after every apply.
func TestSchemaApplyOfAFractionalRowLevelTTLConverges_HappyPathE2E(t *testing.T) {
	tests := []struct{ declared, held string }{
		{declared: "4.1 hours", held: "04:06:00"},
		{declared: "2.3 hours", held: "02:18:00"},
		{declared: "1001 milliseconds", held: "00:00:01.001"},
		{declared: "1.0000025 seconds", held: "00:00:01.000003"},
		{declared: "PT8.7M", held: "00:08:42"},
		{declared: "01:00:01.", held: "01:00:01"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			target := declaredSchemaTarget(c, dbtarget.CockroachDB)
			file := writeDeclaredSchemaFile(c, "schema.sql",
				"CREATE TABLE events (id INT8 PRIMARY KEY) WITH (ttl_expire_after = '"+test.declared+"');\n")

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(rowTTLParametersHeld(c, target, "events"), qt.Contains, "ttl_expire_after='"+test.held+"':::INTERVAL")
			c.Assert(settled.ExitCode, qt.Equals, 0, historyComment(settled))
			c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

// rowTTLParametersHeld is the table's ttl storage parameters, in name order,
// as pg_class.reloptions holds them on CockroachDB.
func rowTTLParametersHeld(c *qt.C, database, table string) string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT array_to_string(ARRAY(
		SELECT o FROM pg_class, unnest(reloptions) AS o
		WHERE relname = $1 AND o LIKE 'ttl%' ORDER BY o), ',')`, table).Scan(&held), qt.IsNil)
	return held
}
