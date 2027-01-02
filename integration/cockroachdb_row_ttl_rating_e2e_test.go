//go:build integration

package integration_test

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// rowTTLRatingTables declares tables expiring and counting, each with the
// platform group given for it, where an empty group declares no TTL.
func rowTTLRatingTables(expiring, counting string) string {
	table := func(name, group string) string {
		return "  " + name + ":\n" + group +
			"    columns:\n      id:\n        type: INT8\n        primary: true\n        not_null: true\n" +
			"      expires_at:\n        type: TIMESTAMPTZ\n        not_null: true\n"
	}
	return "tables:\n" + table("expiring", expiring) + table("counting", counting)
}

// rowTTLGroup is a CockroachDB platform group holding parameter beside a TTL
// job that runs every minute, so a test sees a run.
func rowTTLGroup(parameter string) string {
	return "    platform:\n      cockroachdb:\n        " + parameter + "\n        ttl_job_cron: \"* * * * *\"\n"
}

// rowTTLRatingPlan is the statements of a dry-run plan of file against target.
func rowTTLRatingPlan(c *qt.C, target, file string) []dryRunStatement {
	c.Helper()
	planned := runPtahIn(c, "schema", "plan", "--db-url", target, "--schema-file", file, "--dry-run", "--format=json")
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	var document struct {
		Plan struct {
			Statements []dryRunStatement `json:"statements"`
		} `json:"plan"`
	}
	c.Assert(json.Unmarshal([]byte(planned.Stdout), &document), qt.IsNil, qt.Commentf("stdout:\n%s", planned.Stdout))
	return document.Plan.Statements
}

// rowTTLExpiredRowGone waits, for at most five minutes, until the TTL job has
// deleted row 1 of the table expiring.
func rowTTLExpiredRowGone(c *qt.C, db *sql.DB) {
	c.Helper()
	gone := func() bool {
		var held int
		c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM expiring WHERE id = 1").Scan(&held), qt.IsNil)
		return held == 0
	}
	for deadline := time.Now().Add(5 * time.Minute); !gone() && time.Now().Before(deadline); {
		time.Sleep(5 * time.Second)
	}
}

// rowTTLIDs is the id column of the rows query returns, in its order.
func rowTTLIDs(c *qt.C, db *sql.DB, query string) []int64 {
	c.Helper()
	rows, err := db.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(rows.Close(), qt.IsNil) }()
	var ids []int64
	for rows.Next() {
		var id int64
		c.Assert(rows.Scan(&id), qt.IsNil)
		ids = append(ids, id)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return ids
}

// TestCockroachDBRowTTLRatingE2E plans row-level TTLs over two tables that
// each hold a row already past its time and a current one. Setting
// ttl_expiration_expression is destructive, and the read back shows why: the
// next run of the TTL job deletes the expired row. Setting ttl_expire_after is
// a warning, because the server gives every row the table holds the full
// interval from the statement: both rows read back with about thirty days
// left, the one written sixty days ago too. Removing the policies is a warning
// as well.
func TestCockroachDBRowTTLRatingE2E(t *testing.T) {
	const (
		expiresRows = "the TTL job deletes the rows already past their time under the new expiry on its next run, and restoring a prior policy does not recover them"
		keepsExpiry = "the change puts no row past its time: ttl_expire_after applies to rows as they are written, a new one gives the rows the table holds its full interval, and the other parameters set when and how the job deletes"
		removedTTL  = "without a row-level TTL every row is kept, including the rows already past their time, and no job deletes them"
	)
	c := qt.New(t)
	target := declaredSchemaTarget(c, dbtarget.CockroachDB)
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, target))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	for _, statement := range []string{
		"CREATE TABLE expiring (id INT8 PRIMARY KEY NOT NULL, expires_at TIMESTAMPTZ NOT NULL)",
		"CREATE TABLE counting (id INT8 PRIMARY KEY NOT NULL, expires_at TIMESTAMPTZ NOT NULL)",
		"INSERT INTO expiring VALUES (1, now() - INTERVAL '1 day'), (2, now() + INTERVAL '1 day')",
		"INSERT INTO counting VALUES (1, now() - INTERVAL '60 days'), (2, now())",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	set := writeDeclaredSchemaFile(c, "set.yaml", rowTTLRatingTables(
		rowTTLGroup("ttl_expiration_expression: expires_at"), rowTTLGroup("ttl_expire_after: 30 days"),
	))
	bare := writeDeclaredSchemaFile(c, "bare.yaml", rowTTLRatingTables("", ""))

	c.Assert(rowTTLRatingPlan(c, target, set), qt.DeepEquals, []dryRunStatement{
		{SQL: "-- Row-level TTL on table: public.counting\n" + `ALTER TABLE "public"."counting" SET (ttl_expire_after = '30 days', ttl_job_cron = '* * * * *')`, Severity: "warning", Reason: keepsExpiry},
		{SQL: "-- Row-level TTL on table: public.expiring\n" + `ALTER TABLE "public"."expiring" SET (ttl_expiration_expression = 'expires_at', ttl_job_cron = '* * * * *')`, Severity: "destructive", Reason: expiresRows},
	})
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", set, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	rowTTLExpiredRowGone(c, db)
	c.Assert(rowTTLIDs(c, db, "SELECT id FROM expiring ORDER BY id"), qt.DeepEquals, []int64{2})
	c.Assert(rowTTLIDs(c, db,
		"SELECT id FROM counting WHERE crdb_internal_expiration > now() + INTERVAL '29 days' ORDER BY id",
	), qt.DeepEquals, []int64{1, 2})

	c.Assert(rowTTLRatingPlan(c, target, bare), qt.DeepEquals, []dryRunStatement{
		{SQL: "-- Row-level TTL on table: public.counting\n" + `ALTER TABLE "public"."counting" RESET (ttl)`, Severity: "warning", Reason: removedTTL},
		{SQL: "-- Row-level TTL on table: public.expiring\n" + `ALTER TABLE "public"."expiring" RESET (ttl)`, Severity: "warning", Reason: removedTTL},
	})
}
