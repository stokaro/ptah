//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// withoutColumnStorage is an HCL document with every column's codec and ttl
// attribute left out.
func withoutColumnStorage(document string) string {
	lines := strings.SplitAfter(document, "\n")
	kept := lines[:0]
	for _, line := range lines {
		attribute := strings.TrimSpace(line)
		if !strings.HasPrefix(attribute, "codec = ") && !strings.HasPrefix(attribute, "ttl = ") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

// columnStorage reads what the server holds of column body of table t: its
// compression_codec in system.columns, and the table's CREATE statement.
func columnStorage(c *qt.C, conn *dbschema.DatabaseConnection) (codec, create string) {
	c.Helper()
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'body'",
	).Scan(&codec), qt.IsNil)
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 't'",
	).Scan(&create), qt.IsNil)
	return codec, create
}

// dryRunStatement is one statement of a dry-run plan document.
type dryRunStatement struct {
	SQL      string `json:"sql"`
	Severity string `json:"severity"`
	Reason   string `json:"reason"`
}

// dryRunPlan is the statements a dry-run plan from the database url
// names to the schema file in dir holds.
func dryRunPlan(c *qt.C, dir, url, file string) []dryRunStatement {
	c.Helper()
	planned := outlivedRun(c, dir, "schema", "plan", "--schema-file", file, "--db-url", url, "--dry-run", "--format=json")
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	var document struct {
		Plan struct {
			Statements []dryRunStatement `json:"statements"`
		} `json:"plan"`
	}
	c.Assert(json.Unmarshal([]byte(planned.Stdout), &document), qt.IsNil, qt.Commentf("stdout:\n%s", planned.Stdout))
	return document.Plan.Statements
}

// finishedMutations waits until the server has finished every mutation of
// table t, for at most a minute, and returns the command of each, without
// the parentheses 26.11 prints around it.
func finishedMutations(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	pending := func() bool {
		var count uint64
		c.Assert(conn.QueryRowContext(c.Context(),
			"SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND NOT is_done",
		).Scan(&count), qt.IsNil)
		return count > 0
	}
	for deadline := time.Now().Add(time.Minute); pending() && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
	}
	rows, err := conn.QueryContext(c.Context(),
		"SELECT trim(BOTH '()' FROM command) FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND is_done ORDER BY create_time")
	c.Assert(err, qt.IsNil)
	var commands []string
	for rows.Next() {
		var command string
		c.Assert(rows.Scan(&command), qt.IsNil)
		commands = append(commands, command)
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(rows.Close(), qt.IsNil)
	return commands
}

// The reasons a plan gives for a column's codec and TTL.
const (
	columnCodecReason      = "a codec changes how the column's values are compressed and keeps every value"
	columnSetTTLReason     = "a column TTL resets the values already past their time to the column's default as soon as the statement runs, and nothing recovers them"
	columnRemovedTTLReason = "without a column TTL every value is kept, including the values already past their time, and nothing resets them"
)

// TestClickHouseHCLColumnStorageE2E exports a table whose column has a CODEC
// and a column TTL as HCL, which writes both as the column's codec and ttl. A
// drift check from the export finds nothing, and the same check from the
// export with both attributes left out reports the column's storage, so the
// check reads them. The table is dropped and applied again from the export,
// and the server then holds the codec and the TTL. An apply of the export
// without the attributes removes both, since an HCL column without a clause
// declares that it has none.
//
// The plans rate each statement by what it does to the column's values. The
// removal is a warning whose reason names both clauses, and a value already
// past its time then survives a merge. Setting the TTL again is destructive,
// and the read back shows why: the statement starts a MATERIALIZE TTL
// mutation, and the value already past its time reads as the column's
// default, while the current one keeps its value.
func TestClickHouseHCLColumnStorageE2E(t *testing.T) {
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, conn := outlivedDatabase(c, server.url)
			rebuildExec(c, conn, "CREATE TABLE t (id UInt64, ts DateTime, body String CODEC(ZSTD(3)) TTL ts + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY id")
			dir := c.TempDir()

			exported := outlivedRun(c, dir, "schema", "inspect", "--format", "hcl", "--db-url", url)

			c.Assert(exported.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", exported.Stdout, exported.Stderr))
			c.Assert(exported.Stdout, qt.Contains, "    codec = sql(\"ZSTD(3)\")\n    ttl = sql(\"ts + toIntervalDay(1)\")\n")
			c.Assert(exported.Stderr, qt.Not(qt.Contains), "not represented in HCL")
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(exported.Stdout), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "bare.hcl"), []byte(withoutColumnStorage(exported.Stdout)), 0o600), qt.IsNil)

			drift := outlivedRun(c, dir, "schema", "drift", "--schema-file", "schema.hcl", "--db-url", url)
			c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
			control := outlivedRun(c, dir, "schema", "drift", "--schema-file", "bare.hcl", "--db-url", url)
			c.Assert(control.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", control.Stdout, control.Stderr))
			c.Assert(control.Stdout, qt.Contains, "- feature_changes:ptah.run/clickhouse/column-change: 1 (warning)")

			rebuildExec(c, conn, "DROP TABLE t SYNC")
			applied := outlivedRun(c, dir, "schema", "apply", "--schema-file", "schema.hcl", "--db-url", url, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			codec, create := columnStorage(c, conn)
			c.Assert(codec, qt.Equals, "CODEC(ZSTD(3))")
			c.Assert(create, qt.Contains, "`body` String CODEC(ZSTD(3)) TTL ts + toIntervalDay(1)")
			again := outlivedRun(c, dir, "schema", "drift", "--schema-file", "schema.hcl", "--db-url", url)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))

			var database string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
			body := "ALTER TABLE `" + database + "`.`t` MODIFY COLUMN `body` "
			c.Assert(dryRunPlan(c, dir, url, "bare.hcl"), qt.DeepEquals, []dryRunStatement{
				{SQL: body + "REMOVE CODEC", Severity: "warning", Reason: columnCodecReason + "; " + columnRemovedTTLReason},
				{SQL: body + "REMOVE TTL", Severity: "warning", Reason: columnCodecReason + "; " + columnRemovedTTLReason},
			})
			removed := outlivedRun(c, dir, "schema", "apply", "--schema-file", "bare.hcl", "--db-url", url, "--auto-approve")
			c.Assert(removed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", removed.Stdout, removed.Stderr))
			codec, create = columnStorage(c, conn)
			c.Assert(codec, qt.Equals, "")
			c.Assert(create, qt.Contains, "`body` String)")
			rebuildExec(c, conn,
				"INSERT INTO t VALUES (1, now() - INTERVAL 60 DAY, 'old'), (2, now(), 'new')",
				"OPTIMIZE TABLE t FINAL",
			)
			bodies := "SELECT concat(toString(id), ' ', body) FROM t"
			c.Assert(catalogReadBack(c, url, []string{bodies}), qt.DeepEquals, [][]string{{"1 old", "2 new"}})

			c.Assert(dryRunPlan(c, dir, url, "schema.hcl"), qt.DeepEquals, []dryRunStatement{
				{SQL: body + "CODEC(ZSTD(3))", Severity: "destructive", Reason: columnCodecReason + "; " + columnSetTTLReason},
				{SQL: body + "String TTL ts + toIntervalDay(1)", Severity: "destructive", Reason: columnCodecReason + "; " + columnSetTTLReason},
			})
			restored := outlivedRun(c, dir, "schema", "apply", "--schema-file", "schema.hcl", "--db-url", url, "--auto-approve")
			c.Assert(restored.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", restored.Stdout, restored.Stderr))
			c.Assert(finishedMutations(c, conn), qt.DeepEquals, []string{"MATERIALIZE TTL"})
			c.Assert(catalogReadBack(c, url, []string{bodies}), qt.DeepEquals, [][]string{{"1 ", "2 new"}})
		})
	}
}
