//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// tableTTLDeclaration is a YAML declaration of table t, whose ClickHouse
// properties hold ttl as written: an empty value states that the table has no
// TTL.
func tableTTLDeclaration(ttl string) string {
	return "tables:\n  t:\n    platform:\n      clickhouse:\n        engine: MergeTree\n        order_by: id\n" +
		"        ttl: " + ttl + "\n    columns:\n      id: {type: UInt64, not_null: true}\n      ts: {type: DateTime, not_null: true}\n"
}

// TestClickHouseTableTTLRatingE2E plans a table TTL that deletes rows over a
// table holding a row already past its time, and then the TTL's removal.
// Setting the rule is destructive, and the read back shows why: the statement
// starts a MATERIALIZE TTL mutation that deletes the old row and keeps the
// current one. Removing the rule is a warning, and a row already past its
// time then survives a merge.
func TestClickHouseTableTTLRatingE2E(t *testing.T) {
	const (
		create  = "CREATE TABLE t (id UInt64, ts DateTime) ENGINE = MergeTree ORDER BY id"
		insert  = "INSERT INTO t VALUES (1, now() - INTERVAL 60 DAY), (2, now())"
		rows    = "SELECT toString(id) FROM t"
		setTTL  = "a TTL deletes or aggregates the rows already past their time as soon as the statement runs, and restoring the rule does not recover them"
		without = "without a TTL every row is kept, including the rows already past their time, and nothing deletes, moves or aggregates them"
	)
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, conn := outlivedDatabase(c, server.url)
			rebuildExec(c, conn, create, insert)
			table := "ALTER TABLE `t` "
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "ttl.yaml"), []byte(tableTTLDeclaration("ts + INTERVAL 30 DAY")), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "bare.yaml"), []byte(tableTTLDeclaration(`""`)), 0o600), qt.IsNil)

			c.Assert(dryRunPlan(c, dir, url, "ttl.yaml"), qt.DeepEquals, []dryRunStatement{
				{SQL: table + "MODIFY TTL ts + INTERVAL 30 DAY", Severity: "destructive", Reason: setTTL},
			})
			applied := outlivedRun(c, dir, "schema", "apply", "--schema-file", "ttl.yaml", "--db-url", url, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(finishedMutations(c, conn), qt.DeepEquals, []string{"MATERIALIZE TTL"})
			c.Assert(catalogReadBack(c, url, []string{rows}), qt.DeepEquals, [][]string{{"2"}})

			c.Assert(dryRunPlan(c, dir, url, "bare.yaml"), qt.DeepEquals, []dryRunStatement{
				{SQL: table + "REMOVE TTL", Severity: "warning", Reason: without},
			})
			removed := outlivedRun(c, dir, "schema", "apply", "--schema-file", "bare.yaml", "--db-url", url, "--auto-approve")
			c.Assert(removed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", removed.Stdout, removed.Stderr))
			rebuildExec(c, conn, insert, "OPTIMIZE TABLE t FINAL")
			c.Assert(catalogReadBack(c, url, []string{rows}), qt.DeepEquals, [][]string{{"1", "2", "2"}})
		})
	}
}
