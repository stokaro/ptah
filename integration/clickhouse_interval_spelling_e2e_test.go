//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseIntervalSchema declares TTL rules, a DEFAULT and a MATERIALIZED
// expression that ClickHouse stores in a spelling of its own: each INTERVAL as
// its toInterval call, a rule without the DELETE it takes when it names no
// action, an operator chain and a condition with the parentheses the grouping
// implies, a redundant group kept on 26.11 and dropped on 24.10, and an
// INTERVAL whose string holds its unit.
const clickHouseIntervalSchema = "CREATE TABLE t1 (id UInt64, v UInt32) ENGINE = MergeTree ORDER BY id " +
	"TTL toDateTime(v) + INTERVAL 1 DAY;\n" +
	"CREATE TABLE t2 (id UInt64, d Date) ENGINE = MergeTree ORDER BY id TTL d + interval 3 month DELETE;\n" +
	"CREATE TABLE t3 (id UInt64, d DateTime, v String) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL (1 + 1) HOUR, d + INTERVAL 2 WEEK DELETE WHERE v > '2020-01-01';\n" +
	"CREATE TABLE t4 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id TTL (d + toIntervalDay(1));\n" +
	"CREATE TABLE t5 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE;\n" +
	"CREATE TABLE t6 (id UInt64, d DateTime, x UInt8, y UInt8, z UInt8) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 1 DAY DELETE WHERE x = 1 OR y = 2 AND z = 3;\n" +
	"CREATE TABLE t7 (id UInt64, d DateTime DEFAULT now() + INTERVAL 1 DAY, " +
	"m DateTime MATERIALIZED d + INTERVAL 2 HOUR) ENGINE = MergeTree ORDER BY id;\n" +
	clickHouseIntervalStringTable

// clickHouseIntervalStringTable writes each INTERVAL with its unit inside the
// string, which ClickHouse stores as the same toInterval call.
const clickHouseIntervalStringTable = "CREATE TABLE t8 (id UInt64, d DateTime, s DateTime DEFAULT now() + INTERVAL '3 hours') " +
	"ENGINE = MergeTree ORDER BY id TTL d + INTERVAL ' 2  days ';\n"

// clickHouseIntervalSchemaChanged changes the amount of t1's TTL and the unit
// of t7's default, which the comparison has to see through the same reading.
const clickHouseIntervalSchemaChanged = "CREATE TABLE t1 (id UInt64, v UInt32) ENGINE = MergeTree ORDER BY id " +
	"TTL toDateTime(v) + INTERVAL 2 DAY;\n" +
	"CREATE TABLE t2 (id UInt64, d Date) ENGINE = MergeTree ORDER BY id TTL d + interval 3 month DELETE;\n" +
	"CREATE TABLE t3 (id UInt64, d DateTime, v String) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL (1 + 1) HOUR, d + INTERVAL 2 WEEK DELETE WHERE v > '2020-01-01';\n" +
	"CREATE TABLE t4 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id TTL (d + toIntervalDay(1));\n" +
	"CREATE TABLE t5 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE;\n" +
	"CREATE TABLE t6 (id UInt64, d DateTime, x UInt8, y UInt8, z UInt8) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 1 DAY DELETE WHERE x = 1 OR y = 2 AND z = 3;\n" +
	"CREATE TABLE t7 (id UInt64, d DateTime DEFAULT now() + INTERVAL 1 HOUR, " +
	"m DateTime MATERIALIZED d + INTERVAL 2 HOUR) ENGINE = MergeTree ORDER BY id;\n" +
	clickHouseIntervalStringTable

// intervalTTLRead lists the TTL rules of each table, as system.tables reports
// them in engine_full.
const intervalTTLRead = "SELECT concat(name, ': ', extract(engine_full, 'TTL (.*) SETTINGS')) FROM system.tables " +
	"WHERE database = currentDatabase() AND engine_full LIKE '% TTL %'"

// intervalColumnsRead lists the DEFAULT and MATERIALIZED expressions of t7, as
// system.columns reports them.
const intervalColumnsRead = "SELECT concat(name, ' ', default_kind, ' ', default_expression) FROM system.columns " +
	"WHERE database = currentDatabase() AND table = 't7' AND default_kind != ''"

// TestApplyClickHouseIntervalSpellingE2E applies TTL rules, a DEFAULT and a
// MATERIALIZED expression holding INTERVAL to ClickHouse, and applies the same
// schema again, which has to plan nothing although the server reports every
// one of them in another spelling. Measured on master against 24.10 and 26.11,
// the second apply planned MODIFY TTL for each table but t4 on 26.11, t4 too
// on 24.10, and MODIFY COLUMN for both columns of t7. A change of an INTERVAL's
// amount or unit is still planned, and the apply after it plans nothing.
func TestApplyClickHouseIntervalSpellingE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server  string
		url     string
		wantTTL []string
	}{
		{
			server: "current",
			url:    dbtarget.URL(c, dbtarget.ClickHouse),
			wantTTL: []string{
				"t1: toDateTime(v) + toIntervalDay(1)",
				"t2: d + toIntervalMonth(3)",
				"t3: d + toIntervalHour((1 + 1)), d + toIntervalWeek(2) WHERE v > '2020-01-01'",
				"t4: (d + toIntervalDay(1))",
				"t5: (d + toIntervalSecond(1)) + toIntervalMinute(30)",
				"t6: d + toIntervalDay(1) WHERE (x = 1) OR ((y = 2) AND (z = 3))",
				"t8: d + toIntervalDay(2)",
			},
		},
		{
			server: "24.10",
			url:    dbtarget.URL(c, dbtarget.ClickHouse2410),
			wantTTL: []string{
				"t1: toDateTime(v) + toIntervalDay(1)",
				"t2: d + toIntervalMonth(3)",
				"t3: d + toIntervalHour(1 + 1), d + toIntervalWeek(2) WHERE v > '2020-01-01'",
				"t4: d + toIntervalDay(1)",
				"t5: (d + toIntervalSecond(1)) + toIntervalMinute(30)",
				"t6: d + toIntervalDay(1) WHERE (x = 1) OR ((y = 2) AND (z = 3))",
				"t8: d + toIntervalDay(2)",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.server, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, test.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
			apply := func(schema string) [2]string {
				c.Helper()
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				applied := runPtahIn(c, args...)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				again := runPtahIn(c, args...)
				c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
				return [2]string{applied.Stdout, again.Stdout}
			}

			created := apply(clickHouseIntervalSchema)
			createdStorage := catalogReadBack(c, database, []string{intervalTTLRead, intervalColumnsRead})
			changed := apply(clickHouseIntervalSchemaChanged)
			changedStorage := catalogReadBack(c, database, []string{intervalTTLRead, intervalColumnsRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdStorage, qt.DeepEquals, [][]string{
				test.wantTTL,
				{"d DEFAULT now() + toIntervalDay(1)", "m MATERIALIZED d + toIntervalHour(2)"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t1` MODIFY TTL toDateTime(v) + INTERVAL 2 DAY;\n")
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t7` MODIFY COLUMN `d` DateTime DEFAULT now() + INTERVAL 1 HOUR;\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`t3`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`m`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedStorage, qt.DeepEquals, [][]string{
				append([]string{"t1: toDateTime(v) + toIntervalDay(2)"}, test.wantTTL[1:]...),
				{"d DEFAULT now() + toIntervalHour(1)", "m MATERIALIZED d + toIntervalHour(2)"},
			})
		})
	}
}
