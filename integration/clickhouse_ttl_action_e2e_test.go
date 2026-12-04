//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseTTLActionTables declares a TTL rule with each action but DELETE,
// every one holding an INTERVAL the server stores as its call: TO DISK, TO
// VOLUME written in lower case, RECOMPRESS, and GROUP BY with a key and a SET
// expression in redundant groups, after a DELETE rule with a condition.
const clickHouseTTLActionTables = "CREATE TABLE t2 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 3 DAY to volume 'default';\n" +
	"CREATE TABLE t3 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(3));\n" +
	"CREATE TABLE t4 (id UInt64, d DateTime, x Int32, y UInt8) ENGINE = MergeTree ORDER BY (id, d) " +
	"TTL d + INTERVAL 1 DAY DELETE WHERE x = 1, " +
	"d + INTERVAL 1 MONTH GROUP BY (id) SET x = max(x), y = (min(y) > 0 AND max(y) > 0);\n"

// clickHouseTTLActionSchema adds the TO DISK rule of t1 to the other tables.
const clickHouseTTLActionSchema = "CREATE TABLE t1 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 3 DAY TO DISK 'default';\n" + clickHouseTTLActionTables

// clickHouseTTLActionSchemaChanged changes the amount of t1's INTERVAL, which
// the comparison has to see through the same reading.
const clickHouseTTLActionSchemaChanged = "CREATE TABLE t1 (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id " +
	"TTL d + INTERVAL 4 DAY TO DISK 'default';\n" + clickHouseTTLActionTables

// TestApplyClickHouseTTLActionE2E applies TTL rules with TO DISK, TO VOLUME,
// RECOMPRESS and GROUP BY to ClickHouse, and applies the same schema again,
// which has to plan nothing although the server stores every rule in a
// spelling of its own. Measured on the batch branch against 24.10 and 26.11,
// the second apply planned MODIFY TTL for every table. A change of an
// INTERVAL's amount is still planned, and the apply after it plans nothing.
func TestApplyClickHouseTTLActionE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server string
		url    string
		wantT4 string
	}{
		{
			server: "current",
			url:    dbtarget.URL(c, dbtarget.ClickHouse),
			wantT4: "t4: d + toIntervalDay(1) WHERE x = 1, " +
				"d + toIntervalMonth(1) GROUP BY (id) SET x = max(x), y = ((min(y) > 0) AND (max(y) > 0))",
		},
		{
			server: "24.10",
			url:    dbtarget.URL(c, dbtarget.ClickHouse2410),
			wantT4: "t4: d + toIntervalDay(1) WHERE x = 1, " +
				"d + toIntervalMonth(1) GROUP BY id SET x = max(x), y = (min(y) > 0) AND (max(y) > 0)",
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

			created := apply(clickHouseTTLActionSchema)
			createdTTL := catalogReadBack(c, database, []string{intervalTTLRead})
			changed := apply(clickHouseTTLActionSchemaChanged)
			changedTTL := catalogReadBack(c, database, []string{intervalTTLRead})

			wantTTL := []string{
				"t1: d + toIntervalDay(3) TO DISK 'default'",
				"t2: d + toIntervalDay(3) TO VOLUME 'default'",
				"t3: d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(3))",
				test.wantT4,
			}
			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdTTL, qt.DeepEquals, [][]string{wantTTL})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t1` MODIFY TTL d + INTERVAL 4 DAY TO DISK 'default';\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`t2`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`t3`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`t4`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedTTL, qt.DeepEquals, [][]string{
				append([]string{"t1: d + toIntervalDay(4) TO DISK 'default'"}, wantTTL[1:]...),
			})
		})
	}
}
