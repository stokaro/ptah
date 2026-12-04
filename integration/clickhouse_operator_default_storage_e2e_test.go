//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseOperatorDefaultStorageSchema writes a CODEC and a TTL after a
// default and a computed expression that hold an operator and no
// parentheses.
const clickHouseOperatorDefaultStorageSchema = "CREATE TABLE t (id UInt64, d DateTime, " +
	"n Int32 DEFAULT 1 + 1 CODEC(ZSTD(1)) TTL d + INTERVAL 1 DAY, " +
	"m Int64 MATERIALIZED id + 1 CODEC(ZSTD(1))" +
	") ENGINE = MergeTree ORDER BY id;\n"

// clickHouseOperatorDefaultStorageSchemaChanged changes the default of n and
// keeps its CODEC and TTL.
const clickHouseOperatorDefaultStorageSchemaChanged = "CREATE TABLE t (id UInt64, d DateTime, " +
	"n Int32 DEFAULT 1 + 2 CODEC(ZSTD(1)) TTL d + INTERVAL 1 DAY, " +
	"m Int64 MATERIALIZED id + 1 CODEC(ZSTD(1))" +
	") ENGINE = MergeTree ORDER BY id;\n"

// operatorDefaultStorageRead lists the value expression and the codec of each
// column of t, as system.columns reports them.
const operatorDefaultStorageRead = "SELECT concat(name, ' ', default_kind, ' ', default_expression, ' | ', compression_codec) " +
	"FROM system.columns WHERE database = currentDatabase() AND table = 't' AND default_kind != ''"

// operatorDefaultTTLRead reads the column TTL of n from the statement the
// server keeps for t.
const operatorDefaultTTLRead = "SELECT extract(create_table_query, 'TTL [^,]*') FROM system.tables " +
	"WHERE database = currentDatabase() AND name = 't'"

// TestApplyClickHouseOperatorDefaultStorageE2E applies a CODEC and a TTL
// written after an operator default, and applies the same schema again, which
// has to plan nothing. Read into the default, the clauses leave the column
// without a codec and a TTL, and the second apply plans the default again
// with REMOVE CODEC and REMOVE TTL. A change of the default is planned alone,
// and the apply after it plans nothing.
func TestApplyClickHouseOperatorDefaultStorageE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server string
		url    string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse)},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410)},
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

			created := apply(clickHouseOperatorDefaultStorageSchema)
			createdRead := catalogReadBack(c, database, []string{operatorDefaultStorageRead, operatorDefaultTTLRead})
			changed := apply(clickHouseOperatorDefaultStorageSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{operatorDefaultStorageRead, operatorDefaultTTLRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{"m MATERIALIZED id + 1 | CODEC(ZSTD(1))", "n DEFAULT 1 + 1 | CODEC(ZSTD(1))"},
				{"TTL d + toIntervalDay(1)"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `n` DEFAULT 1 + 2;\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "REMOVE")
			c.Assert(changed[0], qt.Not(qt.Contains), "`m`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{
				{"m MATERIALIZED id + 1 | CODEC(ZSTD(1))", "n DEFAULT 1 + 2 | CODEC(ZSTD(1))"},
				{"TTL d + toIntervalDay(1)"},
			})
		})
	}
}
