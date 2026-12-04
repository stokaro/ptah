//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseElementAccessSchema declares defaults and an alias that take one
// element of an array, in the spellings the server prints in parentheses.
const clickHouseElementAccessSchema = "CREATE TABLE t (id UInt64, " +
	"tags Array(Int32) DEFAULT [5, 6], " +
	"first Int32 DEFAULT [1, 2][1], " +
	"sum Int32 DEFAULT [1,2][1] + 1, " +
	"negated Int32 DEFAULT -[1,2][1], " +
	"nested Int32 DEFAULT [[1,2],[3]][1][2], " +
	"alias Int32 ALIAS tags[1]" +
	") ENGINE = MergeTree ORDER BY id;\n"

// clickHouseElementAccessSchemaChanged takes another element in sum.
const clickHouseElementAccessSchemaChanged = "CREATE TABLE t (id UInt64, " +
	"tags Array(Int32) DEFAULT [5, 6], " +
	"first Int32 DEFAULT [1, 2][1], " +
	"sum Int32 DEFAULT [1,2][2] + 1, " +
	"negated Int32 DEFAULT -[1,2][1], " +
	"nested Int32 DEFAULT [[1,2],[3]][1][2], " +
	"alias Int32 ALIAS tags[1]" +
	") ENGINE = MergeTree ORDER BY id;\n"

// elementAccessRead lists the value expression of each column of t, as
// system.columns reports it.
const elementAccessRead = "SELECT concat(name, ' ', default_kind, ' ', default_expression) FROM system.columns " +
	"WHERE database = currentDatabase() AND table = 't' AND default_kind != ''"

// elementValuesRead reads the values a row inserted with only its id took.
const elementValuesRead = "SELECT concat(toString(first), ' ', toString(sum), ' ', toString(negated), ' ', " +
	"toString(nested), ' ', toString(alias)) FROM t"

// TestApplyClickHouseElementAccessDefaultE2E applies defaults that index an
// array, and applies the same schema again, which has to plan nothing
// although the server stores [1,2][1] + 1 as ([1, 2][1]) + 1. Measured on
// master, the parser refused DEFAULT [1, 2][1] with `expected ',' or ')' after
// table element`. A change of the index is still planned, and the apply after
// it plans nothing.
func TestApplyClickHouseElementAccessDefaultE2E(t *testing.T) {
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

			created := apply(clickHouseElementAccessSchema)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO t (id) VALUES (1)")
			c.Assert(err, qt.IsNil)
			createdRead := catalogReadBack(c, database, []string{elementAccessRead, elementValuesRead})
			changed := apply(clickHouseElementAccessSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{elementAccessRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					"alias ALIAS tags[1]",
					"first DEFAULT [1, 2][1]",
					"negated DEFAULT -([1, 2][1])",
					"nested DEFAULT ([[1, 2], [3]][1])[2]",
					"sum DEFAULT ([1, 2][1]) + 1",
					"tags DEFAULT [5, 6]",
				},
				{"1 2 -1 2 5"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `sum` Int32 DEFAULT [1,2][2] + 1;\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`negated`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`nested`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{{
				"alias ALIAS tags[1]",
				"first DEFAULT [1, 2][1]",
				"negated DEFAULT -([1, 2][1])",
				"nested DEFAULT ([[1, 2], [3]][1])[2]",
				"sum DEFAULT ([1, 2][2]) + 1",
				"tags DEFAULT [5, 6]",
			}})
		})
	}
}
