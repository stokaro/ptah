//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseArrayDefaultSchema declares array, map and tuple defaults, in the
// spelling SHOW CREATE TABLE prints and without the spaces it adds.
const clickHouseArrayDefaultSchema = "CREATE TABLE t (id UInt64, " +
	"tags Array(String) DEFAULT ['a', 'b'], " +
	"packed Array(String) DEFAULT ['a','b'], " +
	"nested Array(Array(UInt8)) DEFAULT [[1,2],[3]], " +
	"empty Array(String) DEFAULT [], " +
	"numbers Array(UInt8) DEFAULT array(1, 2), " +
	"ok UInt8 DEFAULT has(tags, 'a') AND tags = ['a', 'b'], " +
	"pairs Array(Tuple(UInt8, String)) DEFAULT [(1, 'x')], " +
	"m Map(String, UInt8) DEFAULT map('a',1), " +
	"tp Tuple(UInt8, String) DEFAULT (1, 'x')" +
	") ENGINE = MergeTree ORDER BY id;\n"

// arrayDefaultsRead lists the default of each column of t, as system.columns
// reports it.
const arrayDefaultsRead = "SELECT concat(name, ' ', default_expression) FROM system.columns " +
	"WHERE database = currentDatabase() AND table = 't' AND default_kind = 'DEFAULT'"

// arrayValuesRead reads the values a row inserted with only its id took.
const arrayValuesRead = "SELECT concat(toString(tags), ' ', toString(packed), ' ', toString(nested), ' ', " +
	"toString(empty), ' ', toString(numbers), ' ', toString(ok), ' ', toString(pairs), ' ', toString(m), ' ', " +
	"toString(tp)) FROM t"

// TestApplyClickHouseArrayDefaultE2E applies array, map and tuple defaults to
// ClickHouse and applies the same schema again, which has to plan nothing
// although the server stores most of them with spaces of its own. Measured on
// master, the parser refused DEFAULT ['a', 'b'] with `unexpected token for
// default value: [`. A change of one element is still planned, and the apply
// after it plans nothing.
func TestApplyClickHouseArrayDefaultE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server      string
		url         string
		wantNumbers string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse), wantNumbers: "numbers array(1, 2)"},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410), wantNumbers: "numbers [1, 2]"},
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

			created := apply(clickHouseArrayDefaultSchema)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO t (id) VALUES (1)")
			c.Assert(err, qt.IsNil)
			createdRead := catalogReadBack(c, database, []string{arrayDefaultsRead, arrayValuesRead})
			changed := apply(clickHouseArrayDefaultSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{arrayDefaultsRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					"empty []",
					"m map('a', 1)",
					"nested [[1, 2], [3]]",
					test.wantNumbers,
					"ok has(tags, 'a') AND (tags = ['a', 'b'])",
					"packed ['a', 'b']",
					"pairs [(1, 'x')]",
					"tags ['a', 'b']",
					"tp (1, 'x')",
				},
				{"['a','b'] ['a','b'] [[1,2],[3]] [] [1,2] 1 [(1,'x')] {'a':1} (1,'x')"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `packed` Array(String) DEFAULT ['a','c'];\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`tags`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`nested`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{{
				"empty []",
				"m map('a', 1)",
				"nested [[1, 2], [3]]",
				test.wantNumbers,
				"ok has(tags, 'a') AND (tags = ['a', 'b'])",
				"packed ['a', 'c']",
				"pairs [(1, 'x')]",
				"tags ['a', 'b']",
				"tp (1, 'x')",
			}})
		})
	}
}

// clickHouseArrayDefaultSchemaChanged changes one element of packed's default,
// which the comparison has to see through the same reading.
const clickHouseArrayDefaultSchemaChanged = "CREATE TABLE t (id UInt64, " +
	"tags Array(String) DEFAULT ['a', 'b'], " +
	"packed Array(String) DEFAULT ['a','c'], " +
	"nested Array(Array(UInt8)) DEFAULT [[1,2],[3]], " +
	"empty Array(String) DEFAULT [], " +
	"numbers Array(UInt8) DEFAULT array(1, 2), " +
	"ok UInt8 DEFAULT has(tags, 'a') AND tags = ['a', 'b'], " +
	"pairs Array(Tuple(UInt8, String)) DEFAULT [(1, 'x')], " +
	"m Map(String, UInt8) DEFAULT map('a',1), " +
	"tp Tuple(UInt8, String) DEFAULT (1, 'x')" +
	") ENGINE = MergeTree ORDER BY id;\n"
