//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseTupleDefaultSchema declares tuple defaults in spellings the server
// stores otherwise, and an INTERVAL whose string holds two amounts, which the
// server stores as a tuple of calls, in a default and a TTL rule.
const clickHouseTupleDefaultSchema = "CREATE TABLE t (id UInt64, d DateTime, " +
	"packed Tuple(UInt8, String) DEFAULT (1,'x'), " +
	"called Tuple(UInt8, String) DEFAULT tuple(2, 'y'), " +
	"nested Tuple(Tuple(UInt8, UInt8), UInt8) DEFAULT ((1,2),3), " +
	"later DateTime DEFAULT now() + INTERVAL '1 day 2 hour'" +
	") ENGINE = MergeTree ORDER BY id TTL d + INTERVAL '1 day 2 hour';\n"

// clickHouseTupleDefaultSchemaChanged changes one element of packed's default,
// which the comparison has to see through the same reading.
const clickHouseTupleDefaultSchemaChanged = "CREATE TABLE t (id UInt64, d DateTime, " +
	"packed Tuple(UInt8, String) DEFAULT (1,'z'), " +
	"called Tuple(UInt8, String) DEFAULT tuple(2, 'y'), " +
	"nested Tuple(Tuple(UInt8, UInt8), UInt8) DEFAULT ((1,2),3), " +
	"later DateTime DEFAULT now() + INTERVAL '1 day 2 hour'" +
	") ENGINE = MergeTree ORDER BY id TTL d + INTERVAL '1 day 2 hour';\n"

// tupleDefaultsRead lists the default of each column of t, as system.columns
// reports it.
const tupleDefaultsRead = "SELECT concat(name, ' ', default_expression) FROM system.columns " +
	"WHERE database = currentDatabase() AND table = 't' AND default_kind = 'DEFAULT'"

// tupleTTLRead reads the TTL of t, as system.tables reports it in engine_full.
const tupleTTLRead = "SELECT extract(engine_full, 'TTL (.*) SETTINGS') FROM system.tables " +
	"WHERE database = currentDatabase() AND name = 't'"

// TestApplyClickHouseTupleDefaultE2E applies tuple defaults and an INTERVAL
// string of two amounts to ClickHouse, and applies the same schema again,
// which has to plan nothing although the server stores each in a spelling of
// its own. Measured on the batch branch against 24.10 and 26.11, the second
// apply planned MODIFY COLUMN for packed, nested and later on both lines and
// for called on 24.10, and MODIFY TTL on both. A change of one element is
// still planned, and the apply after it plans nothing.
func TestApplyClickHouseTupleDefaultE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server     string
		url        string
		wantCalled string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse), wantCalled: "called tuple(2, 'y')"},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410), wantCalled: "called (2, 'y')"},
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

			created := apply(clickHouseTupleDefaultSchema)
			createdRead := catalogReadBack(c, database, []string{tupleDefaultsRead, tupleTTLRead})
			changed := apply(clickHouseTupleDefaultSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{tupleDefaultsRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					test.wantCalled,
					"later now() + (toIntervalDay(1), toIntervalHour(2))",
					"nested ((1, 2), 3)",
					"packed (1, 'x')",
				},
				{"d + (toIntervalDay(1), toIntervalHour(2))"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `packed` Tuple(UInt8, String) DEFAULT (1,'z');\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`called`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`later`")
			c.Assert(changed[0], qt.Not(qt.Contains), "MODIFY TTL")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{{
				test.wantCalled,
				"later now() + (toIntervalDay(1), toIntervalHour(2))",
				"nested ((1, 2), 3)",
				"packed (1, 'z')",
			}})
		})
	}
}
