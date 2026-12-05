//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseClauseWordSchema declares computed columns whose expression opens
// with a word that also opens a column clause: the columns ttl, codec, comment
// and statistics, and a NOT, each written right after MATERIALIZED, ALIAS or
// EPHEMERAL, some of them followed by the clause the word names.
const clickHouseClauseWordSchema = "CREATE TABLE t (id UInt64, d DateTime, " +
	"ttl UInt8, codec UInt8, comment UInt8, statistics UInt8, " +
	"bumped UInt8 MATERIALIZED ttl + 1, " +
	"stored UInt8 MATERIALIZED codec CODEC(ZSTD(1)), " +
	"expiring UInt8 MATERIALIZED ttl TTL d + INTERVAL 1 DAY, " +
	"named UInt8 ALIAS codec, " +
	"noted UInt8 ALIAS comment + 1 COMMENT 'c', " +
	"negated UInt8 ALIAS NOT ttl, " +
	"passed UInt8 EPHEMERAL statistics + 1, " +
	"held UInt8 EPHEMERAL ttl" +
	") ENGINE = MergeTree ORDER BY id;\n"

// clauseWordValuesRead reads the values the computed columns of a row took.
const clauseWordValuesRead = "SELECT concat(toString(bumped), ' ', toString(stored), ' ', toString(expiring), ' ', " +
	"toString(named), ' ', toString(noted), ' ', toString(negated)) FROM t"

// TestApplyClickHouseComputedClauseWordE2E applies computed columns whose
// expression opens with a word that also opens a column clause, and applies
// the same schema again, which has to plan nothing. ClickHouse reads such a
// word right after the kind as a name. Read as the clause, MATERIALIZED and
// ALIAS refuse the file for a missing expression, and the expression of an
// EPHEMERAL is lost to a column TTL. The CODEC, TTL and COMMENT after the
// expression stay the column's.
func TestApplyClickHouseComputedClauseWordE2E(t *testing.T) {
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
			c.Assert(os.WriteFile(file, []byte(clickHouseClauseWordSchema), 0o600), qt.IsNil)
			args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

			applied := runPtahIn(c, args...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			again := runPtahIn(c, args...)
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(),
				"INSERT INTO t (id, d, ttl, codec, comment, statistics) VALUES (1, '2100-01-01 00:00:00', 4, 5, 6, 7)")
			c.Assert(err, qt.IsNil)
			read := catalogReadBack(c, database, []string{bareDefaultsRead, bareTTLRead, clauseWordValuesRead})

			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(read, qt.DeepEquals, [][]string{
				{
					"bumped MATERIALIZED ttl + 1 |  | ",
					"expiring MATERIALIZED ttl |  | ",
					"held EPHEMERAL ttl |  | ",
					"named ALIAS codec |  | ",
					"negated ALIAS NOT ttl |  | ",
					"noted ALIAS comment + 1 | c | ",
					"passed EPHEMERAL statistics + 1 |  | ",
					"stored MATERIALIZED codec |  | CODEC(ZSTD(1))",
				},
				{"TTL d + toIntervalDay(1)"},
				{"5 5 4 5 7 0"},
			})
		})
	}
}
