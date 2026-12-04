//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseBareDefaultSchema declares defaults and computed expressions
// written without parentheses: a CASE expression, a name or a number with a
// `::` cast after it, and an expression that opens with INTERVAL, followed by
// the column clauses a default written in parentheses ends at.
const clickHouseBareDefaultSchema = "CREATE TABLE t (id UInt64, d DateTime, " +
	"searched Int32 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END, " +
	"simple Int32 DEFAULT case id when 1 then 2 else 3 end, " +
	"nulled Nullable(Int32) DEFAULT CASE WHEN id > 0 THEN NULL ELSE 1 END COMMENT 'n', " +
	"summed Nullable(Int32) DEFAULT 1 + CASE WHEN id > 1 THEN NULL ELSE 1 END, " +
	"recast Int64 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64, " +
	"cast Int64 DEFAULT id::Int64 CODEC(ZSTD(1)), " +
	"negated Int64 DEFAULT -id::Int64, " +
	"number Int32 DEFAULT 010::Int32, " +
	"later DateTime DEFAULT INTERVAL 1 DAY + d, " +
	"spelled DateTime DEFAULT INTERVAL '1 day' + d TTL d + INTERVAL 1 DAY, " +
	"computed Int64 MATERIALIZED id::Int64 + 1, " +
	"aliased Int32 ALIAS CASE WHEN id > 0 THEN 1 ELSE 0 END" +
	") ENGINE = MergeTree ORDER BY id;\n"

// clickHouseBareDefaultSchemaChanged changes the branch value of searched and
// the amount of later.
const clickHouseBareDefaultSchemaChanged = "CREATE TABLE t (id UInt64, d DateTime, " +
	"searched Int32 DEFAULT CASE WHEN id > 0 THEN 2 ELSE 0 END, " +
	"simple Int32 DEFAULT case id when 1 then 2 else 3 end, " +
	"nulled Nullable(Int32) DEFAULT CASE WHEN id > 0 THEN NULL ELSE 1 END COMMENT 'n', " +
	"summed Nullable(Int32) DEFAULT 1 + CASE WHEN id > 1 THEN NULL ELSE 1 END, " +
	"recast Int64 DEFAULT CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64, " +
	"cast Int64 DEFAULT id::Int64 CODEC(ZSTD(1)), " +
	"negated Int64 DEFAULT -id::Int64, " +
	"number Int32 DEFAULT 010::Int32, " +
	"later DateTime DEFAULT INTERVAL 2 DAY + d, " +
	"spelled DateTime DEFAULT INTERVAL '1 day' + d TTL d + INTERVAL 1 DAY, " +
	"computed Int64 MATERIALIZED id::Int64 + 1, " +
	"aliased Int32 ALIAS CASE WHEN id > 0 THEN 1 ELSE 0 END" +
	") ENGINE = MergeTree ORDER BY id;\n"

// bareDefaultsRead lists the value expression of each column of t, its
// comment and its codec, as system.columns reports them.
const bareDefaultsRead = "SELECT concat(name, ' ', default_kind, ' ', default_expression, ' | ', comment, ' | ', compression_codec) " +
	"FROM system.columns WHERE database = currentDatabase() AND table = 't' AND default_kind != ''"

// bareTTLRead reads the column TTL of spelled from the statement the server
// keeps for t.
const bareTTLRead = "SELECT extract(create_table_query, 'TTL [^,]*') FROM system.tables " +
	"WHERE database = currentDatabase() AND name = 't'"

// bareValuesRead reads the values a row inserted with only its id and d took.
const bareValuesRead = "SELECT concat(toString(searched), ' ', toString(simple), ' ', ifNull(toString(nulled), 'NULL'), ' ', " +
	"toString(summed), ' ', toString(recast), ' ', toString(cast), ' ', toString(negated), ' ', toString(number), ' ', " +
	"toString(later), ' ', toString(spelled), ' ', toString(computed), ' ', toString(aliased)) FROM t"

// TestApplyClickHouseBareDefaultExpressionE2E applies defaults written as a
// bare CASE expression, as a name or a number with a `::` cast after it, and
// opening with INTERVAL, and applies the same schema again, which has to plan
// nothing although the server stores each in a spelling of its own. Measured
// on the batch branch, the parser refused the file at the word after CASE,
// at the `::` and at the amount after INTERVAL. The COMMENT, CODEC and TTL
// after a default stay the column's. A change of one default is still
// planned, and the apply after it plans nothing.
func TestApplyClickHouseBareDefaultExpressionE2E(t *testing.T) {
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

			created := apply(clickHouseBareDefaultSchema)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO t (id, d) VALUES (1, '2100-01-01 00:00:00')")
			c.Assert(err, qt.IsNil)
			createdRead := catalogReadBack(c, database, []string{bareDefaultsRead, bareTTLRead, bareValuesRead})
			changed := apply(clickHouseBareDefaultSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{bareDefaultsRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					"aliased ALIAS multiIf(id > 0, 1, 0) |  | ",
					"cast DEFAULT CAST(id, 'Int64') |  | CODEC(ZSTD(1))",
					"computed MATERIALIZED CAST(id, 'Int64') + 1 |  | ",
					"later DEFAULT toIntervalDay(1) + d |  | ",
					"negated DEFAULT -CAST(id, 'Int64') |  | ",
					"nulled DEFAULT multiIf(id > 0, NULL, 1) | n | ",
					"number DEFAULT CAST('010', 'Int32') |  | ",
					"recast DEFAULT CAST(multiIf(id > 0, 1, 0), 'Int64') |  | ",
					"searched DEFAULT multiIf(id > 0, 1, 0) |  | ",
					"simple DEFAULT caseWithExpression(id, 1, 2, 3) |  | ",
					"spelled DEFAULT toIntervalDay(1) + d |  | ",
					"summed DEFAULT 1 + multiIf(id > 1, NULL, 1) |  | ",
				},
				{"TTL d + toIntervalDay(1)"},
				{"1 2 NULL 2 1 1 -1 10 2100-01-02 00:00:00 2100-01-02 00:00:00 2 1"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `searched` DEFAULT CASE WHEN id > 0 THEN 2 ELSE 0 END;\n")
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `later` DEFAULT INTERVAL 2 DAY + d;\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`simple`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`cast`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`spelled`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{{
				"aliased ALIAS multiIf(id > 0, 1, 0) |  | ",
				"cast DEFAULT CAST(id, 'Int64') |  | CODEC(ZSTD(1))",
				"computed MATERIALIZED CAST(id, 'Int64') + 1 |  | ",
				"later DEFAULT toIntervalDay(2) + d |  | ",
				"negated DEFAULT -CAST(id, 'Int64') |  | ",
				"nulled DEFAULT multiIf(id > 0, NULL, 1) | n | ",
				"number DEFAULT CAST('010', 'Int32') |  | ",
				"recast DEFAULT CAST(multiIf(id > 0, 1, 0), 'Int64') |  | ",
				"searched DEFAULT multiIf(id > 0, 2, 0) |  | ",
				"simple DEFAULT caseWithExpression(id, 1, 2, 3) |  | ",
				"spelled DEFAULT toIntervalDay(1) + d |  | ",
				"summed DEFAULT 1 + multiIf(id > 1, NULL, 1) |  | ",
			}})
		})
	}
}
