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
// nothing although the server stores each in a spelling of its own. Read as a
// value, CASE refuses the file at the word after it, a name at the `::`, and
// INTERVAL at the amount after it. The COMMENT, CODEC and TTL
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

// clickHouseSignedDefaultSchema declares a CASE expression and an INTERVAL
// with a sign before them, a `::` cast after an INTERVAL and inside one, and
// a unary plus before a name, a call and a cast, as defaults and as computed
// expressions.
const clickHouseSignedDefaultSchema = "CREATE TABLE t (id UInt64, d DateTime, " +
	"negcase Int32 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END, " +
	"negsum Int32 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END + 1, " +
	"pluscase Int32 DEFAULT +CASE WHEN id > 0 THEN 1 ELSE 0 END * 2, " +
	"negrecast Int64 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64 COMMENT 'r', " +
	"earlier DateTime DEFAULT -INTERVAL 1 DAY + d, " +
	"spelled DateTime DEFAULT +INTERVAL '1 day' + d TTL d + INTERVAL 1 DAY, " +
	"span IntervalDay DEFAULT INTERVAL 1 DAY::IntervalDay, " +
	"shifted DateTime DEFAULT d + INTERVAL 1 DAY::IntervalDay CODEC(ZSTD(1)), " +
	"counted DateTime DEFAULT INTERVAL id::UInt8 DAY + d, " +
	"plain Int64 DEFAULT +id, " +
	"doubled Int64 DEFAULT +abs(id) * 2, " +
	"recast Int64 DEFAULT +id::Int64, " +
	"computed Int64 MATERIALIZED +id::Int64 + 1, " +
	"aliased Int32 ALIAS -CASE WHEN id > 0 THEN 1 ELSE 0 END" +
	") ENGINE = MergeTree ORDER BY id;\n"

// clickHouseSignedDefaultSchemaChanged changes the branch value of negcase
// and the amount of span.
const clickHouseSignedDefaultSchemaChanged = "CREATE TABLE t (id UInt64, d DateTime, " +
	"negcase Int32 DEFAULT -CASE WHEN id > 0 THEN 2 ELSE 0 END, " +
	"negsum Int32 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END + 1, " +
	"pluscase Int32 DEFAULT +CASE WHEN id > 0 THEN 1 ELSE 0 END * 2, " +
	"negrecast Int64 DEFAULT -CASE WHEN id > 0 THEN 1 ELSE 0 END::Int64 COMMENT 'r', " +
	"earlier DateTime DEFAULT -INTERVAL 1 DAY + d, " +
	"spelled DateTime DEFAULT +INTERVAL '1 day' + d TTL d + INTERVAL 1 DAY, " +
	"span IntervalDay DEFAULT INTERVAL 2 DAY::IntervalDay, " +
	"shifted DateTime DEFAULT d + INTERVAL 1 DAY::IntervalDay CODEC(ZSTD(1)), " +
	"counted DateTime DEFAULT INTERVAL id::UInt8 DAY + d, " +
	"plain Int64 DEFAULT +id, " +
	"doubled Int64 DEFAULT +abs(id) * 2, " +
	"recast Int64 DEFAULT +id::Int64, " +
	"computed Int64 MATERIALIZED +id::Int64 + 1, " +
	"aliased Int32 ALIAS -CASE WHEN id > 0 THEN 1 ELSE 0 END" +
	") ENGINE = MergeTree ORDER BY id;\n"

// signedValuesRead reads the values a row inserted with only its id and d
// took.
const signedValuesRead = "SELECT concat(toString(negcase), ' ', toString(negsum), ' ', toString(pluscase), ' ', " +
	"toString(negrecast), ' ', toString(earlier), ' ', toString(spelled), ' ', toString(span), ' ', " +
	"toString(shifted), ' ', toString(counted), ' ', toString(plain), ' ', toString(doubled), ' ', " +
	"toString(recast), ' ', toString(computed), ' ', toString(aliased)) FROM t"

// TestApplyClickHouseSignedDefaultExpressionE2E applies defaults that open
// with a sign before CASE or INTERVAL, cast an INTERVAL with `::`, or write a
// unary plus, and applies the same schema again, which has to plan nothing.
// The server stores a negated CASE or INTERVAL as negate over the call it
// stores the word as, a `::` after an INTERVAL as a cast of that call, and
// drops a unary plus. Read as a name, a CASE or an INTERVAL after a sign
// refuses the file at the word after it; compared as written, an INTERVAL
// cast and a unary plus are planned again on every apply. A change of one
// default is still planned, and the apply after it plans nothing.
func TestApplyClickHouseSignedDefaultExpressionE2E(t *testing.T) {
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

			created := apply(clickHouseSignedDefaultSchema)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO t (id, d) VALUES (1, '2100-01-01 00:00:00')")
			c.Assert(err, qt.IsNil)
			createdRead := catalogReadBack(c, database, []string{bareDefaultsRead, bareTTLRead, signedValuesRead})
			changed := apply(clickHouseSignedDefaultSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{bareDefaultsRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					"aliased ALIAS -multiIf(id > 0, 1, 0) |  | ",
					"computed MATERIALIZED CAST(id, 'Int64') + 1 |  | ",
					"counted DEFAULT toIntervalDay(CAST(id, 'UInt8')) + d |  | ",
					"doubled DEFAULT abs(id) * 2 |  | ",
					"earlier DEFAULT (-toIntervalDay(1)) + d |  | ",
					"negcase DEFAULT -multiIf(id > 0, 1, 0) |  | ",
					"negrecast DEFAULT -CAST(multiIf(id > 0, 1, 0), 'Int64') | r | ",
					"negsum DEFAULT (-multiIf(id > 0, 1, 0)) + 1 |  | ",
					"plain DEFAULT id |  | ",
					"pluscase DEFAULT multiIf(id > 0, 1, 0) * 2 |  | ",
					"recast DEFAULT CAST(id, 'Int64') |  | ",
					"shifted DEFAULT d + CAST(toIntervalDay(1), 'IntervalDay') |  | CODEC(ZSTD(1))",
					"span DEFAULT CAST(toIntervalDay(1), 'IntervalDay') |  | ",
					"spelled DEFAULT toIntervalDay(1) + d |  | ",
				},
				{"TTL d + toIntervalDay(1)"},
				{"-1 0 2 -1 2099-12-31 00:00:00 2100-01-02 00:00:00 1 2100-01-02 00:00:00 2100-01-02 00:00:00 1 2 1 2 -1"},
			})
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `negcase` DEFAULT -CASE WHEN id > 0 THEN 2 ELSE 0 END;\n")
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `t` MODIFY COLUMN `span` DEFAULT INTERVAL 2 DAY::IntervalDay;\n")
			c.Assert(changed[0], qt.Not(qt.Contains), "`shifted`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`plain`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`earlier`")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{{
				"aliased ALIAS -multiIf(id > 0, 1, 0) |  | ",
				"computed MATERIALIZED CAST(id, 'Int64') + 1 |  | ",
				"counted DEFAULT toIntervalDay(CAST(id, 'UInt8')) + d |  | ",
				"doubled DEFAULT abs(id) * 2 |  | ",
				"earlier DEFAULT (-toIntervalDay(1)) + d |  | ",
				"negcase DEFAULT -multiIf(id > 0, 2, 0) |  | ",
				"negrecast DEFAULT -CAST(multiIf(id > 0, 1, 0), 'Int64') | r | ",
				"negsum DEFAULT (-multiIf(id > 0, 1, 0)) + 1 |  | ",
				"plain DEFAULT id |  | ",
				"pluscase DEFAULT multiIf(id > 0, 1, 0) * 2 |  | ",
				"recast DEFAULT CAST(id, 'Int64') |  | ",
				"shifted DEFAULT d + CAST(toIntervalDay(1), 'IntervalDay') |  | CODEC(ZSTD(1))",
				"span DEFAULT CAST(toIntervalDay(2), 'IntervalDay') |  | ",
				"spelled DEFAULT toIntervalDay(1) + d |  | ",
			}})
		})
	}
}
