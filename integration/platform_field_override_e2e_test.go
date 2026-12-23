//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestApplyConvergesOnAPlatformFieldOverrideE2E applies an entity whose fields
// give an engine its own type, default, comment or check. The server stores
// what the override says, and the second apply plans nothing. Compared by the
// values without the override, every later apply plans the same change again,
// which on SQLite rebuilds the table.
func TestApplyConvergesOnAPlatformFieldOverrideE2E(t *testing.T) {
	tests := []struct {
		name     string
		database func(c *qt.C) string
		table    string
		fields   []string
		read     string
		want     []string
	}{
		{
			name: "sqlite",
			database: func(c *qt.C) string {
				return "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "target.db"))
			},
			table: `name="t"`,
			fields: []string{
				`name="id" type="INTEGER" primary="true" not_null="true"`,
				`name="o" type="TEXT" not_null="true" platform.sqlite.type="INTEGER"`,
				`name="d" type="INTEGER" not_null="true" default="1" platform.sqlite.default="2"`,
				`name="k" type="INTEGER" not_null="true" check="k > 0" platform.sqlite.check="k > 1"`,
			},
			read: "SELECT name || ' ' || type || ' ' || coalesce(dflt_value, '-') FROM pragma_table_info('t')",
			want: []string{"d INTEGER 2", "id INTEGER -", "k INTEGER -", "o INTEGER -"},
		},
		{
			name: "postgres",
			database: func(c *qt.C) string {
				return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
			},
			table: `name="t"`,
			fields: []string{
				`name="id" type="BIGINT" primary="true" not_null="true"`,
				`name="o" type="TEXT" not_null="true" platform.postgres.type="BIGINT"`,
				`name="d" type="INTEGER" not_null="true" default="1" platform.postgres.default="2"`,
				`name="n" type="TEXT" not_null="true" comment="shared" platform.postgres.comment="own"`,
			},
			read: "SELECT attname || ' ' || format_type(atttypid, atttypmod) || ' ' || " +
				"coalesce(pg_get_expr(adbin, adrelid), '-') || ' ' || coalesce(col_description(attrelid, attnum), '-') " +
				"FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum " +
				"WHERE attrelid = 't'::regclass AND attnum > 0",
			want: []string{"d integer 2 -", "id bigint - -", "n text - own", "o bigint - -"},
		},
		{
			name: "clickhouse",
			database: func(c *qt.C) string {
				return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), limitedDropDatabase, renameInPath)
			},
			table: `name="t" platform.clickhouse.order_by="id"`,
			fields: []string{
				`name="id" type="BIGINT" primary="true" not_null="true"`,
				`name="o" type="TEXT" not_null="true" platform.clickhouse.type="UInt32"`,
				`name="d" type="INTEGER" not_null="true" default="1" platform.clickhouse.default="2"`,
				`name="n" type="TEXT" not_null="true" comment="shared" platform.clickhouse.comment="own"`,
			},
			read: "SELECT concat(name, ' ', type, ' ', default_expression, ' ', comment) FROM system.columns " +
				"WHERE database = currentDatabase() AND table = 't'",
			want: []string{"d Int32 '2' ", "id Int64  ", "n String  own", "o UInt32  "},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := test.database(c)

			applied, again := appliedTwice(c, database, annotatedEntityDirectory(c, test.table, test.fields...))

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(catalogReadBack(c, database, []string{test.read}), qt.DeepEquals, [][]string{test.want})
		})
	}
}
