package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
)

// A parsed statement holds the names its quotes spell, so rendering it quotes
// each name once. Kept with their quotes, a column "Id" rendered as """Id""",
// which is another column (stokaro/ptah#7752). A reference keeps its quotes,
// so a dot inside a table name stays part of it.
func TestRenderSQL_ParsedQuotedNames(t *testing.T) {
	tests := []struct {
		name, dialect, sql, want string
	}{
		{
			name: "a PostgreSQL table", dialect: platform.Postgres,
			sql: `CREATE TABLE "App"."T.dot" ("Id" int, "x""y" text, CONSTRAINT "ck" CHECK (true), UNIQUE ("Id"));`,
			want: "CREATE TABLE \"App\".\"T.dot\" (\n  \"Id\" int,\n  \"x\"\"y\" text,\n" +
				"  CONSTRAINT \"ck\" CHECK (true),\n  UNIQUE (\"Id\")\n);",
		},
		{
			name: "PostgreSQL column changes", dialect: platform.Postgres,
			sql:  `ALTER TABLE "T" DROP COLUMN "a.b", RENAME COLUMN "Id" TO "Key";`,
			want: "ALTER TABLE \"T\" DROP COLUMN \"a.b\";\nALTER TABLE \"T\" RENAME COLUMN \"Id\" TO \"Key\";",
		},
		{
			name: "a PostgreSQL grant", dialect: platform.Postgres,
			sql:  `GRANT SELECT ("Id") ON "T" TO "Reader";`,
			want: `GRANT SELECT ("Id") ON TABLE "T" TO "Reader";`,
		},
		{
			name: "a MySQL index", dialect: platform.MySQL,
			sql:  "CREATE INDEX `i` ON `t` (`a`);",
			want: "CREATE INDEX `i` ON `t` (`a`);",
		},
		{
			name: "a SQL Server constraint", dialect: platform.SQLServer,
			sql:  "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck];",
			want: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck];",
		},
		{
			name: "an Oracle column", dialect: platform.Oracle,
			sql:  `CREATE TABLE t ("Id" NUMBER);`,
			want: "CREATE TABLE t (\n  \"Id\" NUMBER\n);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := atlascompat.ParseSQL(test.sql, atlascompat.ParseSQLOptions{Dialect: test.dialect})
			c.Assert(err, qt.IsNil)

			rendered, err := builtin.RenderSQL(test.dialect, parsed)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.TrimSpace(rendered), qt.Equals, test.want)
		})
	}
}
