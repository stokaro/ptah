package importer_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// TestLiquibaseJoin_HappyPath imports changesets whose changes end without a
// semicolon. Liquibase runs each change on its own and needs none; in one file
// each change has to stay a statement of its own, in both directions.
func TestLiquibaseJoin_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		changes  string
		wantUp   string
		wantDown string
	}{
		{
			name:    "sql changes",
			dialect: "postgres",
			changes: `<sql>CREATE TABLE a (id int)</sql><sql>CREATE TABLE b (id int)</sql>` +
				`<rollback><sql>DROP TABLE b</sql><sql>DROP TABLE a</sql></rollback>`,
			wantUp:   "CREATE TABLE a (id int);\nCREATE TABLE b (id int);",
			wantDown: "DROP TABLE b;\nDROP TABLE a;",
		},
		{
			name:    "a trailing line comment",
			dialect: "postgres",
			changes: `<sql>CREATE TABLE a (id int) -- note</sql><sql>CREATE TABLE b (id int)</sql>`,
			wantUp:  "CREATE TABLE a (id int) -- note\n;\nCREATE TABLE b (id int);",
		},
		{
			name:    "a file without a final semicolon",
			dialect: "postgres",
			changes: `<sqlFile path="seed.sql"/><sql>CREATE TABLE b (id int);</sql>`,
			wantUp:  "INSERT INTO a VALUES (1);\nCREATE TABLE b (id int);",
		},
		{
			name:    "a sql change before a rendered one",
			dialect: "postgres",
			changes: `<sql>INSERT INTO a VALUES (1)</sql><dropTable tableName="b"/>`,
			wantUp:  "INSERT INTO a VALUES (1);\nDROP TABLE \"b\";",
		},
		{
			name:    "a change alone in its file",
			dialect: "postgres",
			changes: `<sql>CREATE TABLE a (id int)</sql>`,
			wantUp:  "CREATE TABLE a (id int)",
		},
		{
			name:    "a SQL Server routine body, which runs to the end of its batch",
			dialect: "sqlserver",
			changes: `<sql>CREATE PROCEDURE p AS SELECT 1</sql><sql>CREATE TABLE b (id int)</sql>`,
			wantUp:  "CREATE PROCEDURE p AS SELECT 1;\nGO\nCREATE TABLE b (id int);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			files := liquibaseXMLOneChangeSet(test.changes)
			files["seed.sql"] = &fstest.MapFile{Data: []byte("INSERT INTO a VALUES (1)\n")}

			result, err := parseLiquibaseFor(c, test.dialect, files)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Migrations, qt.HasLen, 1)
			c.Assert(result.Migrations[0].UpSQL, qt.Equals, test.wantUp)
			c.Assert(result.Migrations[0].DownSQL, qt.Equals, test.wantDown)
		})
	}
}

// TestLiquibaseJoin_StatementsStaySeparate_HappyPath splits the joined body the
// way the migrator does, and finds the changes the changelog wrote.
func TestLiquibaseJoin_StatementsStaySeparate_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		changes string
		want    []string
	}{
		{
			name:    "a trailing line comment on MySQL",
			dialect: "mysql",
			changes: `<sql>SELECT 1 # one</sql><sql>SELECT 2</sql>`,
			want:    []string{"SELECT 1 # one", "SELECT 2"},
		},
		{
			name:    "a routine body on SQL Server",
			dialect: "sqlserver",
			changes: `<sql>CREATE PROCEDURE p AS SELECT 1</sql><sql>CREATE TABLE b (id int)</sql>`,
			want:    []string{"CREATE PROCEDURE p AS SELECT 1;", "CREATE TABLE b (id int)"},
		},
		{
			name:    "a trigger body on SQLite",
			dialect: "sqlite",
			changes: `<sql>CREATE TRIGGER g AFTER INSERT ON t BEGIN DELETE FROM u; END</sql><sql>SELECT 2</sql>`,
			want:    []string{"CREATE TRIGGER g AFTER INSERT ON t BEGIN DELETE FROM u; END", "SELECT 2"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := parseLiquibaseFor(c, test.dialect, liquibaseXMLOneChangeSet(test.changes))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Migrations, qt.HasLen, 1)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(result.Migrations[0].UpSQL, test.dialect), qt.DeepEquals, test.want)
		})
	}
}
