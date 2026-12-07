package sqllint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

// TestLintSource_TemporaryObjectIsUnsupportedStatement lints statements that
// create a temporary table or view. The parser refuses them with the refusal a
// schema read gives, and a server runs them: sqlite3 3.54.0 and PostgreSQL 18.7
// both run `CREATE TEMP TABLE t (a INTEGER PRIMARY KEY)`. So the finding is
// coverage/unsupported-statement, the rule for a statement the parser does not
// read. Classified by its text alone, the refusal names no unsupported target
// and reads as correctness/syntax-error, which says no server runs it.
func TestLintSource_TemporaryObjectIsUnsupportedStatement(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{
			name: "SQLite TEMP TABLE", dialect: "sqlite",
			sql: "CREATE TEMP TABLE t (a INTEGER PRIMARY KEY);",
			want: "the SQL parser does not read this statement, which a server may still accept: CREATE TEMP TABLE: " +
				"a temporary table belongs to the session that creates it, and the server keeps it apart from the schema " +
				"a file declares; leave it out of the schema file",
		},
		{
			name: "SQLite TEMP VIEW", dialect: "sqlite",
			sql: "CREATE TEMP VIEW v AS SELECT 1 AS x;",
			want: "the SQL parser does not read this statement, which a server may still accept: CREATE TEMP VIEW: " +
				"a temporary view belongs to the session that creates it, and the server keeps it apart from the schema " +
				"a file declares; leave it out of the schema file",
		},
		{
			name: "PostgreSQL TEMPORARY TABLE", dialect: "postgres",
			sql: "CREATE TEMPORARY TABLE t (a int PRIMARY KEY);",
			want: "the SQL parser does not read this statement, which a server may still accept: CREATE TEMPORARY TABLE: " +
				"a temporary table belongs to the session that creates it, and the server keeps it apart from the schema " +
				"a file declares; leave it out of the schema file",
		},
		{
			name: "PostgreSQL GLOBAL TEMP SEQUENCE", dialect: "postgres",
			sql: "CREATE GLOBAL TEMP SEQUENCE s;",
			want: "the SQL parser does not read this statement, which a server may still accept: CREATE GLOBAL TEMP SEQUENCE: " +
				"a temporary sequence belongs to the session that creates it, and the server keeps it apart from the schema " +
				"a file declares; leave it out of the schema file",
		},
		{
			name: "Oracle GLOBAL TEMPORARY TABLE", dialect: "oracle",
			sql: "CREATE GLOBAL TEMPORARY TABLE gtt (a NUMBER PRIMARY KEY) ON COMMIT PRESERVE ROWS;",
			want: "the SQL parser does not read this statement, which a server may still accept: CREATE GLOBAL TEMPORARY TABLE " +
				"is unsupported: oracle keeps the definition of a global temporary table in the schema and its rows in each " +
				"session, and Ptah does not model such a table",
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := sqllint.LintSource(t.Context(),
				sqllint.Source{Name: "t.sql", SQL: row.sql},
				sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: row.dialect},
			)

			c.Assert(err, qt.IsNil)
			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Rule, qt.Equals, sqllint.RuleUnsupportedStatement)
			c.Assert(findings[0].Severity, qt.Equals, sqllint.SeverityError)
			c.Assert(findings[0].Message, qt.Equals, row.want)
		})
	}
}
