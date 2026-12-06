package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// TestSplitSQLStatementsForDialect_RoutineSourceInDollarQuotes pins where a
// MySQL script ends a statement around a dollar sign. MySQL 26.10 stores a
// routine in JavaScript whose source stands between dollar quotes, and runs
// the file through the mysql client, so the semicolons of the source are the
// routine's. Anywhere else the dollar sign is a name character, as MySQL 8.4
// reads it everywhere: `$$` names a column, and the semicolon after it ends
// the statement. MariaDB runs no routine in another language, and reads the
// dollar signs as names there too.
func TestSplitSQLStatementsForDialect_RoutineSourceInDollarQuotes(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		script  string
		want    []string
	}{
		{
			name:    "a JavaScript function",
			dialect: "mysql",
			script:  "CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS $$ let y = x; return y + 1; $$;\nSELECT 1;\n",
			want: []string{
				"CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS $$ let y = x; return y + 1; $$",
				"SELECT 1",
			},
		},
		{
			name:    "a tagged quote and a comment before it",
			dialect: "mysql",
			script:  "CREATE PROCEDURE p() language javascript /* src */ as $js$ console.log(1); $js$;\nSELECT 1;\n",
			want: []string{
				"CREATE PROCEDURE p() language javascript /* src */ as $js$ console.log(1); $js$",
				"SELECT 1",
			},
		},
		{
			name:    "a name made of dollar signs",
			dialect: "mysql",
			script:  "SELECT 1 AS $$;\nSELECT 2 AS $$;\n",
			want:    []string{"SELECT 1 AS $$", "SELECT 2 AS $$"},
		},
		{
			name:    "an SQL routine",
			dialect: "mysql",
			script:  "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL AS $$;\nSELECT 2 AS $$;\n",
			want:    []string{"CREATE FUNCTION f() RETURNS INT LANGUAGE SQL AS $$", "SELECT 2 AS $$"},
		},
		{
			name:    "MariaDB",
			dialect: "mariadb",
			script:  "CREATE FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT AS $$ a; b $$;\n",
			want:    []string{"CREATE FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT AS $$ a", "b $$"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitSQLStatementsForDialect(test.script, test.dialect), qt.DeepEquals, test.want)
		})
	}
}
