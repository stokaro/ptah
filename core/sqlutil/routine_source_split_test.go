package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithCommentsForDialect_RoutineSourceInDollarQuotes pins where a
// MySQL script ends a statement around a dollar sign. MySQL 26.10 stores a
// routine in JavaScript whose source stands between dollar quotes, and runs
// the file through the mysql client, so the semicolons of the source are the
// routine's. MySQL takes the routine's characteristics in any order, so the
// language need not stand right before AS, and a parameter named language is
// not the routine's LANGUAGE clause. Anywhere else the dollar sign is a name
// character, as MySQL 8.4 reads it everywhere, and opens no string: the
// semicolon after a `$$` ends the statement. MySQL 8.4.13 and 26.10 refuse
// `$$` as a name with Error 1064 and take `$a`, so those rows pin where the
// text is cut, not text a server runs. MariaDB runs no routine in another
// language, and reads the dollar signs as names there too.
func TestSplitStatementsWithCommentsForDialect_RoutineSourceInDollarQuotes(t *testing.T) {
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
			name:    "a characteristic after the language, and a definer",
			dialect: "mysql",
			script: "CREATE DEFINER = CURRENT_USER() FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ a; b $$;\n" +
				"SELECT 1;\n",
			want: []string{
				"CREATE DEFINER = CURRENT_USER() FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ a; b $$",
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
			name:    "a query naming a function and a language",
			dialect: "mysql",
			script:  "SELECT function, language javascript, 1 AS $$ FROM t;\nSELECT 2 AS $$;\n",
			want:    []string{"SELECT function, language javascript, 1 AS $$ FROM t", "SELECT 2 AS $$"},
		},
		{
			name:    "an SQL routine whose body declares a language variable",
			dialect: "mysql",
			script:  "CREATE PROCEDURE p() BEGIN DECLARE language TEXT; SELECT 1 AS $$; END;\nSELECT 2 AS $$;\n",
			want:    []string{"CREATE PROCEDURE p() BEGIN DECLARE language TEXT; SELECT 1 AS $$; END", "SELECT 2 AS $$"},
		},
		{
			name:    "a parameter named language",
			dialect: "mysql",
			script:  "CREATE FUNCTION f(language VARCHAR(10)) RETURNS VARCHAR(10) DETERMINISTIC RETURN (SELECT language AS $$);\nSELECT 2;\n",
			want: []string{
				"CREATE FUNCTION f(language VARCHAR(10)) RETURNS VARCHAR(10) DETERMINISTIC RETURN (SELECT language AS $$)",
				"SELECT 2",
			},
		},
		{
			name:    "a procedure whose parameter is named language",
			dialect: "mysql",
			script:  "CREATE PROCEDURE p(language INT) SELECT language AS $$;\nSELECT 2;\n",
			want:    []string{"CREATE PROCEDURE p(language INT) SELECT language AS $$", "SELECT 2"},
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
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.script, test.dialect), qt.DeepEquals, test.want)
		})
	}
}
