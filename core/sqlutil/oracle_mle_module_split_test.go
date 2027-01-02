package sqlutil_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_EndsAnMLEModuleAtTheTerminatorLine cuts CREATE MLE
// MODULE statements, whose JavaScript code follows AS with no delimiter and
// runs to the `/` alone on its line, as SQL*Plus reads it. The semicolons,
// quotes and slashes inside the code end nothing. A module read from a file
// or a large object holds no code and ends at its semicolon, as CREATE MLE
// ENV does.
func TestSplitStatementsWithComments_EndsAnMLEModuleAtTheTerminatorLine(t *testing.T) {
	const module = "CREATE OR REPLACE MLE MODULE m LANGUAGE JAVASCRIPT AS\nexport function f(a) { const b = a + 1; return b; }"
	const quoted = "CREATE MLE MODULE IF NOT EXISTS \"APP\".\"M\" LANGUAGE JAVASCRIPT VERSION '1.0' AS\n" +
		"// it's a comment; with a / inside\nexport function half(a) {\n  return a / 2; // ;\n}\nconst s = 'END;';"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "code that holds semicolons", sql: module + "\n/\nCREATE TABLE t (id NUMBER);",
			want: []string{module, "CREATE TABLE t (id NUMBER)"}},
		{name: "a header with a quoted name and a version, and code with quotes and slashes", sql: quoted + "\n  /  \nCREATE TABLE t (id NUMBER);",
			want: []string{quoted, "CREATE TABLE t (id NUMBER)"}},
		{name: "a module read from a file", sql: "CREATE MLE MODULE fm LANGUAGE JAVASCRIPT USING BFILE(js_dir, 'f.js');\nCREATE TABLE t (id NUMBER);",
			want: []string{"CREATE MLE MODULE fm LANGUAGE JAVASCRIPT USING BFILE(js_dir, 'f.js')", "CREATE TABLE t (id NUMBER)"}},
		{name: "a module read from a query", sql: "CREATE MLE MODULE bm LANGUAGE JAVASCRIPT USING BLOB (SELECT code AS c FROM js_code WHERE id = 1);\nCREATE TABLE t (id NUMBER);",
			want: []string{"CREATE MLE MODULE bm LANGUAGE JAVASCRIPT USING BLOB (SELECT code AS c FROM js_code WHERE id = 1)", "CREATE TABLE t (id NUMBER)"}},
		{name: "an environment", sql: "CREATE MLE ENV e IMPORTS ('m' MODULE m);\nCREATE TABLE t (id NUMBER);",
			want: []string{"CREATE MLE ENV e IMPORTS ('m' MODULE m)", "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitSourceStatements_EndsAnMLEModuleAtTheTerminatorLine cuts the
// source text where the executable split cuts it, so the module's code stays
// in its statement and the terminator line belongs to none.
func TestSplitSourceStatements_EndsAnMLEModuleAtTheTerminatorLine(t *testing.T) {
	c := qt.New(t)
	const module = "CREATE MLE MODULE m LANGUAGE JAVASCRIPT AS\nexport function f() { return 1; }\n"

	got := sqlutil.SplitSourceStatements(module+"/\nDROP TABLE t;\n", platform.Oracle)

	c.Assert(got, qt.DeepEquals, []sqlutil.SourceStatement{
		{Text: module},
		{Text: "DROP TABLE t;", Terminated: true},
	})
}

// TestVerifyUnitsTerminated_RefusesAnMLEModuleWithoutItsTerminatorLine
// refuses a script whose MLE module never reaches a `/` line: its code would
// take every statement after it.
func TestVerifyUnitsTerminated_RefusesAnMLEModuleWithoutItsTerminatorLine(t *testing.T) {
	c := qt.New(t)

	err := sqlutil.VerifyUnitsTerminated("CREATE MLE MODULE m LANGUAGE JAVASCRIPT AS\nexport function f() { return 1; }\n"+
		"CREATE TABLE t (id NUMBER);\n", platform.Oracle)

	c.Assert(err, qt.ErrorIs, sqlutil.ErrUnterminatedUnit)
	c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta("the script ends inside a PL/SQL unit: CREATE MLE MODULE m LANGUAGE JAVASCRIPT AS; complete")+".*")
}

// TestSplitStatementsWithComments_MLEModulesAreOracleOnly cuts the same text on
// PostgreSQL, whose scripts have no terminator line, at each semicolon.
func TestSplitStatementsWithComments_MLEModulesAreOracleOnly(t *testing.T) {
	c := qt.New(t)

	got := sqlutil.SplitStatementsWithCommentsForDialect("CREATE MLE MODULE m AS\nlet a = 1; let b = 2;\n", platform.Postgres)

	c.Assert(got, qt.DeepEquals, []string{"CREATE MLE MODULE m AS\nlet a = 1", "let b = 2"})
}
