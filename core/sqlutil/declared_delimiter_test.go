package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// openBodyScript holds a procedure whose IF no END IF closes, so the block
// tracker still holds its BEGIN open at the delimiter, between two tables.
const openBodyScript = "DELIMITER //\n" +
	"CREATE TABLE open_before (id int)//\n" +
	"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END//\n" +
	"CREATE TABLE open_after (id int)//\n" +
	"DELIMITER ;\n"

// TestSplitStatementsWithoutCommentsForDialect_DeclaredDelimiterEndsAStatement_HappyPath
// ends a statement at the delimiter its script declared, whatever a body the
// block tracker reads in it holds open, so the table after the procedure is
// sent on its own. Inside a delimited statement the tracker still cuts at a
// top-level semicolon, since the connection sends one statement per query.
func TestSplitStatementsWithoutCommentsForDialect_DeclaredDelimiterEndsAStatement_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		script string
		want   []string
	}{
		{
			name:   "a body the tracker holds open",
			script: openBodyScript,
			want: []string{
				"CREATE TABLE open_before (id int)",
				"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END",
				"CREATE TABLE open_after (id int)",
			},
		},
		{
			name:   "two statements before one delimiter",
			script: "DELIMITER //\nSELECT 1; SELECT 2//\nDELIMITER ;\n",
			want:   []string{"SELECT 1", "SELECT 2"},
		},
		{
			name:   "a routine's own semicolon before the delimiter",
			script: "DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END;//\nDELIMITER ;\nSELECT 2;\n",
			want:   []string{"CREATE PROCEDURE p() BEGIN SELECT 1; END", "SELECT 2"},
		},
	}
	for _, test := range tests {
		for _, dialect := range []string{"mysql", "mariadb"} {
			t.Run(test.name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)

				got := sqlutil.SplitStatementsWithoutCommentsForDialect(test.script, dialect)

				c.Assert(got, qt.DeepEquals, test.want)
			})
		}
	}
}

// TestSplitSourceStatements_DeclaredDelimiterEndsAStatement_HappyPath reads
// the same statements the executor sends, each as the script wrote it, so a
// failed statement is reported by the text that ran.
func TestSplitSourceStatements_DeclaredDelimiterEndsAStatement_HappyPath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitSourceStatements(openBodyScript, dialect)

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.Text)
			}
			c.Assert(got, qt.HasLen, 3)
			c.Assert(got[1], qt.Contains, "CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END")
			c.Assert(got[1], qt.Not(qt.Contains), "open_after")
		})
	}
}
