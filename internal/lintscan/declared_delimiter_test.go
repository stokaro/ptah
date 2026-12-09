package lintscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintscan"
)

// TestSplit_DeclaredDelimiterEndsAStatement_HappyPath cuts a script at the
// delimiters its directives declare, as the statement splitter of
// `migrations up` cuts it: a directive line and a delimiter belong to no
// statement, a routine whose IF no END IF closes ends at its delimiter rather
// than swallowing the table after it, and an END that touches `$$`, which
// MySQL's lexer reads as one name, still ends there.
func TestSplit_DeclaredDelimiterEndsAStatement_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		script string
		want   []string
	}{
		{
			name: "a body the tracker holds open",
			script: "DELIMITER //\nCREATE TABLE open_before (id int)//\n" +
				"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END//\n" +
				"CREATE TABLE open_after (id int)//\nDELIMITER ;\n",
			want: []string{
				"CREATE TABLE open_before (id int)",
				"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END",
				"CREATE TABLE open_after (id int)",
			},
		},
		{
			name:   "an END that touches the delimiter",
			script: "DELIMITER $$\nCREATE FUNCTION f() RETURNS INT DETERMINISTIC BEGIN RETURN 1; END$$\nDELIMITER ;\nSELECT 2;\n",
			want:   []string{"CREATE FUNCTION f() RETURNS INT DETERMINISTIC BEGIN RETURN 1; END", "SELECT 2"},
		},
	}
	for _, test := range tests {
		for _, dialect := range []string{"mysql", "mariadb"} {
			t.Run(test.name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)

				statements := lintscan.Split(test.script, lintscan.ForDialect(dialect))

				got := make([]string, 0, len(statements))
				for _, statement := range statements {
					got = append(got, statement.SQL)
				}
				c.Assert(got, qt.DeepEquals, test.want)
			})
		}
	}
}
