package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestLintFS_ATableTheServerMayNotCreateIsNotNew: a table the file creates holds
// nothing the database held before, so what the file removes from it is not
// reported. Where the server may skip the CREATE TABLE, the table may be an
// older one, and the removal is reported.
func TestLintFS_ATableTheServerMayNotCreateIsNotNew(t *testing.T) {
	const (
		create  = "CREATE TABLE dbo.t (id INT)"
		unread  = "coverage/unparsed-statement 1_routine.sql:1"
		dropped = "destructive/drop-table 1_routine.sql:2"
		rollout = "rollout/drop-table 1_routine.sql:2"
	)
	for _, test := range []struct {
		name string
		sql  string
		want []string
	}{
		{name: "IF", sql: "IF OBJECT_ID('dbo.t') IS NULL " + create + ";\nDROP TABLE dbo.t;", want: []string{unread, dropped, rollout}},
		{name: "a block of an IF", sql: "IF 1 = 1 BEGIN " + create + "; END;\nDROP TABLE dbo.t;", want: []string{unread, dropped, rollout}},
		{name: "ELSE", sql: "IF 1 = 1 SELECT 1; ELSE " + create + ";\nDROP TABLE dbo.t;", want: []string{unread, dropped, rollout}},
		{name: "WHILE", sql: "WHILE 1 = 0 " + create + ";\nDROP TABLE dbo.t;", want: []string{unread, dropped, rollout}},
		{name: "an EXEC an IF runs", sql: "IF 1 = 1 EXEC('" + create + "');\nDROP TABLE dbo.t;", want: []string{unread, dropped, rollout}},
		{name: "TRY", sql: "BEGIN TRY " + create + "; END TRY BEGIN CATCH SELECT 1; END CATCH;\nDROP TABLE dbo.t;", want: []string{dropped, rollout}},

		{name: "a statement of its own", sql: create + ";\nDROP TABLE dbo.t;", want: make([]string, 0)},
		{name: "a block", sql: "BEGIN " + create + "; END;\nDROP TABLE dbo.t;", want: make([]string, 0)},
		{name: "an EXEC", sql: "EXEC('" + create + "');\nDROP TABLE dbo.t;", want: make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlServerRules(c, test.sql+"\n"), qt.DeepEquals, test.want)
		})
	}
}
