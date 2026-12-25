package lintscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/lintscan"
)

// The linter cuts a T-SQL routine where the migrator does and reads its whole
// body, whatever a schema file would refuse in it.
func TestSplit_TransactSQLRoutineBody(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a table a procedure with an IF block creates",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1 END\nCREATE TABLE inner_t (id int)\nGO\n",
			want: []string{"IF", "1", "=", "1", "BEGIN", "SELECT", "1", "END", "CREATE", "TABLE", "INNER_T", "(", "ID", "INT", ")"},
		},
		{
			name: "a statement after the block of a body that opens with IF",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1 END;\nPRINT 'x'\nGO\n",
			want: []string{"IF", "1", "=", "1", "BEGIN", "SELECT", "1", "END", ";", "PRINT", "'x'"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(test.sql, lintscan.ForDialect(platform.SQLServer))

			c.Assert(statements, qt.HasLen, 1)
			c.Assert(statements[0].Routine, qt.IsNotNil)
			c.Assert(statements[0].Routine.BodyWords, qt.DeepEquals, test.want)
		})
	}
}
