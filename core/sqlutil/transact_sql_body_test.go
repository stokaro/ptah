package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// A T-SQL routine body that opens with a statement other than a block runs to
// the end of its batch, whatever blocks it holds, so no statement of it is
// sent on its own. A body that opens with a block ends at the semicolon after
// its END, whatever its header writes, and no body holds a statement that must
// open its batch. ALTER states a body as CREATE does.
func TestSplitStatementsWithCommentsForDialect_SQLServerRoutineBody(t *testing.T) {
	const (
		trigger = "CREATE TRIGGER trg ON t AFTER UPDATE AS\nIF @@ROWCOUNT = 0\nBEGIN\n  RETURN;\nEND\n" +
			"UPDATE t SET n = 1;\nUPDATE t SET n = 2;"
		procedure = "CREATE PROCEDURE p @x int AS\nSET NOCOUNT ON;\nIF @x IS NULL\nBEGIN\n  SET @x = 0;\nEND;\n" +
			"DELETE FROM t WHERE id = @x;\nINSERT INTO t (id) VALUES (@x);"
		transaction = "CREATE PROCEDURE p AS\nBEGIN TRAN;\nIF 1 = 1\nBEGIN\n  SELECT 1;\nEND;\nCOMMIT;"
	)
	tests := []struct {
		name   string
		script string
		want   []string
	}{
		{name: "a trigger that opens with IF", script: trigger + "\nGO\nSELECT 3;\n", want: []string{trigger, "SELECT 3"}},
		{name: "a procedure that opens with SET", script: procedure + "\nGO\n", want: []string{procedure}},
		{name: "a procedure that opens with BEGIN TRAN", script: transaction + "\nGO\n", want: []string{transaction}},
		{
			name:   "a routine after such a body",
			script: "CREATE PROCEDURE q AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\nCREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;\n",
			want: []string{
				"CREATE PROCEDURE q AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END",
				"CREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;",
			},
		},
		{
			name:   "an altered procedure",
			script: "ALTER PROCEDURE p AS\nSET NOCOUNT ON;\nDELETE FROM t;\nGO\nSELECT 3;\n",
			want:   []string{"ALTER PROCEDURE p AS\nSET NOCOUNT ON;\nDELETE FROM t;", "SELECT 3"},
		},
		{
			name:   "an altered trigger that opens with a block",
			script: "ALTER TRIGGER trg ON t AFTER INSERT AS\nBEGIN\n  SELECT 1;\n  SELECT 2;\nEND;\nSELECT 3;\n",
			want:   []string{"ALTER TRIGGER trg ON t AFTER INSERT AS\nBEGIN\n  SELECT 1;\n  SELECT 2;\nEND", "SELECT 3"},
		},
		{
			name:   "an altered function",
			script: "ALTER FUNCTION f() RETURNS int AS\nBEGIN\n  DECLARE @x int = 1;\n  RETURN @x;\nEND;\n",
			want:   []string{"ALTER FUNCTION f() RETURNS int AS\nBEGIN\n  DECLARE @x int = 1;\n  RETURN @x;\nEND"},
		},
		{
			name:   "an altered table",
			script: "ALTER TABLE t ADD c int;\nSELECT 1 AS x;\n",
			want:   []string{"ALTER TABLE t ADD c int", "SELECT 1 AS x"},
		},
		{
			name:   "a block after EXECUTE AS in the header",
			script: "CREATE PROCEDURE p WITH EXECUTE AS OWNER AS\nBEGIN\n  SELECT 1;\nEND;\nSELECT 2;\n",
			want:   []string{"CREATE PROCEDURE p WITH EXECUTE AS OWNER AS\nBEGIN\n  SELECT 1;\nEND", "SELECT 2"},
		},
		{
			name:   "a block after a parameter written with AS",
			script: "CREATE PROCEDURE p @a AS int, @b AS dbo.t = 1 AS\nBEGIN\n  SELECT 1;\nEND;\nSELECT 2;\n",
			want:   []string{"CREATE PROCEDURE p @a AS int, @b AS dbo.t = 1 AS\nBEGIN\n  SELECT 1;\nEND", "SELECT 2"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitStatementsWithCommentsForDialect(test.script, "sqlserver")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
