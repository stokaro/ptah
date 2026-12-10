package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// SQL Server keeps a CHECK or foreign key that NOCHECK CONSTRAINT disabled,
// and a schema file states one that way, as schema inspect writes it after the
// statement that creates it (stokaro/ptah#7359). The parser keeps the name as
// written; the schema it is applied to reads the brackets.
func TestParse_NoCheckConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		wantName string
	}{
		{name: "bracketed names", sql: "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];", wantName: "[ck_n]"},
		{name: "lower case", sql: "alter table t nocheck constraint ck_n;", wantName: "ck_n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs("sqlserver", test.sql)

			c.Assert(err, qt.IsNil)
			alter, ok := statements.Statements[0].(*ast.AlterTableNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(alter.Operations, qt.DeepEquals, []ast.AlterOperation{&ast.DisableConstraintOperation{ConstraintName: test.wantName}})
		})
	}
}

// A target without a disabled constraint refuses NOCHECK as an ALTER
// operation, and the statement names a constraint.
func TestParse_NoCheckConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "NOCHECK without CONSTRAINT", dialect: "sqlserver", sql: "ALTER TABLE t NOCHECK ck_n;",
			wantErr: `line 1, column 23: expected CONSTRAINT after NOCHECK: expected 'CONSTRAINT', got 'ck_n'`,
		},
		{
			name: "PostgreSQL", dialect: "postgres", sql: "ALTER TABLE t NOCHECK CONSTRAINT ck_n;",
			wantErr: `line 1, column 15: unsupported ALTER operation: NOCHECK`,
		},
		{
			name: "Oracle", dialect: "oracle", sql: "ALTER TABLE t NOCHECK CONSTRAINT ck_n;",
			wantErr: `line 1, column 15: unsupported ALTER operation: NOCHECK`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs(test.dialect, test.sql)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
