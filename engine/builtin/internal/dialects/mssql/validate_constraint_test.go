package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mssql"
)

// TestMSSQL_ValidateConstraint_HappyPath renders the validation the comparison
// plans for a CHECK or foreign key the server holds disabled or untrusted as
// WITH CHECK CHECK CONSTRAINT, which enables the constraint and checks every
// row against it. Measured on SQL Server 2025: CHECK CONSTRAINT alone enables
// it and leaves is_not_trusted 1, and the comparison would plan it again on
// every run (stokaro/ptah#7352).
func TestMSSQL_ValidateConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		table     string
		operation *ast.ValidateConstraintOperation
		want      string
	}{
		{
			name:      "a CHECK",
			table:     "dbo.t",
			operation: &ast.ValidateConstraintOperation{ConstraintName: "ck_n"},
			want:      "ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT [ck_n];\n",
		},
		{
			name:      "a foreign key",
			table:     "dbo.t",
			operation: &ast.ValidateConstraintOperation{ConstraintName: "fk_p", ForeignKey: true, Columns: []string{"p_id"}},
			want:      "ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT [fk_p];\n",
		},
		{
			name:      "a name holding a bracket",
			table:     "app.o]k",
			operation: &ast.ValidateConstraintOperation{ConstraintName: "ck]x"},
			want:      "ALTER TABLE [app].[o]]k] WITH CHECK CHECK CONSTRAINT [ck]]x];\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{Name: test.table, Operations: []ast.AlterOperation{test.operation}}

			sql, err := mssql.New().Render(alter)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

// TestMSSQL_DisableConstraint_HappyPath renders the disable the comparison
// plans for a CHECK or foreign key the declaration disables as NOCHECK
// CONSTRAINT, which keeps the constraint and checks no row against it
// (stokaro/ptah#7359).
func TestMSSQL_DisableConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{name: "a qualified table", table: "dbo.t", want: "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];\n"},
		{name: "a name holding a bracket", table: "app.o]k", want: "ALTER TABLE [app].[o]]k] NOCHECK CONSTRAINT [ck_n];\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{Name: test.table, Operations: []ast.AlterOperation{&ast.DisableConstraintOperation{ConstraintName: "ck_n"}}}

			sql, err := mssql.New().Render(alter)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
