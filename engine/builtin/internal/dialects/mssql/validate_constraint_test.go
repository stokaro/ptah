package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mssql"
	"ptah.run/internal/sqlserverexec"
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

// TestMSSQL_DisableGeneratedCheck_HappyPath renders the disable of a CHECK the
// plan added back unnamed, which the server names where the plan runs, as the
// lookup that finds it by its condition. Disabled by the name read from the
// database the plan was made from, it fails wherever the server named it
// otherwise, and added back under that name it holds a name no server gave it
// (stokaro/ptah#7461).
func TestMSSQL_DisableGeneratedCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	alter := &ast.AlterTableNode{Name: "dbo.t", Operations: []ast.AlterOperation{&ast.DisableConstraintOperation{
		ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, Added: true, CheckExpression: "([n]>(0))",
	}}}

	sql, err := mssql.New().Render(alter)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Added: true}.Statement()+"\n")
}

// TestMSSQL_ChangeGeneratedConstraintState_HappyPath renders the enable and
// the disable of a CHECK or a foreign key the server named as the lookup
// that finds it by its definition: a CHECK by its condition, a foreign key by
// its columns and the table it references. By the name read from the
// database the plan was made from, the statement fails with error 4917
// wherever the server named the constraint otherwise (stokaro/ptah#7482).
func TestMSSQL_ChangeGeneratedConstraintState_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		operation ast.AlterOperation
		want      sqlserverexec.GeneratedState
	}{
		{
			name: "a CHECK enabled",
			operation: &ast.ValidateConstraintOperation{
				ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))",
			},
			want: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Enable: true},
		},
		{
			name: "a foreign key enabled",
			operation: &ast.ValidateConstraintOperation{
				ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, ForeignKey: true, Columns: []string{"u_id"}, ForeignTable: "u",
			},
			want: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Columns: []string{"u_id"}, Referenced: []string{"u"}, Enable: true},
		},
		{
			name: "a CHECK the database holds, disabled",
			operation: &ast.DisableConstraintOperation{
				ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))",
			},
			want: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"},
		},
		{
			name: "a foreign key added back unnamed, disabled",
			operation: &ast.DisableConstraintOperation{
				ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, Added: true, Columns: []string{"u_id"}, ForeignTable: "app.u",
			},
			want: sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Columns: []string{"u_id"}, Referenced: []string{"app", "u"}, Added: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{Name: "dbo.t", Operations: []ast.AlterOperation{test.operation}}

			sql, err := mssql.New().Render(alter)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want.Statement()+"\n")
		})
	}
}

// TestMSSQL_AddDisabledConstraint_HappyPath renders the ADD of a constraint
// the plan disables next as WITH NOCHECK ADD, which checks no row the table
// holds, and every other ADD as a plain one, which checks each row. Measured
// on SQL Server 2025, a plain ADD fails with error 547 on a row the constraint
// refuses (stokaro/ptah#7370).
func TestMSSQL_AddDisabledConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		disabled bool
		want     string
	}{
		{name: "disabled next", disabled: true, want: "ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (n > 1);\n"},
		{name: "enforced", want: "ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_n] CHECK (n > 1);\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			check := &ast.ConstraintNode{Type: ast.CheckConstraint, Name: "ck_n", Expression: "n > 1"}
			alter := &ast.AlterTableNode{Name: "dbo.t", Operations: []ast.AlterOperation{
				&ast.AddConstraintOperation{Constraint: check, Disabled: test.disabled},
			}}

			sql, err := mssql.New().Render(alter)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
