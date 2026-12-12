package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mssql"
	"ptah.run/internal/sqlserverexec"
)

// TestMSSQL_DropGeneratedConstraint_HappyPath renders the drop of a primary
// key or a CHECK whose name the server chose as the lookup
// [sqlserverexec.GeneratedDrop] writes. The name read from one database, such
// as CK__t__n__4AB81AF0, is not the name another database holding the same
// table gave it, and the drop by that name fails there with error 3728
// (stokaro/ptah#7378). A constraint the author named, and a server-named one
// the operation says too little to find, are dropped by name.
func TestMSSQL_DropGeneratedConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		operation *ast.DropConstraintOperation
		want      string
	}{
		{
			name:      "a CHECK",
			operation: &ast.DropConstraintOperation{ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))"},
			want:      sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement() + "\n",
		},
		{
			name: "a CHECK beside a twin",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))",
				TwinState: true, Disabled: true, NotValid: true,
			},
			want: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true},
			}.Statement() + "\n",
		},
		{
			name:      "a primary key",
			operation: &ast.DropConstraintOperation{ConstraintName: "PK__t__3213E83F", GeneratedName: true, PrimaryKey: true},
			want:      sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, PrimaryKey: true}.Statement() + "\n",
		},
		{
			name:      "a named CHECK",
			operation: &ast.DropConstraintOperation{ConstraintName: "ck_n", CheckExpression: "([n]>(0))"},
			want:      "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n",
		},
		{
			name:      "a server-named constraint with nothing to find it by",
			operation: &ast.DropConstraintOperation{ConstraintName: "UQ__t__3213E83F", GeneratedName: true, Unique: true},
			want:      "ALTER TABLE [dbo].[t] DROP CONSTRAINT [UQ__t__3213E83F];\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{Name: "dbo.t", Operations: []ast.AlterOperation{test.operation}}

			sql, err := mssql.New().Render(alter)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
