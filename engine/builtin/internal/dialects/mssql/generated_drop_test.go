package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mssql"
	"ptah.run/internal/sqlserverexec"
)

// TestMSSQL_DropGeneratedConstraint_HappyPath renders the drop of a primary
// key, a CHECK or a foreign key whose name the server chose as the lookup
// [sqlserverexec.GeneratedDrop] writes. The name read from one database, such
// as CK__t__n__4AB81AF0, is not the name another database holding the same
// table gave it, and the drop by that name fails there with error 3728
// (stokaro/ptah#7378, stokaro/ptah#7482). A foreign key is found by its
// columns. The lookup carries that name too, which finds the
// constraint where a down migration added it back under it, and the twins the
// operation counts. A constraint the author named, and a server-named one the
// operation says too little to find, are dropped by name.
func TestMSSQL_DropGeneratedConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		operation *ast.DropConstraintOperation
		want      string
	}{
		{
			name:      "a CHECK",
			operation: &ast.DropConstraintOperation{ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))"},
			want:      sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))"}.Statement() + "\n",
		},
		{
			name: "a CHECK beside a twin",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))",
				TwinState: true, Disabled: true, NotValid: true,
			},
			want: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true},
			}.Statement() + "\n",
		},
		{
			name: "one of identical twins",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "CK__t__n__4AB81AF0", GeneratedName: true, CheckExpression: "([n]>(0))",
				TwinState: true, Twins: 2, TwinsKept: 1,
			},
			want: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))",
				State: &sqlserverexec.ConstraintState{}, Twins: 2, TwinsKept: 1,
			}.Statement() + "\n",
		},
		{
			name:      "a primary key",
			operation: &ast.DropConstraintOperation{ConstraintName: "PK__t__3213E83F", GeneratedName: true, PrimaryKey: true},
			want:      sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Name: "PK__t__3213E83F", PrimaryKey: true}.Statement() + "\n",
		},
		{
			name: "a foreign key",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, ForeignKey: true, Columns: []string{"u_id", "v"}, ForeignTable: "s1.u",
			},
			want: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "FK__t__u_id__4AB81AF0", Columns: []string{"u_id", "v"}, Referenced: []string{"s1", "u"},
			}.Statement() + "\n",
		},
		{
			name: "a disabled foreign key beside a twin",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, ForeignKey: true, Columns: []string{"u_id"}, ForeignTable: "u",
				TwinState: true, Disabled: true, Twins: 1,
			},
			want: sqlserverexec.GeneratedDrop{
				Table: []string{"dbo", "t"}, Name: "FK__t__u_id__4AB81AF0", Columns: []string{"u_id"}, Referenced: []string{"u"},
				State: &sqlserverexec.ConstraintState{Disabled: true}, Twins: 1,
			}.Statement() + "\n",
		},
		{
			name:      "a named CHECK",
			operation: &ast.DropConstraintOperation{ConstraintName: "ck_n", CheckExpression: "([n]>(0))"},
			want:      "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n",
		},
		{
			name:      "a server-named foreign key whose columns the operation leaves out",
			operation: &ast.DropConstraintOperation{ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, ForeignKey: true},
			want:      "ALTER TABLE [dbo].[t] DROP CONSTRAINT [FK__t__u_id__4AB81AF0];\n",
		},
		{
			name: "a server-named foreign key whose referenced table the operation leaves out",
			operation: &ast.DropConstraintOperation{
				ConstraintName: "FK__t__u_id__4AB81AF0", GeneratedName: true, ForeignKey: true, Columns: []string{"u_id"},
			},
			want: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [FK__t__u_id__4AB81AF0];\n",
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
