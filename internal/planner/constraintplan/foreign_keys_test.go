package constraintplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/planner/constraintplan"
)

// added is a foreign key a statement adds.
type added struct {
	table, name, column, references string
	onDelete, match                 string
	notEnforced                     bool
}

// foreignKeys reads the foreign keys nodes add, one for each statement.
func foreignKeys(c *qt.C, nodes []ast.Node) []added {
	c.Helper()
	var keys []added
	for _, node := range nodes {
		alter := node.(*ast.AlterTableNode)
		c.Assert(alter.Operations, qt.HasLen, 1)
		constraint := alter.Operations[0].(*ast.AddConstraintOperation).Constraint
		c.Assert(constraint.Type, qt.Equals, ast.ForeignKeyConstraint)
		c.Assert(constraint.Columns, qt.HasLen, 1)
		c.Assert(constraint.Reference.Name, qt.Equals, constraint.Name)
		keys = append(keys, added{
			table: alter.Name, name: constraint.Name, column: constraint.Columns[0],
			references: constraint.Reference.Table + "(" + constraint.Reference.Column + ")",
			onDelete:   constraint.Reference.OnDelete, match: constraint.Reference.Match, notEnforced: constraint.Reference.NotEnforced,
		})
	}
	return keys
}

// The table a key references is created first, and a table's keys to other
// tables come before the ones to itself. A key gets the name the declaration
// gives it, or the one the comparison looks for.
func TestForeignKeys_OfNewTables(t *testing.T) {
	c := qt.New(t)
	users := schemamodel.Table{StructName: "User", Name: "users"}
	orders := schemamodel.Table{StructName: "Order", Name: "orders"}
	diff := &difftypes.SchemaDiff{
		DeclaredTables: []schemamodel.Table{orders, users, {StructName: "Region", Name: "regions"}},
		TablesAdded: difftypes.TableChanges{
			{Table: orders, DependsOn: []string{"users"}, Fields: []schemamodel.Field{
				{StructName: "Order", Name: "id"},
				{StructName: "Order", Name: "user_id", Foreign: "users(id)", OnDelete: "CASCADE", ForeignKeyMatch: "FULL"},
				{StructName: "Order", Name: "payer_id", Foreign: "users(id)", ForeignKeyName: "fk_payer", ForeignKeyNotEnforced: true},
				{StructName: "Other", Name: "x_id", Foreign: "users(id)"},
			}},
			{Table: users, Fields: []schemamodel.Field{
				{StructName: "User", Name: "manager_id", Foreign: "users(id)"},
				{StructName: "User", Name: "region", Foreign: "regions(code)"},
			}, SelfReferencingForeignKeys: []schemamodel.SelfReferencingFK{
				{FieldName: "manager_id", Foreign: "users(id)", OnDelete: "SET NULL"},
			}},
		},
	}

	nodes := constraintplan.ForeignKeysOf(diff, platform.Postgres).OfNewTables(diff.TablesAdded)

	c.Assert(foreignKeys(c, nodes), qt.CmpEquals(cmp.AllowUnexported(added{})), []added{
		{table: "users", name: "fk_users_region", column: "region", references: "regions(code)"},
		{table: "users", name: "fk_users_manager_id", column: "manager_id", references: "users(id)", onDelete: "SET NULL"},
		{table: "orders", name: "fk_orders_user_id", column: "user_id", references: "users(id)", onDelete: "CASCADE", match: "FULL"},
		{table: "orders", name: "fk_payer", column: "payer_id", references: "users(id)", notEnforced: true},
	})
}

// A reference is written for the target, which on MySQL means with the database
// of the table it finds, and the statement names the changed table as the diff
// does.
func TestForeignKeys_OfNewColumns(t *testing.T) {
	c := qt.New(t)
	orders := schemamodel.Table{StructName: "Order", Name: "orders", Schema: "app"}
	diff := &difftypes.SchemaDiff{DeclaredTables: []schemamodel.Table{
		orders, {StructName: "User", Name: "users", Schema: "app"},
	}}
	change := difftypes.TableDiff{TableName: "app.orders", ColumnsAdded: difftypes.ColumnChanges{
		{StructName: "Order", Name: "note"},
		{StructName: "Order", Name: "user_id", Foreign: "users(id)"},
		{StructName: "Order", Name: "parent_id", Foreign: "orders(id)", OnDelete: "CASCADE"},
	}}

	nodes := constraintplan.ForeignKeysOf(diff, platform.MySQL).OfNewColumns(orders, change)

	c.Assert(foreignKeys(c, nodes), qt.CmpEquals(cmp.AllowUnexported(added{})), []added{
		{table: "app.orders", name: "fk_orders_user_id", column: "user_id", references: "app.users(id)"},
		{table: "app.orders", name: "fk_orders_parent_id", column: "parent_id", references: "app.orders(id)", onDelete: "CASCADE"},
	})
}

// A record keeps what it says on the way to the renderer, and loses a name the
// server chose.
func TestForeignKeyAddition(t *testing.T) {
	c := qt.New(t)
	addition := difftypes.ConstraintAdditionInfo{
		Name: "fk_order", TableName: "app.lines", Type: "FOREIGN KEY", Columns: []string{"tenant", "order_id"},
		ForeignTable: "app.orders", ForeignColumns: []string{"tenant", "id"}, OnDelete: "CASCADE", OnUpdate: "RESTRICT",
		Deferrable: true, Initially: "DEFERRED", Match: "FULL", NotEnforced: true, Period: true, NotValid: true, Comment: "the order",
	}
	generated := addition
	generated.GeneratedName = true

	want := ast.NewForeignKeyConstraint("fk_order", []string{"tenant", "order_id"}, &ast.ForeignKeyRef{
		Name: "fk_order", Table: "app.orders", Columns: []string{"tenant", "id"}, OnDelete: "CASCADE", OnUpdate: "RESTRICT",
		Deferrable: true, Initially: "DEFERRED", Match: "FULL", NotEnforced: true, Period: true,
	})
	want.NotValid, want.Comment = true, "the order"

	node := constraintplan.ForeignKeyAddition(addition, addition.Name)

	c.Assert(node.Name, qt.Equals, "app.lines")
	c.Assert(node.Operations[0].(*ast.AddConstraintOperation).Constraint, qt.DeepEquals, want)
	c.Assert(constraintplan.ForeignKeyAddition(generated, constraintplan.WrittenName(generated)).Operations[0].(*ast.AddConstraintOperation).Constraint.Name, qt.Equals, "")
}
