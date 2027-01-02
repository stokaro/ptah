package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
)

// A key of the table makes its columns NOT NULL as a key on one column does.
// Oracle keeps a NOT NULL written beside either as a CHECK of its own, which
// the declaration did not ask for. A column outside the key writes its own.
func TestCreateTable_LeavesNotNullToATableKey(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("a", "NUMBER(19)").SetNotNull()).
		AddColumn(ast.NewColumn("B", "NUMBER(19)").SetNotNull()).
		AddColumn(ast.NewColumn("c", "NUMBER(19)").SetNotNull())
	key := ast.NewPrimaryKeyConstraint("a", "b")
	key.Name = "t_key"
	table.Constraints = append(table.Constraints, key)

	sql, err := builtin.RenderSQL("oracle", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE TABLE t (\n"+
		"  a NUMBER(19),\n"+
		"  B NUMBER(19),\n"+
		"  c NUMBER(19) NOT NULL,\n"+
		"  CONSTRAINT t_key PRIMARY KEY (a, b)\n"+
		");\n")
}

// A key that defers its check takes a NULL until the transaction ends, so a
// NOT NULL declared beside it is a rule of its own and stays.
func TestCreateTable_KeepsNotNullBesideADeferrableKey(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("t").AddColumn(ast.NewColumn("a", "NUMBER(19)").SetNotNull())
	key := ast.NewPrimaryKeyConstraint("a")
	key.Name, key.Deferrable = "t_key", true
	table.Constraints = append(table.Constraints, key)

	sql, err := builtin.RenderSQL("oracle", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "  a NUMBER(19) NOT NULL,\n")
}
