package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
)

// RENAME CONSTRAINT leaves the index of a key under the old name. Where the plan
// asks for the index too, the catalog says whether it has that name: a key renamed
// before keeps the index of the name it was created with.
func TestRenameConstraint(t *testing.T) {
	tests := []struct {
		name, table string
		operation   ast.RenameConstraintOperation
		want        string
	}{
		{
			name: "the constraint alone", table: "a", operation: ast.RenameConstraintOperation{From: "Q1", To: "k1"},
			want: "ALTER TABLE a RENAME CONSTRAINT Q1 TO k1;\n",
		},
		{
			name: "the constraint and its index", table: "a", operation: ast.RenameConstraintOperation{From: "Q1", To: "k1", Index: true},
			want: `ALTER TABLE a RENAME CONSTRAINT Q1 TO k1;
BEGIN
  FOR held IN (SELECT c.index_name
  FROM all_constraints c
  WHERE c.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
    AND c.table_name = 'A'
    AND c.constraint_name = 'K1'
    AND c.index_name = 'Q1') LOOP
    EXECUTE IMMEDIATE 'ALTER INDEX Q1 RENAME TO k1';
  END LOOP;
END;
`,
		},
		{
			name: "in another schema, under names in quotes", table: `app."Orders"`, operation: ast.RenameConstraintOperation{From: `"Key1"`, To: `"it's"`, Index: true},
			want: `ALTER TABLE app."Orders" RENAME CONSTRAINT "Key1" TO "it's";
BEGIN
  FOR held IN (SELECT c.index_name
  FROM all_constraints c
  WHERE c.owner = 'APP'
    AND c.table_name = 'Orders'
    AND c.constraint_name = 'it''s'
    AND c.index_name = 'Key1') LOOP
    EXECUTE IMMEDIATE 'ALTER INDEX app."Key1" RENAME TO "it''s"';
  END LOOP;
END;
`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL("oracle", &ast.AlterTableNode{Name: test.table, Operations: []ast.AlterOperation{&test.operation}})

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
