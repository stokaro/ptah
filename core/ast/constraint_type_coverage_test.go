package ast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestConstraintType_EveryKindHasItsKeyword pins the enumeration against the
// method that is supposed to spell it.
//
// Every common kind needs a SQL spelling so a default branch cannot silently
// discard a constraint (stokaro/ptah#1215).
func TestConstraintType_EveryKindHasItsKeyword(t *testing.T) {
	tests := []struct {
		name string
		kind ast.ConstraintType
		want string
	}{
		{name: "primary key", kind: ast.PrimaryKeyConstraint, want: "PRIMARY KEY"},
		{name: "unique", kind: ast.UniqueConstraint, want: "UNIQUE"},
		{name: "foreign key", kind: ast.ForeignKeyConstraint, want: "FOREIGN KEY"},
		{name: "check", kind: ast.CheckConstraint, want: "CHECK"},
		{name: "assume", kind: ast.AssumeConstraint, want: "ASSUME"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.kind.String(), qt.Equals, test.want)
		})
	}
}

// TestConstraintType_AnAdditionalKindWouldBeUnspelled makes the table above a
// ratchet rather than a snapshot.
//
// The rows are hand-written, so a kind added to the enumeration and to String
// without a row here would go unmeasured. This asserts that the value one past
// the last kind is still unspelled: adding a kind makes it spelled, and this
// goes red until the table and every switch over the enumeration are revisited.
func TestConstraintType_AnAdditionalKindWouldBeUnspelled(t *testing.T) {
	c := qt.New(t)

	beyond := ast.ConstraintType(int(ast.AssumeConstraint) + 1)

	c.Assert(beyond.String(), qt.Equals, "UNKNOWN",
		qt.Commentf("a constraint kind was added; give it a row above and check every switch "+
			"over ConstraintType, including toschema.ToConstraint"))
}
