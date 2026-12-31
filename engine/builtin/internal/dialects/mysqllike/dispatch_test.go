package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
)

// The public renderer tests cover unknown nodes, nil and standalone
// fragments. These tests exercise routine lowering and the raw buffer
// visible to this dialect when a later statement fails.

// loweredRoutineRow is one routine node and the SQL its body reaches the output
// as.
type loweredRoutineRow struct {
	kind string
	node ast.Node
	want string
}

// TestVisitNode_ARoutineBodyReachesTheOutputVerbatim pins the lowering.
//
// A routine node carries a complete statement this renderer does not parse, so
// the dispatcher hands the body to the raw-SQL handler. Three node kinds take
// that path, and one whose case is dropped reaches the default arm instead:
// the render aborts where it would have emitted the routine.
func TestVisitNode_ARoutineBodyReachesTheOutputVerbatim(t *testing.T) {
	tests := []loweredRoutineRow{
		{
			kind: "RoutineNode",
			node: &ast.RoutineNode{SQL: "CREATE FUNCTION f() RETURNS int DETERMINISTIC RETURN 1;"},
			want: "CREATE FUNCTION f() RETURNS int DETERMINISTIC RETURN 1;\n",
		},
		{
			kind: "OpaqueRoutineNode",
			node: &ast.OpaqueRoutineNode{SQL: "CREATE PROCEDURE p() BEGIN END"},
			want: "CREATE PROCEDURE p() BEGIN END;\n",
		},
		{
			kind: "DoBlockNode",
			node: &ast.DoBlockNode{SQL: "DO $$ BEGIN END $$"},
			want: "DO $$ BEGIN END $$;\n",
		},
	}

	for _, test := range tests {
		t.Run(test.kind, func(t *testing.T) {
			c := qt.New(t)

			r := newRenderer(platform.MySQL)
			err := r.VisitNode(test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(r.Output(), qt.Equals, test.want)
		})
	}
}

// TestVisitNode_AStatementListEmitsItsStatementsInOrder pins the walk.
//
// The list hands the dispatcher itself rather than its statements, so the order
// they reach the buffer in is this renderer's decision. Two statements are the
// smallest input that can tell an ordered walk from a reversed one or from a
// walk that emits only the last statement.
func TestVisitNode_AStatementListEmitsItsStatementsInOrder(t *testing.T) {
	c := qt.New(t)

	r := newRenderer(platform.MySQL)
	list := &ast.StatementList{Statements: []ast.Node{
		ast.NewComment("first"),
		ast.NewComment("second"),
	}}

	err := r.VisitNode(list)

	c.Assert(err, qt.IsNil)
	c.Assert(r.Output(), qt.Equals, "-- first\n-- second\n")
}

// TestVisitNode_AStatementListStopsAtTheFirstFailure pins that the walk reports
// a statement's refusal rather than rendering past it.
func TestVisitNode_AStatementListStopsAtTheFirstFailure(t *testing.T) {
	c := qt.New(t)

	r := newRenderer(platform.MySQL)
	list := &ast.StatementList{Statements: []ast.Node{
		ast.NewComment("first"),
		ast.NewDropMaterializedView("mv1"),
		ast.NewComment("third"),
	}}

	err := r.VisitNode(list)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(r.Output(), qt.Equals, "-- first\n")
}
