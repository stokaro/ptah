package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestVisitNode_TriggerOrderClause renders the trigger order clause a node
// states: FOLLOWS, or PRECEDES where the node follows none, between FOR EACH
// ROW and the body, where MySQL's grammar puts it.
func TestVisitNode_TriggerOrderClause(t *testing.T) {
	tests := []struct {
		name     string
		follows  string
		precedes string
		want     string
	}{
		{name: "follows", follows: "tr_a", want: "CREATE TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW FOLLOWS `tr_a` SET NEW.n = 1;\n"},
		{name: "precedes", precedes: "tr_a", want: "CREATE TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW PRECEDES `tr_a` SET NEW.n = 1;\n"},
		{name: "both", follows: "tr_a", precedes: "tr_b", want: "CREATE TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW FOLLOWS `tr_a` SET NEW.n = 1;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer("mysql")
			node := ast.NewCreateTrigger("trg", "t").SetTiming("BEFORE").SetEvent("INSERT").SetBody("SET NEW.n = 1").
				SetFollows(test.follows).SetPrecedes(test.precedes)

			c.Assert(r.VisitNode(node), qt.IsNil)
			c.Assert(r.Output(), qt.Equals, test.want)
		})
	}
}
