package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/planner"
)

// TestCaptureApplyPlan_NamesAStatementAboveTheNoteThatExplainsIt_HappyPath
// pins where `schema apply` writes a note that explains the statement after
// it, the note of a ClickHouse ADD CONSTRAINT: under the comment naming that
// statement's change, next to the statement. The statements the plan runs
// are the same either way. An ordinary note in the same place stays above the
// comment.
func TestCaptureApplyPlan_NamesAStatementAboveTheNoteThatExplainsIt_HappyPath(t *testing.T) {
	const note = "CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it"
	const scan = "SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0)"
	const add = "ALTER TABLE `t` ADD CONSTRAINT `t_held` CHECK (v > 0)"
	tests := []struct {
		name           string
		note           ast.Node
		wantNamed      string
		wantExplaining []int
	}{
		{
			name:           "a note that explains the statement",
			note:           &ast.CommentNode{Text: note, ExplainsNext: true},
			wantNamed:      scan + ";\n-- Modify \"t\" table\n-- " + note + "\n" + add + ";\n" + scan + ";\n",
			wantExplaining: []int{0, 1, 0},
		},
		{
			name:           "an ordinary note",
			note:           ast.NewComment(note),
			wantNamed:      scan + ";\n-- " + note + "\n-- Modify \"t\" table\n" + add + ";\n" + scan + ";\n",
			wantExplaining: []int{0, 0, 0},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			info := catalog.ServerInfo{Dialect: platform.ClickHouse, Capabilities: capability.ForDialect(platform.ClickHouse)}
			request := renderer.Request{Target: info.Dialect, Capabilities: info.Capabilities, Form: renderer.FormText, Nodes: []ast.Node{
				ast.NewRawSQL(scan + ";"),
				test.note,
				&ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: &ast.ConstraintNode{
					Type: ast.CheckConstraint, Name: "t_held", Expression: "v > 0",
				}}}},
				ast.NewRawSQL(scan + ";"),
			}}
			result, err := renderer.Render(c.Context(), must.Must(builtin.New()), request)
			c.Assert(err, qt.IsNil)

			plan, err := atlasschema.CaptureApplyPlan(info, planner.RenderedPlan{Request: request, Result: result, Dialect: info.Dialect})

			c.Assert(err, qt.IsNil)
			named, err := plan.NamedSQL()
			c.Assert(err, qt.IsNil)
			c.Assert(named, qt.Equals, test.wantNamed)
			c.Assert(plan.Comments(), qt.DeepEquals, []string{"", `modify "t" table`, ""})
			c.Assert(plan.ExplainingLines(), qt.DeepEquals, test.wantExplaining)
			statements, err := plan.Statements()
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{scan, "-- " + note + "\n" + add, scan})
		})
	}
}
