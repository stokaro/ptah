package atlaschange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/atlaschange"
)

// TestExplanation_HappyPath pins which of the comments a statement opens with
// explain it: the run of comments marked ExplainsNext that ends at the
// statement. Each row is a plan whose last node renders the statement, and the
// nodes before it render only comments.
func TestExplanation_HappyPath(t *testing.T) {
	const scanNote = "CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it"
	const skipNote = "SKIP: DROP COLUMN of t.w omitted by diff policy (skip: drop_column)"
	const scan, skip = "-- " + scanNote + "\n", "-- " + skipNote + "\n"
	explaining := func(text string) ast.Node { return &ast.CommentNode{Text: text, ExplainsNext: true} }
	add := &ast.AlterTableNode{Name: "t"}
	tests := []struct {
		name      string
		nodes     []ast.Node
		fragments []string
		from      int
		wantStart int
		wantLines int
	}{
		{
			name:      "no comment before the statement",
			nodes:     []ast.Node{add},
			fragments: []string{"ALTER TABLE t;\n"},
			wantStart: 0,
		},
		{
			name:      "an ordinary note",
			nodes:     []ast.Node{ast.NewComment(skipNote), add},
			fragments: []string{skip, "ALTER TABLE t;\n"},
			wantStart: 1,
		},
		{
			name:      "an explaining note",
			nodes:     []ast.Node{explaining(scanNote), add},
			fragments: []string{scan, "ALTER TABLE t;\n"},
			wantStart: 0,
			wantLines: 1,
		},
		{
			name:      "an explaining note under an ordinary one",
			nodes:     []ast.Node{ast.NewComment(skipNote), explaining(scanNote), add},
			fragments: []string{skip, scan, "ALTER TABLE t;\n"},
			wantStart: 1,
			wantLines: 1,
		},
		{
			// The ordinary note is between the explaining one and the
			// statement, so the explaining note does not reach the statement.
			name:      "an ordinary note under an explaining one",
			nodes:     []ast.Node{explaining(scanNote), ast.NewComment(skipNote), add},
			fragments: []string{scan, skip, "ALTER TABLE t;\n"},
			wantStart: 2,
		},
		{
			name:      "a node that rendered nothing inside the run",
			nodes:     []ast.Node{explaining(scanNote), ast.NewDescriptiveComment("Modify table t"), add},
			fragments: []string{scan, "", "ALTER TABLE t;\n"},
			wantStart: 0,
			wantLines: 1,
		},
		{
			name:      "an explaining note of two lines",
			nodes:     []ast.Node{explaining("first\nsecond"), add},
			fragments: []string{"-- first\n-- second\n", "ALTER TABLE t;\n"},
			wantStart: 0,
			wantLines: 2,
		},
		{
			// A node before from rendered the statement before this one.
			name:      "an explaining note before the range",
			nodes:     []ast.Node{explaining(scanNote), add},
			fragments: []string{scan, "ALTER TABLE t;\n"},
			from:      1,
			wantStart: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			start, lines := atlaschange.Explanation(test.nodes, test.fragments, test.from, len(test.nodes)-1)

			c.Assert(start, qt.Equals, test.wantStart)
			c.Assert(lines, qt.Equals, test.wantLines)
		})
	}
}
