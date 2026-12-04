package atlaschange

import (
	"strings"

	"ptah.run/core/ast"
)

// Explanation locates the comments that explain a statement of a plan, which
// the comment naming the statement's change goes above. nodes is the plan and
// fragments the text each node rendered. nodes[from:to] are the nodes between
// the statement nodes[to] renders and the statement before it: they render no
// statement of their own, so the statement opens with their comments.
//
// The explanation is the run of comments marked [ast.CommentNode.ExplainsNext]
// that ends at the statement. A node that rendered nothing, such as a
// descriptive comment an exact plan leaves out, neither ends the run nor joins
// it. start is the index of the run's first node, to when there is no run, so
// nodes[from:start] carry the comments that stay above the name. lines is the
// number of comment lines the run rendered, which are the last of the comment
// lines the statement opens with.
func Explanation(nodes []ast.Node, fragments []string, from, to int) (start, lines int) {
	to = min(to, len(nodes), len(fragments))
	start = to
	for i := to - 1; i >= max(from, 0); i-- {
		text := strings.TrimSpace(fragments[i])
		if text == "" {
			continue
		}
		comment, ok := nodes[i].(*ast.CommentNode)
		if !ok || !comment.ExplainsNext {
			break
		}
		start = i
		for line := range strings.Lines(text) {
			if strings.TrimSpace(line) != "" {
				lines++
			}
		}
	}
	return start, lines
}
