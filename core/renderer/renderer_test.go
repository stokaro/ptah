package renderer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/renderer"
)

// countingRenderer holds every method an implementation of
// [renderer.RenderVisitor] writes: one for each fact it reports.
type countingRenderer struct{ nodes int }

func (r *countingRenderer) VisitNode(ast.Node) error { r.nodes++; return nil }
func (r *countingRenderer) Dialect() string          { return "counting" }
func (r *countingRenderer) Reset()                   { r.nodes = 0 }
func (r *countingRenderer) Output() string           { return "" }

func (r *countingRenderer) Render(node ast.Node) (string, error) {
	r.Reset()
	return r.Output(), node.Accept(r)
}

func TestRenderVisitor_NeedsOneMethodForEachFact(t *testing.T) {
	c := qt.New(t)
	implementation := &countingRenderer{}
	var visitor renderer.RenderVisitor = implementation

	_, err := visitor.Render(ast.NewComment("one"))

	c.Assert(err, qt.IsNil)
	c.Assert(implementation.nodes, qt.Equals, 1)
	c.Assert(visitor.Dialect(), qt.Equals, "counting")
}
