package atlashcl

import (
	"maps"
	"slices"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

// Lower a top-level for_each to the same block that the dynamic reader
// expands. This also keeps preflight and name collection in the right scope.
func lowerForEach(body *hclsyntax.Body, data []byte) {
	for index, block := range body.Blocks {
		attr := block.Body.Attributes["for_each"]
		if attr == nil || block.Type == dynamicBlockType || block.Type == variableBlockType || block.Type == localsBlockType || block.Type == "env" {
			continue
		}
		content := *block
		content.Type = "content"
		inner := *block.Body
		inner.Attributes = maps.Clone(inner.Attributes)
		delete(inner.Attributes, "for_each")
		content.Body = &inner
		iteration := *attr
		iteration.Expr = iterationTargets(attr.Expr, data)
		loop := *block
		loop.Type = dynamicBlockType
		loop.Labels = []string{block.Type}
		loop.Body = &hclsyntax.Body{Attributes: hclsyntax.Attributes{
			"for_each":          &iteration,
			dynamicIteratorAttr: {Name: dynamicIteratorAttr, Expr: &hclsyntax.ScopeTraversalExpr{Traversal: hcl.Traversal{hcl.TraverseRoot{Name: "each", SrcRange: attr.NameRange}}, SrcRange: attr.NameRange}},
		}, Blocks: hclsyntax.Blocks{&content}, SrcRange: inner.SrcRange}
		body.Blocks[index] = &loop
	}
}

// A collection of object references carries their original traversals,
// which the grant reader resolves with exactly the same rules as a literal target.
func iterationTargets(expr hclsyntax.Expression, data []byte) hclsyntax.Expression {
	switch node := expr.(type) {
	case *hclsyntax.TupleConsExpr:
		clone := *node
		clone.Exprs = slices.Clone(node.Exprs)
		for i, item := range clone.Exprs {
			clone.Exprs[i] = iterationTargets(item, data)
		}
		return &clone
	case *hclsyntax.ObjectConsExpr:
		clone := *node
		clone.Items = slices.Clone(node.Items)
		for i, item := range clone.Items {
			clone.Items[i].ValueExpr = iterationTargets(item.ValueExpr, data)
		}
		return &clone
	case *hclsyntax.ScopeTraversalExpr:
		if len(node.Traversal) < 2 {
			return expr
		}
		switch node.Traversal.RootName() {
		case "table", "view", "schema", "role", "sequence", "function", "procedure":
			return &hclsyntax.LiteralValueExpr{Val: cty.StringVal(string(node.Range().SliceBytes(data))), SrcRange: node.Range()}
		}
	}
	return expr
}
