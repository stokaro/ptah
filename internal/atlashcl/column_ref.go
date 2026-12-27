package atlashcl

import (
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/tableref"
)

// maxColumnRefDepth bounds how many wrappers a column reference may be buried
// under. HCL's own parser already refuses deeply nested source, so no realistic
// schema reaches this; it exists so a hand-built expression tree cannot turn the
// unwrapping below into unbounded recursion.
const maxColumnRefDepth = 64

// tableColumnFromExpr reads a `column` value as a column reference by asking the
// PARSED expression, and returns ("", "") when the expression cannot name a
// column at all.
//
// This is issue #1182. The refusal added for #1106 keyed on the ATTRIBUTE'S
// SOURCE TEXT: it sliced the attribute's bytes and re-parsed them, and
// [hcl.AbsTraversalForExpr] answers no to anything that is not a bare traversal.
// So five spellings that name a column perfectly well were refused while the
// pinned Atlas community binary v1.3.0 planned them at exit 0 -- a parenthesised
// reference in `index.on`, the same across newlines, the same in
// `primary_key.on`, and both conditional forms. Measured before this function
// existed, all five exited 1 with `column contains unsupported reference`.
//
// Two wrappers stand between the attribute and the traversal, and each needs its
// own answer:
//
//   - Parentheses. [hclsyntax.ParenthesesExpr] embeds the hclsyntax.Expression
//     INTERFACE, so it promotes only what that interface declares -- and
//     `AsTraversal` is declared on the concrete traversal expressions, not on the
//     interface. It has no `UnwrapExpression` either, so
//     [hcl.UnwrapExpressionUntil] cannot see through it. Handing `attr.Expr`
//     straight to [hcl.AbsTraversalForExpr] therefore fails on `(column.n)`
//     exactly as the sliced text did; the unwrap has to be explicit.
//
//   - A conditional. Only one branch is taken, and which one is a question about
//     VALUES, so the condition is evaluated. See conditionalBranch.
//
// What the refusal was for survives untouched: a value that resolves to no
// column name still returns "" and the caller still refuses. `column = sql("n")`
// is a function call, which is neither wrapper and is not a traversal, and
// `column = 42` is a number that unquotes to nothing.
func (p *parser) tableColumnFromExpr(expr hclsyntax.Expression) (table, column string) {
	return p.tableColumnFromExprAt(expr, 0)
}

func (p *parser) tableColumnFromExprAt(expr hclsyntax.Expression, depth int) (table, column string) {
	if expr == nil || depth > maxColumnRefDepth {
		return "", ""
	}
	switch expr := expr.(type) {
	case *hclsyntax.ParenthesesExpr:
		return p.tableColumnFromExprAt(expr.Expression, depth+1)
	case *hclsyntax.ConditionalExpr:
		branch, ok := p.conditionalBranch(expr)
		if !ok {
			return "", ""
		}
		return p.tableColumnFromExprAt(branch, depth+1)
	}
	if traversal, diags := hcl.AbsTraversalForExpr(expr); !diags.HasErrors() {
		// An iteration bound by an enclosing dynamic block is a VALUE to
		// evaluate, not a table.column pair to read out of source text. The two
		// are the same shape -- `index.value` and `users.id` both parse as a
		// two-step traversal -- so the root name is what tells them apart
		// (stokaro/ptah#1636).
		if p.dynamicIteratorRoot(traversal.RootName()) {
			return "", p.evaluatedColumnName(expr)
		}
		return p.tableColumnFromTraversal(traversal)
	}
	// The quoted-string spelling, `column = "n"`. It is read from source text
	// rather than evaluated so that this change is about WHICH expressions can be
	// read and not about HOW a string is read: the accepted set for a literal is
	// byte-for-byte what it was before.
	return "", quotedColumnName(p.rawExprNode(expr))
}

// conditionalBranch picks the branch a conditional takes, or reports that the
// condition cannot be decided.
//
// Refusing to guess is the whole point. When the condition does not evaluate to
// a known boolean, this returns false and the caller refuses the attribute --
// which is what the pinned binary does too, by failing the file outright on a
// variable it cannot resolve. Taking a branch anyway would put a column name
// into DDL that the schema never asked for, the same class of silent damage
// #1106 was filed about.
func (p *parser) conditionalBranch(expr *hclsyntax.ConditionalExpr) (hclsyntax.Expression, bool) {
	value, diags := expr.Condition.Value(p.ctx)
	if diags.HasErrors() || !value.IsKnown() || value.IsNull() || value.Type() != cty.Bool {
		return nil, false
	}
	if value.True() {
		return expr.TrueResult, true
	}
	return expr.FalseResult, true
}

func quotedColumnName(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimSuffix(raw, ",")
	unquoted, err := strconv.Unquote(raw)
	if err != nil {
		return ""
	}
	return unquoted
}

func (p *parser) tableColumnFromTraversal(traversal hcl.Traversal) (table, column string) {
	if len(traversal) < 2 {
		return "", ""
	}
	root, isRoot := traversal[0].(hcl.TraverseRoot)
	if !isRoot {
		return "", ""
	}
	parts := make([]string, 0, len(traversal)-1)
	for _, step := range traversal[1:] {
		part, named := traversalPart(step)
		if !named {
			return "", ""
		}
		parts = append(parts, part)
	}
	if root.Name == "column" && len(parts) == 1 {
		return "", parts[0]
	}
	if root.Name != "table" || len(parts) < 3 || parts[len(parts)-2] != "column" {
		return "", ""
	}
	return p.qualifiedTableColumn(parts)
}

func (p *parser) qualifiedTableColumn(parts []string) (table, column string) {
	tableParts := parts[:len(parts)-2]
	if len(tableParts) == 1 {
		return tableref.Canonical("", tableParts[0]), parts[len(parts)-1]
	}
	if len(tableParts) == 2 {
		return tableref.Canonical(p.schemaOf(tableParts[0]), tableParts[1]), parts[len(parts)-1]
	}
	return "", ""
}

// evaluatedColumnName evaluates an expression rooted at a dynamic iterator and
// returns the column name it produced, or "" when it produced anything other
// than a known non-empty string. The caller turns "" into the same refusal an
// unreadable reference gets, so a for_each over the wrong kind of collection
// fails rather than putting a rendered cty value into DDL.
func (p *parser) evaluatedColumnName(expr hclsyntax.Expression) string {
	value, diags := expr.Value(p.ctx)
	if diags.HasErrors() || value.IsNull() || !value.IsKnown() || value.Type() != cty.String {
		return ""
	}
	return textOf(value)
}
