package atlashcl

import (
	"cmp"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlident"
)

type typeSyntax struct {
	aliases          map[string]string
	stringArguments  bool
	backslashEscapes bool
}

func typeSyntaxFor(dialect string) typeSyntax {
	target, _ := platform.Lookup(dialect)
	return typeSyntax{
		aliases:          target.Atlas.HCL.TypeAliases,
		stringArguments:  target.Atlas.HCL.StringTypeArguments,
		backslashEscapes: target.Literals.BackslashEscapes,
	}
}

func (p *parser) typeSpelling(attr *hclsyntax.Attribute) string {
	switch expr := attr.Expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if alias := p.typeAlias(expr); alias != "" {
			return alias
		}
	case *hclsyntax.FunctionCallExpr:
		if expr.Name != sqlFuncName {
			if text, ok, _ := p.evaluatedText(expr); ok {
				return text
			}
			return p.typeCallSpelling(expr)
		}
	}
	return p.exprString(attr)
}

// An HCL type alias names an exact dialect type. A portable rewrite would
// otherwise change the declaration, for example double precision into REAL
// on SQLite.
func (p *parser) typeAlias(expr hclsyntax.Expression) string {
	switch expr := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if len(expr.Traversal) == 1 {
			return p.typeSyntax.aliases[expr.Traversal.RootName()]
		}
	case *hclsyntax.FunctionCallExpr:
		return p.typeSyntax.aliases[expr.Name]
	}
	return ""
}

func (p *parser) typeCallSpelling(call *hclsyntax.FunctionCallExpr) string {
	name := cmp.Or(p.typeSyntax.aliases[call.Name], call.Name)
	if !p.typeSyntax.stringArguments {
		return name + string(p.src[call.NameRange.End.Byte:call.Range().End.Byte])
	}
	var written strings.Builder
	written.WriteString(name)
	at := call.NameRange.End.Byte
	for _, arg := range call.Args {
		span := arg.Range()
		written.Write(p.src[at:span.Start.Byte])
		written.WriteString(p.typeArgumentSpelling(arg))
		at = span.End.Byte
	}
	written.Write(p.src[at:call.Range().End.Byte])
	return written.String()
}

func (p *parser) typeArgumentSpelling(arg hclsyntax.Expression) string {
	if nested, ok := arg.(*hclsyntax.FunctionCallExpr); ok {
		return p.typeCallSpelling(nested)
	}
	if template, ok := arg.(*hclsyntax.TemplateExpr); ok && template.IsStringLiteral() {
		value, _ := template.Value(nil)
		text := textOf(value)
		if p.typeSyntax.backslashEscapes {
			text = strings.ReplaceAll(text, `\`, `\\`)
		}
		return sqlident.StringLiteral(text)
	}
	return p.rawExprNode(arg)
}
