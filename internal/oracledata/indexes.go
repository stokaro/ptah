package oracledata

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// IndexDefinitions compares the keys and uniqueness Oracle's catalog reports.
type IndexDefinitions struct{}

func (IndexDefinitions) DefinitionChanged(desired schemamodel.Index, held catalog.Index, names identifier.Semantics) bool {
	if desired.Unique != held.IsUnique {
		return true
	}
	declaredParts := desired.Parts
	if len(declaredParts) == 0 {
		for _, column := range desired.Fields {
			declaredParts = append(declaredParts, schemamodel.IndexPart{Name: column})
		}
	}
	heldParts := held.Parts
	if len(heldParts) == 0 {
		for _, column := range held.Columns {
			heldParts = append(heldParts, catalog.IndexPart{Name: column})
		}
	}
	return !slices.EqualFunc(declaredParts, heldParts, func(left schemamodel.IndexPart, right catalog.IndexPart) bool {
		return left.Desc == right.Desc &&
			names.ColumnIdentityKey(left.Name) == names.ColumnIdentityKey(right.Name) &&
			slices.Equal(indexExpression(left.Expr), indexExpression(right.Expr))
	})
}

// indexExpression compares a function-based key in Oracle's spelling, which
// quotes the names it resolved and folds bare names to uppercase.
func indexExpression(expression string) []indexExpressionToken {
	scan := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.Oracle))
	var tokens []indexExpressionToken
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenIdentifier:
			if strings.HasPrefix(token.Value, `"`) {
				token.Value = sqlident.UnquoteDoubleQuoted(token.Value)
			} else {
				token.Value = strings.ToUpper(token.Value)
			}
		case lexer.TokenString:
			if strings.HasPrefix(token.Value, `"`) {
				token.Type, token.Value = lexer.TokenIdentifier, sqlident.UnquoteDoubleQuoted(token.Value)
			}
		}
		tokens = append(tokens, indexExpressionToken{kind: token.Type, value: token.Value})
	}
	return tokens
}

type indexExpressionToken struct {
	kind  lexer.TokenType
	value string
}
