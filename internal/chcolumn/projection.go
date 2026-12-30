package chcolumn

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// ProjectionQuery accepts one parenthesized SELECT. Check the outer boundary
// on every source path so an expression cannot close its enclosing table.
func ProjectionQuery(definition string) error {
	_, err := projectionTokens(definition)
	return err
}

// SameProjection ignores layout, keyword case and optional identifier quotes.
// Literal values and column spelling remain significant.
func SameProjection(a, b string) bool {
	left, err := projectionTokens(a)
	if err != nil {
		return false
	}
	right, err := projectionTokens(b)
	return err == nil && slices.Equal(left, right)
}

func projectionTokens(query string) ([]string, error) {
	var result []string
	depth := 0
	lex := lexer.NewLexerWithOptions(query, dialectlexer.Options(platform.ClickHouse))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type == lexer.TokenComment || token.Type == lexer.TokenWhitespace {
			continue
		}
		if token.Type == lexer.TokenSemicolon || depth == 0 && len(result) > 0 {
			return nil, fmt.Errorf("unexpected token %q outside projection query", token.Value)
		}
		if len(result) == 0 && !token.MatchOperatorValue("(") || len(result) == 1 && !token.MatchIdentifierValue("SELECT") {
			return nil, fmt.Errorf("expected (SELECT ...) in projection")
		}
		value := token.Value
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case token.Type == lexer.TokenIdentifier:
			switch strings.ToUpper(value) {
			case "SELECT", "ORDER", "BY", "GROUP", "AS", "ASC", "DESC", "LIMIT", "WITH", "ROLLUP", "CUBE", "AND", "OR", "NOT", "IN":
				value = strings.ToUpper(value)
			default:
				if name, ok := UnquoteIdentifier(value); ok {
					value = name
				}
			}
		}
		result = append(result, fmt.Sprintf("%d:%s", token.Type, value))
	}
	if err := lex.Err(); err != nil {
		return nil, err
	}
	if depth != 0 || len(result) < 4 {
		return nil, fmt.Errorf("expected (SELECT ...) in projection")
	}
	return result, nil
}
