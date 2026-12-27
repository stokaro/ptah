// Package viewbody writes the query of a CREATE VIEW together with the check
// option that ends the statement.
package viewbody

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Text returns body, the query of the view node declares on dialect, with the
// check option the view asks for on a line of its own.
//
// The option is part of the statement the body ends, so a body that keeps a
// closing semicolon, as pg_get_viewdef writes one and an author may, loses it:
// after the semicolon the option is a statement of its own, and the view
// accepts the rows it is there to refuse. A view without the option keeps its
// body as it is.
func Text(body string, node *ast.CreateViewNode, dialect string) string {
	body = strings.TrimSpace(body)
	if !node.WithCheck {
		return body
	}
	option := "WITH CHECK OPTION"
	if node.LocalCheck {
		option = "WITH LOCAL CHECK OPTION"
	}
	return withoutClosingSemicolon(body, dialect) + "\n" + option
}

// withoutClosingSemicolon removes the semicolons no text follows. A comment
// after one stays.
func withoutClosingSemicolon(body, dialect string) string {
	lexr := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	var closing []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		switch token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
		case lexer.TokenSemicolon:
			closing = append(closing, token)
		default:
			closing = nil
		}
	}
	for _, semicolon := range slices.Backward(closing) {
		body = body[:semicolon.Start] + body[semicolon.End:]
	}
	return strings.TrimSpace(body)
}
