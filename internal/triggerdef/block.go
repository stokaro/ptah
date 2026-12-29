package triggerdef

import (
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Block renders a SQLite trigger or PL/pgSQL function body. End the last
// statement before any trailing comment so the comment cannot hide the
// terminator. Keep explicit blocks, including PL/pgSQL declarations.
func Block(body, dialect string) string {
	body = strings.TrimSpace(body)
	scan := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	var last lexer.Token
	block := false
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
			continue
		}
		if last.End == 0 {
			block = token.MatchIdentifierValue("BEGIN") || token.MatchIdentifierValue("DECLARE")
		}
		last = token
	}
	if last.End > 0 && last.Type != lexer.TokenSemicolon {
		body = body[:last.End] + ";" + body[last.End:]
	}
	if block {
		return body
	}
	return "BEGIN\n" + body + "\nEND;"
}
