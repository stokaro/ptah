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
	text, block := terminated(body, dialect)
	if block {
		return text
	}
	return "BEGIN\n" + text + "\nEND;"
}

// Terminate inserts a statement terminator before trailing comments without
// wrapping a body in a procedural block.
func Terminate(body, dialect string) string {
	text, _ := terminated(body, dialect)
	return text
}

func terminated(body, dialect string) (string, bool) {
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
	return body, block
}
