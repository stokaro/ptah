package clickhousereplay

import (
	"fmt"
	"strings"
	"unicode"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// ClickHouse skips characters outside ASCII between tokens: the no-break
// space, the spaces from U+2000 to U+200A, and format characters such as
// U+200B and U+FEFF that the Unicode White_Space set leaves out. The
// descriptor lists the set 26.11 and 24.10 skip, and the lexer reads it, so
// `remote\u200b(` is a call of remote to the guard as it is to the server. A
// reader of the White_Space set takes it for a name and an operator, and
// misses what the server runs: measured on both lines, `INSERT INTO t VALUES
// ((SELECT toString(count()) FROM remote\u200b('127.0.0.1:9', system.one)))`
// dials the address, and `FROM\u200bo.secret` in a row reads another
// database's table.
//
// A run that does not trust its SQL refuses such a character outside a
// string literal, a quoted name and a comment all the same. The set is what
// two releases skip, and a release that skips one more character reads a
// token the guard does not. formatQuery, which asks the server to read a
// statement too, is asked about an INSERT's header alone ([serverText]), so
// in the rows of VALUES and of FORMAT Values, which the server evaluates as
// SQL, the lexer is the only reader. A comment is left alone: both readers end
// it at the same ASCII characters, a line feed or the matching */, and what it
// holds is never read, so an emoji joined with U+200D in a comment changes
// nothing.

// unreadCharacter reports a character outside a literal that a run that does
// not trust its SQL refuses: whitespace other than a space, a tab, a carriage
// return and a line feed, a character of the Unicode categories Zs, Zl, Zp
// and Cf, and a character the descriptor lists as the server's whitespace.
func unreadCharacter(ch rune) bool {
	switch ch {
	case ' ', '\t', '\r', '\n':
		return false
	}
	return unicode.IsSpace(ch) || unicode.In(ch, unicode.Zs, unicode.Zl, unicode.Zp, unicode.Cf) ||
		strings.ContainsRune(lexerOptions().Whitespace, ch)
}

// refuseUnreadCharacter refuses, on a run that does not trust its SQL, a
// statement that holds an [unreadCharacter] outside a string literal, a quoted
// name and a comment. It reads the whole statement, rows included, unless the
// statement is an INSERT whose rows follow a format other than Values
// ([insertHeaderEnd]): the server reads those rows as data. There it reads
// the header, and the characters after the format name, up to the line feed
// or carriage return that ends its line, that the server's lexer would skip on
// its way to a SETTINGS list, which it reads there when
// allow_settings_after_format_in_insert is on. The server's data starts after
// the spaces and tabs that follow the format name and the line break after
// them, a line feed, a carriage return and a line feed, or a carriage return
// alone, so what follows that line break is data: measured on both lines, a
// CSV payload that starts with U+FEFF on the next line inserts its rows, after
// a lone carriage return too, and `FORMAT CSV\ufeff` before the line
// break fails with code 27, "expected ','", the character read as data. No
// SETTINGS list is read after the line break either, since the guard refuses
// allow_settings_after_format_in_insert on every run, in a SET, in SETTINGS
// and in the dev session.
func refuseUnreadCharacter(stmt string, tokens []lexer.Token, scope replay.Scope) error {
	if scope.TrustedSQL {
		return nil
	}
	end := len(stmt)
	if last, ok := insertHeaderEnd(tokens); ok && !strings.EqualFold(tokenText(tokens[last]), "values") {
		end = tokens[last].End
		for _, ch := range stmt[end:] {
			if ch == '\n' || ch == '\r' || !unicode.IsSpace(ch) && !unreadCharacter(ch) {
				break
			}
			end += len(string(ch))
		}
	}
	lex := lexer.NewLexerWithOptions(stmt, lexerOptions())
	for token := lex.NextToken(); token.Type != lexer.TokenEOF && token.Start < end; token = lex.NextToken() {
		if literalOrComment(token) {
			continue
		}
		for _, ch := range stmt[token.Start:min(token.End, end)] {
			if unreadCharacter(ch) {
				return &replay.Refusal{
					Dialect:   platform.ClickHouse,
					Operation: fmt.Sprintf("U+%04X outside a string", ch),
					Reason: "ClickHouse skips some characters outside ASCII between tokens, format characters " +
						"among them, and a reader that skips another set reads other names and calls than the " +
						"server runs, in the rows of VALUES too",
					Remedy: "write a space, a tab or a line break in its place, or move the character into a string literal",
				}
			}
		}
	}
	return nil
}

// literalOrComment reports a token whose text neither reader reads as SQL: a
// string literal, a comment, and a quoted name.
func literalOrComment(token lexer.Token) bool {
	switch token.Type {
	case lexer.TokenString, lexer.TokenComment:
		return true
	case lexer.TokenIdentifier:
		return strings.HasPrefix(token.Value, "`") || strings.HasPrefix(token.Value, "\u201c")
	default:
		return false
	}
}
