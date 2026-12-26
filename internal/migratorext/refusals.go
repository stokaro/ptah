package migratorext

import (
	"context"
	"strings"

	"ptah.run/internal/lexer"
)

// FailedStatement is a statement that ran outside a transaction and that the
// server answered with an error.
type FailedStatement struct {
	// Text is the statement as it was sent.
	Text string
	// Tokens are the tokens of Text without white space and comments, of which
	// there is at least one.
	Tokens []lexer.Token
	// Err is the server's answer.
	Err error
}

// Refusals tells a refusal from a failure for a statement that can commit a
// part of its work and then fail, such as a CALL. A server that refuses the
// statement for its text, for a name in it or for a missing privilege does so
// before it runs any of it.
type Refusals interface {
	// RanNothing reports whether failed.Err proves that the server ran nothing
	// of the statement. q is the session that sent it. Where the same answer can
	// also come from inside a procedure, it proves nothing and the result is
	// false.
	RanNothing(ctx context.Context, q Queryer, failed FailedStatement) bool
}

// RoutineCall is what a CALL says about the routine it calls.
type RoutineCall struct {
	// Name has the parts of the routine's name as the statement writes them,
	// without their quotes.
	Name []string
	// Complete reports that the name, one argument list in parentheses and
	// nothing else follow the CALL, so the statement is not cut short.
	Complete bool
}

// ReadCall reads the tokens of a CALL statement. ok is false for any other
// statement.
func ReadCall(tokens []lexer.Token) (call RoutineCall, ok bool) {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("CALL") {
		return RoutineCall{}, false
	}
	at := 1
	for at < len(tokens) && namePart(tokens[at]) {
		call.Name = append(call.Name, unquotedName(tokens[at].Value))
		at++
		if at >= len(tokens) || !tokens[at].MatchOperatorValue(".") {
			break
		}
		at++
	}
	if len(call.Name) == 0 {
		return call, true
	}
	if at < len(tokens) && tokens[at].MatchOperatorValue("(") {
		if at = afterParentheses(tokens, at); at < 0 {
			return call, true
		}
	}
	call.Complete = at == len(tokens) || at == len(tokens)-1 && tokens[at].Type == lexer.TokenSemicolon
	return call, true
}

// Routine is the routine's own name, without its schema.
func (c RoutineCall) Routine() string {
	if len(c.Name) == 0 {
		return ""
	}
	return c.Name[len(c.Name)-1]
}

// NamedIn reports whether message, a server's error, names the routine, with
// the qualifiers the statement gives it or without them.
func (c RoutineCall) NamedIn(message string) bool {
	return NamedIn(message, strings.Join(c.Name, ".")) || NamedIn(message, c.Routine())
}

// NamedIn reports whether message, a server's error, names the dotted name
// name: the name stands in it with no letter, digit, underscore or dot on
// either side. Case is not compared, because a server may fold a name before it
// prints it.
func NamedIn(message, name string) bool {
	message, name = strings.ToLower(message), strings.ToLower(name)
	if name == "" {
		return false
	}
	for from := 0; ; {
		at := strings.Index(message[from:], name)
		if at < 0 {
			return false
		}
		start, end := from+at, from+at+len(name)
		if !nameByteAt(message, start-1) && !nameByteAt(message, end) {
			return true
		}
		from = start + 1
	}
}

func nameByteAt(message string, at int) bool {
	if at < 0 || at >= len(message) {
		return false
	}
	b := message[at]
	return b == '_' || b == '.' || b == '$' || b >= 0x80 || '0' <= b && b <= '9' || 'a' <= b && b <= 'z'
}

func namePart(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString && !strings.HasPrefix(token.Value, "'")
}

// unquotedName is a name as it is stored: without its quotes, and with each
// doubled quote read as one.
func unquotedName(name string) string {
	for _, quote := range []string{`"`, "`"} {
		if len(name) > 1 && strings.HasPrefix(name, quote) && strings.HasSuffix(name, quote) {
			return strings.ReplaceAll(name[1:len(name)-1], quote+quote, quote)
		}
	}
	return name
}

// afterParentheses returns the index after the parenthesis that closes the one
// at index open, or -1 where none does.
func afterParentheses(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
		}
		if depth == 0 {
			return i + 1
		}
	}
	return -1
}
