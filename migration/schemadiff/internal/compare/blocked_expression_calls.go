package compare

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
	"ptah.run/internal/tableref"
)

// expressionCall is a call an expression writes: the schema it names, zero
// for none, and the routine's name.
type expressionCall struct {
	schema, name callName
}

// callName is an identifier as an expression writes it: the name, its quotes
// taken off, and whether it was quoted.
type callName struct {
	name   string
	quoted bool
}

// expressionCalls are the calls text writes, read with dialect's lexer: an
// identifier, or a schema, a dot and an identifier, followed by an opening
// parenthesis. A string constant is one token, so a name inside one, as in
// `DEFAULT 'call db.lit() later'`, calls nothing.
func expressionCalls(text, dialect string) []expressionCall {
	quoting := normalize.QuotingOf(dialect)
	var tokens []lexer.Token
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	var calls []expressionCall
	for i := 0; i+1 < len(tokens); i++ {
		name, ok := callNameOf(tokens[i], quoting)
		if !ok || !tokens[i+1].MatchOperatorValue("(") {
			continue
		}
		call := expressionCall{name: name}
		if i >= 2 && tokens[i-1].MatchOperatorValue(".") {
			schema, ok := callNameOf(tokens[i-2], quoting)
			if !ok {
				continue
			}
			call.schema = schema
		}
		calls = append(calls, call)
	}
	return calls
}

// callNameOf is the identifier token holds, and false for a token that is no
// identifier: a string constant, a number or an operator. A double-quoted
// token is a name where the dialect reads it as one.
func callNameOf(token lexer.Token, quoting normalize.Quoting) (callName, bool) {
	value := token.Value
	switch {
	case value == "":
		return callName{}, false
	case token.Type == lexer.TokenString && value[0] == '"' && !quoting.OpensString(value, 0),
		token.Type == lexer.TokenIdentifier && (value[0] == '`' || value[0] == '['):
		ref, ok := tableref.Parse(value)
		if !ok || ref.Qualified {
			return callName{}, false
		}
		return callName{name: ref.Name, quoted: true}, true
	case token.Type == lexer.TokenIdentifier && !isASCIIDigit(value[0]):
		return callName{name: value}, true
	default:
		return callName{}, false
	}
}

// isASCIIDigit reports whether b is an ASCII digit, which no identifier
// begins with.
func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

// routineNames is how a dialect resolves a routine name an expression
// writes: on PostgreSQL and its family a quoted name is the routine of that
// exact name, and a bare one the routine its ASCII letters lowered name
// ([normalize.Quoting.QuotedNamesKeepCase]); elsewhere a name meets the
// routine in either letter case.
type routineNames struct {
	quotedKeepCase bool
}

// routineNamesOf is the rule of dialect.
func routineNamesOf(dialect string) routineNames {
	return routineNames{quotedKeepCase: normalize.QuotingOf(dialect).QuotedNamesKeepCase}
}

// names reports whether written names the routine or schema stored as stored.
func (r routineNames) names(written callName, stored string) bool {
	switch {
	case !r.quotedKeepCase:
		return strings.EqualFold(written.name, stored)
	case written.quoted:
		return written.name == stored
	default:
		return identifier.FoldLower.Apply(written.name) == stored
	}
}

// calls reports whether the call reaches function. A call without a schema
// reaches the function the search path finds, which may be in any schema, and
// a function without a schema is reached from any.
func (c expressionCall) calls(function catalog.Function, names routineNames) bool {
	if !names.names(c.name, function.Name) {
		return false
	}
	return c.schema.name == "" || function.Schema == "" || names.names(c.schema, function.Schema)
}
