package precedence

import (
	"fmt"
	"strings"

	"ptah.run/internal/lexer"
)

// GroupedTuple reports whether expression writes a tuple as a list in a group
// of its own, as in ((1, 2)), under scheme's words, and answers for the first
// such group the offset of its opening parenthesis and the tuple it holds as
// written, (1, 2). A parenthesis right after a name that is
// no word of scheme ([Keyword]) opens a call, so tuple((1, 2)) holds no such
// group, while a IN ((1, 2)) and if(a, ((1, 2)), b) each hold one.
//
// ClickHouse 24.10 reads such a group around a tuple of literals as a tuple
// holding it, ((1, 2)) as tuple((1, 2)), and 26.3 and 26.11 read every such
// group as the tuple itself. A file that writes one declares a different
// value on each line, so [RefuseGroupedTuple] refuses it where the dialect's
// grammar says so.
func GroupedTuple(expression, scheme string, lexing lexer.Options) (offset int, tuple string, found bool) {
	groups := tupleGroups(significantTokens(expression, lexing), scheme)
	if len(groups) == 0 {
		return 0, "", false
	}
	first := groups[0]
	return first.open.Start, expression[first.open.End:first.close.Start], true
}

// RefuseGroupedTuple refuses expression where it writes a tuple in a group of
// its own ([GroupedTuple]) and reason, the sentence a dialect's
// descriptor.ColumnGrammar.GroupedTupleRefusal states, is not empty. The
// error names the tuple and the tuple that holds it before reason, and offset
// is where the group's opening parenthesis stands in expression. It answers
// nil everywhere else.
//
// The parser refuses a default a SQL file writes with it, and schema
// validation and table preparation refuse one an HCL, YAML or Go source
// declares, which never meets the parser (schemaprep.RefuseGroupedTupleColumns).
// One function keeps the refusals alike, and keeps them refusing the same
// expressions.
func RefuseGroupedTuple(expression, scheme string, lexing lexer.Options, reason string) (offset int, err error) {
	if reason == "" {
		return 0, nil
	}
	offset, tuple, found := GroupedTuple(expression, scheme, lexing)
	if !found {
		return 0, nil
	}
	tuple = strings.TrimSpace(tuple)
	return offset, fmt.Errorf(
		"%s writes the tuple %s in a group of its own: write %s for the tuple, or tuple(%s) for a tuple that holds it; %s",
		expression, tuple, tuple, tuple, reason)
}

// WithoutTupleGroups answers expression without the parentheses of each group
// [GroupedTuple] finds, so ((a, b)) is (a, b). ClickHouse 26.11 reports the
// default of a tuple of names, written ((a, b)), in that spelling and reads it
// as (a, b), as 24.10 and 26.3 report it; 24.10 reports a tuple holding a tuple
// as tuple((1, 2)), never in a group. A reader that keeps the server's
// spelling would hand the parser a default it refuses.
//
// GroupedTuple and WithoutTupleGroups share the one predicate,
// tupleGroups, since the reader has to give back exactly the spelling the
// parser refuses: a second list would let schema inspect write a default the
// next read refuses.
func WithoutTupleGroups(expression, scheme string, lexing lexer.Options) string {
	for {
		groups := tupleGroups(significantTokens(expression, lexing), scheme)
		if len(groups) == 0 {
			return expression
		}
		var out strings.Builder
		at := 0
		// A tuple item can contain a grouped tuple. The outer rewrite
		// copies the whole item, so leave its group for the next pass.
		for _, group := range groups {
			if group.open.Start < at {
				continue
			}
			out.WriteString(expression[at:group.open.Start])
			out.WriteString(expression[group.open.End:group.close.Start])
			at = group.close.End
		}
		out.WriteString(expression[at:])
		expression = out.String()
	}
}

// tupleGroup is a group around a tuple written as a list: the parentheses
// open and close hold the list and nothing else.
type tupleGroup struct {
	open, close lexer.Token
}

// tupleGroups answers each group around a tuple written as a list in tokens,
// in the order the groups open: a parenthesis that opens no call, whose first
// token opens a group that holds a comma outside any nested parenthesis and
// whose closing parenthesis comes right after that group closes.
func tupleGroups(tokens []lexer.Token, scheme string) []tupleGroup {
	var groups []tupleGroup
	for i, open := range tokens {
		if !open.MatchOperatorValue("(") || i+1 == len(tokens) || !tokens[i+1].MatchOperatorValue("(") {
			continue
		}
		if i > 0 && tokens[i-1].Type == lexer.TokenIdentifier && !Keyword(scheme, tokens[i-1].Value) {
			continue
		}
		inner := closing(tokens, i+1)
		if inner < 0 || inner+1 == len(tokens) || !tokens[inner+1].MatchOperatorValue(")") {
			continue
		}
		if !listed(tokens[i+2 : inner]) {
			continue
		}
		groups = append(groups, tupleGroup{open: open, close: tokens[inner+1]})
	}
	return groups
}

// closing answers the index of the parenthesis that closes the one at open,
// or -1 where none does.
func closing(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// listed reports whether tokens hold a comma outside any parenthesis or
// bracket they open.
func listed(tokens []lexer.Token) bool {
	depth := 0
	for _, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
		case token.MatchOperatorValue(",") && depth == 0:
			return true
		}
	}
	return false
}

// significantTokens answers the tokens of expression without whitespace and
// comments.
func significantTokens(expression string, lexing lexer.Options) []lexer.Token {
	scan := lexer.NewLexerWithOptions(expression, lexing)
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}
