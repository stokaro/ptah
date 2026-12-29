package oracleroutine

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// defaultWord opens the default value of a parameter, and assignment is the
// other spelling of it.
const (
	defaultWord = "DEFAULT"
	assignment  = ":="
)

// parameter is one parameter of a list, as the tokens it is written with,
// without the white space and the comments around it.
type parameter []lexer.Token

// parameters splits a parameter list on the commas between parameters. A comma
// inside parentheses or a literal belongs to a default value.
func parameters(list string) []parameter {
	var found []parameter
	var current parameter
	depth := 0
	for token := range tokens(list) {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			found = append(found, current.trimmed())
			current = nil
			continue
		case token.MatchOperatorValue("=") && len(current) > 0 && current[len(current)-1].MatchOperatorValue(":"):
			// The lexer reads the assignment as two operators.
			current[len(current)-1].Value = assignment
			continue
		}
		current = append(current, token)
	}
	if current = current.trimmed(); len(current) > 0 {
		found = append(found, current)
	}
	return found
}

// blank reports white space or a comment.
func blank(token lexer.Token) bool {
	return token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment
}

// trimmed is p without the blanks it starts and ends with.
func (p parameter) trimmed() parameter {
	for len(p) > 0 && blank(p[0]) {
		p = p[1:]
	}
	for len(p) > 0 && blank(p[len(p)-1]) {
		p = p[:len(p)-1]
	}
	return p
}

// text is p as it is written, with one space for a comment: a line comment would
// hide what a statement writes behind the parameter.
func (p parameter) text() string {
	var written strings.Builder
	for _, token := range p {
		if token.Type == lexer.TokenComment {
			token.Value = " "
		}
		written.WriteString(token.Value)
	}
	return written.String()
}

// words are the tokens of p without its blanks.
func (p parameter) words() parameter {
	return slices.DeleteFunc(slices.Clone(p), blank)
}

// name is the parameter's name as the catalog stores it.
func (p parameter) name() string {
	if len(p) == 0 {
		return ""
	}
	if written := p[0].Value; len(written) > 1 && written[0] == '"' {
		return strings.ReplaceAll(strings.Trim(written, `"`), `""`, `"`)
	}
	return strings.ToUpper(p[0].Value)
}

// opensDefault reports the token at which a default value starts.
func opensDefault(token lexer.Token) bool {
	return token.Value == assignment || token.MatchIdentifierValue(defaultWord)
}

// defaultValue is the default value p states, and empty where it states none.
func (p parameter) defaultValue() string {
	at := slices.IndexFunc(p, opensDefault)
	if at < 1 {
		return ""
	}
	return p[at+1:].trimmed().text()
}

// canonical are the words of p as a comparison reads them: without the IN that
// PL/SQL applies to a parameter written without a mode, and with one spelling
// of the word that opens a default value.
func (p parameter) canonical() parameter {
	words := p.words()
	if len(words) > 2 && words[1].MatchIdentifierValue("IN") && !words[2].MatchIdentifierValue("OUT") {
		words = slices.Delete(words, 1, 2)
	}
	if at := slices.IndexFunc(words, opensDefault); at > 0 {
		words[at].Type, words[at].Value = lexer.TokenIdentifier, defaultWord
	}
	return words
}

// SameParameters reports whether declared and held are one parameter list.
//
// `p NUMBER` and `p IN NUMBER` are the same parameter, and both spellings are
// ordinary in a declaration, while [Argument] always writes the mode the
// catalog reports. `:= 1` and `DEFAULT 1` are one default value. A word is one
// in any letter case, and a literal or a quoted name only as it is written.
// Compared as text, a routine declared in another spelling is replaced on every
// run.
func SameParameters(declared, held string) bool {
	return slices.EqualFunc(parameters(declared), parameters(held), func(left, right parameter) bool {
		return slices.EqualFunc(left.canonical(), right.canonical(), sameWord)
	})
}

// sameWord reports whether two tokens are one word.
func sameWord(left, right lexer.Token) bool {
	if left.Type != right.Type {
		return false
	}
	return left.Value == right.Value || left.Type == lexer.TokenIdentifier && strings.EqualFold(left.Value, right.Value)
}

// ParameterDefaults reads the default values the header of source states, by the
// names of their parameters as the catalog stores them. source is a routine's
// text as ALL_SOURCE holds it, the only place of the catalog that has them:
// ALL_ARGUMENTS says that a parameter has one and never what it is.
//
// A text that does not say it is read as one without defaults: a wrapped
// source, which is encoded, and a header with a conditional compilation
// directive, whose branch the compilation flags of the server choose.
func ParameterDefaults(source string) map[string]string {
	defaults := make(map[string]string)
	for _, stated := range parameters(parameterList(source)) {
		if value := stated.defaultValue(); value != "" {
			defaults[stated.name()] = value
		}
	}
	return defaults
}

// parameterList is the text between the parentheses behind the name of the
// routine source creates, and empty where there is none or it has another
// reader; see [ParameterDefaults].
func parameterList(source string) string {
	depth, start := 0, 0
	for token := range tokens(source) {
		switch {
		case token.MatchOperatorValue("("):
			depth++
			if depth == 1 {
				start = token.End
			}
		case token.MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return source[start:token.Start]
			}
		case token.Type != lexer.TokenIdentifier:
		case strings.HasPrefix(token.Value, "$"):
			return ""
		case depth == 0 && slices.Contains([]string{"RETURN", "IS", "AS", "WRAPPED"}, strings.ToUpper(token.Value)):
			return ""
		}
	}
	return ""
}

// SourceTypes reads each parameter's type and the result type from
// ALL_SOURCE. ALL_ARGUMENTS resolves aliases and anchored references to
// SQL types and omits the NOCOPY hint.
func SourceTypes(source string) (map[string]string, string) {
	stated := make(map[string]string)
	for _, p := range parameters(parameterList(source)) {
		if len(p) < 2 {
			continue
		}
		tail := p[1:].trimmed()
		if at := slices.IndexFunc(tail, opensDefault); at >= 0 {
			tail = tail[:at].trimmed()
		}
		for len(tail) > 0 && (tail[0].MatchIdentifierValue("IN") || tail[0].MatchIdentifierValue("OUT")) {
			tail = tail[1:].trimmed()
		}
		if len(tail) > 0 {
			stated[p.name()] = tail.text()
		}
	}
	start := -1
	for w := range words(source) {
		if w.depth != 0 {
			continue
		}
		if start >= 0 && (w.endsHeader() || OpensHeaderClause(w.text)) {
			result := parameter(slices.Collect(tokens(source[start:w.start])))
			return stated, lowerOutsideQuotes(result.trimmed().text())
		}
		if w.endsHeader() || w.text == "WRAPPED" || strings.HasPrefix(w.text, "$") {
			break
		}
		if w.text == "RETURN" {
			start = w.end
		}
	}
	return stated, ""
}

// LostDefault is the default value of a parameter that a held parameter list
// states and a declared one leaves out.
type LostDefault struct{ Parameter, Value string }

// LostDefaults are the default values the parameters of held state and the ones
// of the same name in declared do not, in the order held has them.
func LostDefaults(declared, held string) []LostDefault {
	stated := make(map[string]string)
	for _, one := range parameters(declared) {
		stated[one.name()] = one.defaultValue()
	}
	var lost []LostDefault
	for _, one := range parameters(held) {
		value := one.defaultValue()
		if now, found := stated[one.name()]; found && now == "" && value != "" {
			lost = append(lost, LostDefault{Parameter: one.words()[0].Value, Value: value})
		}
	}
	return lost
}
