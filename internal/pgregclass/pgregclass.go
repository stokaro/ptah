// Package pgregclass reads the regclass constants of PostgreSQL text: the
// relations, such as sequences, that an expression or a statement names as a
// string constant the server converts to a relation when it reads the text.
//
// PostgreSQL writes a stored column default back with each such name as a
// string constant cast to regclass, `nextval('s'::regclass)`, and records a
// dependency of the default on the relation. That dependency is what `DROP
// SEQUENCE s CASCADE` follows when it removes the default. A name passed as
// text, `nextval('s'::text)`, is resolved when the expression runs, carries no
// dependency, and is not a constant here.
package pgregclass

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/pgidentlist"
)

// Constants returns the text of each regclass constant in expression, in the
// order they appear: s and app.s for `nextval('s'::regclass) +
// currval('app.s'::regclass)`. The text is the relation name exactly as the
// constant spells it, double quotes included, so `'"Seq"'::regclass` gives
// `"Seq"`. An expression without one, and one the lexer cannot read, gives
// none.
func Constants(expression string) []string {
	opts := dialectlexer.Options(platform.Postgres)
	tokens := codeTokens(expression, opts)
	var constants []string
	for i := range tokens {
		if !castToRegclass(tokens, i) {
			continue
		}
		if text, ok := lexer.StringValue(tokens[i].Value, opts); ok && text != "" {
			constants = append(constants, text)
		}
	}
	return constants
}

// Relation is a relation a regclass constant names, as the server looks it
// up.
type Relation struct {
	// Schema is the schema the constant qualifies the name with. Empty means
	// the constant names the relation alone, and the server finds it along
	// the session's search_path.
	Schema string
	// Name is the relation's own name.
	Name string
}

// Relations returns the relations text names through regclass constants, in
// the order they appear, read with dialect's lexical rules. Such a constant is
// one the server converts to regclass as it reads the statement, so it looks
// the relation up then and refuses the statement when no relation has the
// name:
//
//   - a string constant cast to regclass, as in 'app.ids'::regclass and
//     CAST('app.ids' AS regclass);
//   - the first argument of nextval, currval or setval written as a string
//     constant alone, as in nextval('app.ids'), since that parameter is a
//     regclass. The function may be qualified by pg_catalog and by no other
//     schema.
//
// The constant's text is read as the server reads a relation's name: split
// into parts at each dot outside double quotes, an unquoted part folded to
// lower case, and a quoted part kept as written with its doubled quotes
// undone. A name of three parts is database.schema.relation, and the database
// is left out.
//
// Nothing else gives a relation: a constant cast to another type, such as
// nextval('app.ids'::text), whose name the server looks up only when the
// expression runs; a name computed from strings; a string in any other place,
// such as DEFAULT 'app.ids'; text in a comment; an OID written in digits; and
// a constant that is not a valid name.
func Relations(text, dialect string) []Relation {
	opts := dialectlexer.Options(dialect)
	tokens := codeTokens(text, opts)
	var relations []Relation
	for i := range tokens {
		if !castToRegclass(tokens, i) && !castByName(tokens, i) && !sequenceArgument(tokens, i) {
			continue
		}
		value, ok := lexer.StringValue(tokens[i].Value, opts)
		if !ok {
			continue
		}
		if relation, ok := relationName(value); ok {
			relations = append(relations, relation)
		}
	}
	return relations
}

// codeTokens returns the tokens of text but white space and comments.
func codeTokens(text string, opts lexer.Options) []lexer.Token {
	scanner := lexer.NewLexerWithOptions(text, opts)
	var tokens []lexer.Token
	for {
		token := scanner.NextToken()
		if token.Type == lexer.TokenEOF {
			return tokens
		}
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
}

// isConstant reports whether token is a string constant. The lexer reads a
// double-quoted name as a string too, and that is a name, not a constant.
func isConstant(token lexer.Token) bool {
	return token.Type == lexer.TokenString && !strings.HasPrefix(token.Value, `"`)
}

// word is token as a name: an unquoted name folded to lower case, as the
// server folds it, and a double-quoted one as written. Any other token is no
// name, and gives "".
func word(token lexer.Token) string {
	switch {
	case token.Type == lexer.TokenIdentifier:
		return identifier.FoldLower.Apply(token.Value)
	case token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`) && len(token.Value) >= 2:
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`)
	default:
		return ""
	}
}

// isOperator reports whether token is the operator op.
func isOperator(token lexer.Token, op string) bool {
	return token.MatchOperatorValue(op)
}

// at returns tokens[i], or the zero token when i is out of range.
func at(tokens []lexer.Token, i int) lexer.Token {
	if i < 0 || i >= len(tokens) {
		return lexer.Token{}
	}
	return tokens[i]
}

// castToRegclass reports whether tokens[i] is a string constant cast to
// regclass with ::. The lexer reads `::` as two operators, and only the two
// written together are the cast.
func castToRegclass(tokens []lexer.Token, i int) bool {
	colon, second := at(tokens, i+1), at(tokens, i+2)
	_, typed := regclassEnd(tokens, i+3)
	return isConstant(at(tokens, i)) && colon.MatchOperatorValue(":") && second.MatchOperatorValue(":") &&
		second.Start == colon.End && typed
}

// castByName reports whether tokens[i] is the string constant of
// CAST(... AS regclass).
func castByName(tokens []lexer.Token, i int) bool {
	if !isConstant(at(tokens, i)) || !isOperator(at(tokens, i-1), "(") || word(at(tokens, i-2)) != "cast" ||
		word(at(tokens, i+1)) != "as" {
		return false
	}
	end, typed := regclassEnd(tokens, i+2)
	return typed && isOperator(at(tokens, end), ")")
}

// regclassEnd reports whether tokens spell the type regclass from i, alone or
// qualified by pg_catalog, and returns the index after it.
func regclassEnd(tokens []lexer.Token, i int) (int, bool) {
	if word(at(tokens, i)) == "pg_catalog" && isOperator(at(tokens, i+1), ".") {
		i += 2
	}
	return i + 1, word(at(tokens, i)) == "regclass"
}

// sequenceArgument reports whether tokens[i] is a string constant that is
// the whole first argument of nextval, currval or setval: an opening
// parenthesis before it, behind the function's name, and a closing
// parenthesis or a comma after it.
func sequenceArgument(tokens []lexer.Token, i int) bool {
	if !isConstant(at(tokens, i)) || !isOperator(at(tokens, i-1), "(") {
		return false
	}
	if next := at(tokens, i+1); !isOperator(next, ")") && !isOperator(next, ",") {
		return false
	}
	switch word(at(tokens, i-2)) {
	case "nextval", "currval", "setval":
	default:
		return false
	}
	return !isOperator(at(tokens, i-3), ".") || word(at(tokens, i-4)) == "pg_catalog"
}

// relationName reads text as the server reads the name in a regclass
// constant: "-" and a string of digits are an OID, not a name, and a name has
// one part, schema.relation, or database.schema.relation.
func relationName(text string) (Relation, bool) {
	if text == "-" || isDigits(text) {
		return Relation{}, false
	}
	parts, ok := pgidentlist.Split(text, '.')
	if !ok {
		return Relation{}, false
	}
	switch len(parts) {
	case 1:
		return Relation{Name: parts[0]}, true
	case 2:
		return Relation{Schema: parts[0], Name: parts[1]}, true
	case 3:
		return Relation{Schema: parts[1], Name: parts[2]}, true
	default:
		return Relation{}, false
	}
}

func isDigits(text string) bool {
	return text != "" && strings.Trim(text, "0123456789") == ""
}
