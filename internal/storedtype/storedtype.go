// Package storedtype reads a column type as a dialect's server stores it: a
// name the dialect quotes at its start read back, and each name the dialect's
// rounding rules list as a synonym of another type replaced by that type
// ([descriptor.Rounding.Synonyms]), so MySQL's BOOLEAN is tinyint. A saved
// plan's statements (internal/roundingscan) and the comparison of a declared
// schema with a database (migration/schemadiff) read a declared type through
// [Of] before they ask what the conversion does to the values. It links no
// dialect's own package, so the comparison can import it.
package storedtype

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/sqlident"
)

// Of is typ, a type a column is declared with or converted to on dialect, as
// the server stores it ([Read]), read with the rounding rules
// [roundingrules.Of] answers for dialect: MySQL's BOOLEAN is tinyint, and SQL
// Server's dec(8,1) is decimal(8,1). A dialect nothing states rules for reads
// typ with only its leading quotes taken off.
//
// A saved plan's statements and the comparison of a declared schema with a
// database read the declared type of every conversion through it before the
// Conversion of internal/typechange reads the pair. It is one function rather
// than a step each caller writes, because the two must answer one conversion
// alike: a second copy agrees with the first when it is written and stops
// agreeing when the next synonym is added, and a test of either path alone
// cannot see that.
func Of(dialect, typ string) string {
	rules, _ := roundingrules.Of(dialect)
	return Read(dialect, rules, typ)
}

// leadingName is the piece token begins a type spelling with: the name it
// reads as, unquoted where the dialect's catalog holds that name
// ([catalogName]), and otherwise token as written.
func leadingName(dialect string, rules descriptor.Rounding, token lexer.Token) typePiece {
	name, ok := TokenName(dialect, token)
	if ok && !catalogName(rules, token, name) {
		name, ok = token.Value, false
	}
	return typePiece{text: cmp.Or(name, token.Value), word: ok}
}

// catalogName reports whether name, read from token, may stand for a type of
// the dialect's: token is not quoted, the rules list no catalog names, or name
// is one of them ([descriptor.Rounding.CatalogNames]). On PostgreSQL a quoted
// "float" names the user's type, since the catalog calls the built-in float8.
func catalogName(rules descriptor.Rounding, token lexer.Token, name string) bool {
	quoted := token.Value != "" && strings.ContainsRune("\"`[", rune(token.Value[0]))
	return !quoted || len(rules.CatalogNames) == 0 || slices.Contains(rules.CatalogNames, name)
}

// Read is typ, a type a column is declared with or converted to on dialect,
// as the server stores it, read with rules. A name the dialect quotes at its
// start is read back, `[decimal](8, 1)` as decimal(8, 1), and each name the
// rules list as a synonym of another ([descriptor.Rounding.Synonyms]) where a
// type's name stands is replaced by that other, DEC(8,1) as decimal(8,1). A
// type's name stands at the start, and after an opening parenthesis or a
// comma, except that inside parentheses a word followed by another word, which
// is not one synonym with it, names a ClickHouse tuple element, and the type
// follows it.
func Read(dialect string, rules descriptor.Rounding, typ string) string {
	var pieces []typePiece
	lex := lexer.NewLexerWithOptions(strings.TrimSpace(typ), dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
			pieces = append(pieces, typePiece{text: " ", space: true})
		case len(pieces) == 0:
			pieces = append(pieces, leadingName(dialect, rules, token))
		default:
			_, quoted := TokenName(dialect, token)
			word := unquotedWord(token)
			pieces = append(pieces, typePiece{text: token.Value, word: word, name: quoted && !word})
		}
	}
	var b strings.Builder
	nameStands, depth := true, 0
	for i := 0; i < len(pieces); i++ {
		piece := pieces[i]
		switch {
		case piece.space:
			b.WriteString(piece.text)
			continue
		case nameStands && piece.word:
			// Inside parentheses a run of words followed by another word
			// begins with a tuple element's name, not with a type.
			if synonym, last, ok := synonymAt(rules.Synonyms, pieces, i); ok && (depth == 0 || !nextIsWord(pieces, last)) {
				b.WriteString(synonym)
				i, nameStands = last, false
				continue
			}
			b.WriteString(piece.text)
			nameStands = depth > 0 && nextIsWord(pieces, i)
			continue
		case nameStands && piece.name && depth > 0:
			b.WriteString(piece.text)
			continue
		}
		b.WriteString(piece.text)
		switch piece.text {
		case "(":
			depth++
		case ")":
			depth--
		}
		nameStands = piece.text == "(" || piece.text == ","
	}
	return strings.TrimSpace(b.String())
}

// typePiece is one token of a type spelling: a space, an unquoted word, a
// quoted name, or anything else.
type typePiece struct {
	text              string
	space, word, name bool
}

// synonymAt reads the longest run of words from pieces[i] on that synonyms
// lists, and returns the type it names and the index of its last word.
func synonymAt(synonyms map[string]string, pieces []typePiece, i int) (string, int, bool) {
	var words []int
	for j := i; j < len(pieces) && len(words) < maxSynonymWords; j++ {
		if pieces[j].space {
			continue
		}
		if !pieces[j].word {
			break
		}
		words = append(words, j)
	}
	for k := len(words); k > 0; k-- {
		var key []string
		for _, j := range words[:k] {
			key = append(key, strings.ToLower(pieces[j].text))
		}
		if synonym, ok := synonyms[strings.Join(key, " ")]; ok {
			return synonym, words[k-1], true
		}
	}
	return "", i, false
}

// maxSynonymWords is the most words a synonym spans, as ClickHouse's NATIONAL
// CHARACTER LARGE OBJECT does.
const maxSynonymWords = 4

// nextIsWord reports whether the piece after pieces[i], past spaces, is a word
// or a quoted name.
func nextIsWord(pieces []typePiece, i int) bool {
	for j := i + 1; j < len(pieces); j++ {
		if !pieces[j].space {
			return pieces[j].word || pieces[j].name
		}
	}
	return false
}

// TokenName is the name token stands for: a word as written, or a name
// quoted with double quotes, backquotes or brackets read back. A single-quoted
// literal, an operator and a comment are not names, and neither is a quoted
// name that does not close.
func TokenName(dialect string, token lexer.Token) (string, bool) {
	value := token.Value
	isName := token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString && strings.HasPrefix(value, `"`)
	if !isName || value == "" {
		return "", false
	}
	if name, ok := sqlident.ReadName(dialect, value); ok {
		return name, true
	}
	var closing string
	switch value[0] {
	case '"', '`':
		closing = value[:1]
	case '[':
		closing = "]"
	default:
		return value, true
	}
	if len(value) < 2 || !strings.HasSuffix(value, closing) {
		return "", false
	}
	return strings.ReplaceAll(value[1:len(value)-1], closing+closing, closing), true
}

// unquotedWord reports a word written without quotes, which a keyword and a
// type's name are.
func unquotedWord(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier && token.Value != "" && !strings.ContainsAny(token.Value[:1], "\"`[")
}
