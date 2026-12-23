package schemaprep

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// WithTypeAttributes returns field with the column attributes its type text
// carries moved out of the type, so a comparison reads the type and each
// attribute as a catalog reports them. A field whose type carries none is
// returned as it is.
//
// The renderer writes a declared type as it stands, and MySQL reads
// `platform.mysql.type="INT AUTO_INCREMENT"` as a type and an attribute. The
// catalog reports the two apart, so compared as one word the type differs from
// the column it built on every run, and a plan modifies the column each time.
//
// attributes says which attributes the engine has ([descriptor.TypeAttributes]).
// AUTO_INCREMENT and IDENTITY set [schemamodel.Field.AutoInc], GENERATED ... AS
// IDENTITY the identity generation, NOT NULL and NULL the nullability, and
// COLLATE the collation of a field that names none. A CHARACTER SET without a
// COLLATE gives the column a collation too: collationOf answers which one the
// column is compared with, and "" where the caller cannot tell.
//
// A type is read apart only as a whole. With one word behind it that is none of
// these, such as DEFAULT or CHECK, the field is returned as it is: what is left
// unread would read as an attribute the declaration takes away, and a plan
// would drop the default or the check the type text asks for.
//
// The overrides of a field read apart are left out of the answer: they are
// applied already, and applying the type again would bring its attributes back.
// The answer is for comparing only. What a plan writes is the declared text.
func WithTypeAttributes(
	field schemamodel.Field,
	dialect string,
	attributes descriptor.TypeAttributes,
	collationOf func(charset string) string,
) schemamodel.Field {
	words := typeWords(field.Type, dialect)
	start := attributesStart(words)
	if start < 0 {
		return field
	}
	read := field
	read.Type = strings.TrimSpace(field.Type[:words[start].Start])
	read.Overrides = nil
	charset := ""
	for rest := words[start:]; len(rest) > 0; {
		length := takeTypeAttribute(&read, &charset, field.Type, rest, attributes)
		if length == 0 {
			return field
		}
		rest = rest[length:]
	}
	if charset != "" && read.Collate == "" {
		read.Collate = collationOf(charset)
		if read.Collate == "" {
			return field
		}
	}
	return read
}

// typeWords returns the tokens of a type text outside any parentheses, so the
// seed of an IDENTITY and the options of a sequence are left out. A text
// of one word has no attributes and answers nil.
func typeWords(typeText, dialect string) []lexer.Token {
	if !strings.ContainsAny(strings.TrimSpace(typeText), " \t\r\n") {
		return nil
	}
	var words []lexer.Token
	depth := 0
	scan := lexer.NewLexerWithOptions(typeText, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0:
			words = append(words, token)
		}
	}
	return words
}

// attributeWords start a column attribute behind a type, on any target, those
// [takeTypeAttribute] does not read included.
var attributeWords = []string{
	"AUTO_INCREMENT", "AUTOINCREMENT", "IDENTITY", "GENERATED", "NOT", "NULL", "COLLATE", "CHARSET",
	"DEFAULT", "COMMENT", "PRIMARY", "UNIQUE", "CHECK", "REFERENCES", "CONSTRAINT", "ON",
}

// attributesStart answers where the attributes of a type start in words, and
// -1 where it carries none. The first word is the type's name whatever it
// spells, and so is a word behind a dot.
func attributesStart(words []lexer.Token) int {
	for i := 1; i < len(words); i++ {
		if words[i-1].MatchOperatorValue(".") {
			continue
		}
		if slices.ContainsFunc(attributeWords, words[i].MatchIdentifierValue) || startsWith(words[i:], "CHARACTER", "SET") {
			return i
		}
	}
	return -1
}

// takeTypeAttribute writes the attribute words start with on field, or on
// charset, and answers how many words it took, 0 for one that is not in
// attributes. text is the type text the words were read from.
func takeTypeAttribute(
	field *schemamodel.Field, charset *string, text string, words []lexer.Token, attributes descriptor.TypeAttributes,
) int {
	switch {
	case attributes.AutoIncrement && startsWith(words, "AUTO_INCREMENT"), attributes.Identity && startsWith(words, "IDENTITY"):
		field.AutoInc = true
		return 1
	case attributes.GeneratedIdentity && startsWith(words, "GENERATED", "ALWAYS", "AS", "IDENTITY"):
		field.IdentityGeneration = "ALWAYS"
		return 4
	case attributes.GeneratedIdentity && startsWith(words, "GENERATED", "BY", "DEFAULT", "AS", "IDENTITY"):
		field.IdentityGeneration = "BY DEFAULT"
		return 5
	case attributes.Nullability && startsWith(words, "NOT", "NULL"):
		field.Nullable = false
		return 2
	case attributes.Nullability && startsWith(words, "NULL"):
		field.Nullable = true
		return 1
	case attributes.CharacterSet && (startsWith(words, "CHARACTER", "SET") || startsWith(words, "CHARSET")):
		return takeCharacterSet(charset, text, words)
	case attributes.Collation && startsWith(words, "COLLATE"):
		return takeCollation(field, text, words)
	default:
		return 0
	}
}

// takeCharacterSet writes the name behind CHARACTER SET or CHARSET on charset,
// and answers how many words the clause takes, 0 where it names none.
func takeCharacterSet(charset *string, text string, words []lexer.Token) int {
	name := 1
	if startsWith(words, "CHARACTER", "SET") {
		name = 2
	}
	if name >= len(words) {
		return 0
	}
	*charset = text[words[name].Start:words[name].End]
	return name + 1
}

// takeCollation writes the name behind COLLATE, qualified or not, on a field
// that declares no collation, and answers how many words the clause takes, 0
// where it names none.
func takeCollation(field *schemamodel.Field, text string, words []lexer.Token) int {
	if len(words) < 2 {
		return 0
	}
	end := 1
	for end+2 < len(words) && words[end+1].MatchOperatorValue(".") {
		end += 2
	}
	if field.Collate == "" {
		field.Collate = text[words[1].Start:words[end].End]
	}
	return end + 1
}

// startsWith reports whether words start with the given names, each compared
// ignoring ASCII case.
func startsWith(words []lexer.Token, names ...string) bool {
	if len(words) < len(names) {
		return false
	}
	for i, name := range names {
		if !words[i].MatchIdentifierValue(name) {
			return false
		}
	}
	return true
}
