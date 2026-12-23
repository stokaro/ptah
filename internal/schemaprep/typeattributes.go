package schemaprep

import (
	"slices"
	"strings"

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
// AUTO_INCREMENT and SQL Server's IDENTITY set [schemamodel.Field.AutoInc],
// GENERATED ... AS IDENTITY the identity generation, NOT NULL and NULL the
// nullability, and COLLATE the collation of a field that names none. Reading
// stops at the first attribute that is none of these, such as DEFAULT, and
// what follows is not compared, nor is a CHARACTER SET. The overrides of the
// field are left out of the answer: they are applied already, and applying the
// type again would bring its attributes back.
//
// The answer is for comparing only. What a plan writes is the declared text.
func WithTypeAttributes(field schemamodel.Field, dialect string) schemamodel.Field {
	words := typeWords(field.Type, dialect)
	start := attributesStart(words)
	if start < 0 {
		return field
	}
	text := field.Type
	field.Type = strings.TrimSpace(text[:words[start].Start])
	field.Overrides = nil
	for rest := words[start:]; len(rest) > 0; {
		length := takeTypeAttribute(&field, text, rest)
		if length == 0 {
			break
		}
		rest = rest[length:]
	}
	return field
}

// typeWords returns the tokens of a type text outside any parentheses. A text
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

// attributeWords start a column attribute behind a type, on any target.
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

// takeTypeAttribute writes the attribute words start with on field, and
// answers how many words it took, 0 for one it does not read. text is the
// type text the words were read from.
func takeTypeAttribute(field *schemamodel.Field, text string, words []lexer.Token) int {
	switch {
	case startsWith(words, "AUTO_INCREMENT"), startsWith(words, "AUTOINCREMENT"), startsWith(words, "IDENTITY"):
		field.AutoInc = true
		return 1
	case startsWith(words, "GENERATED", "ALWAYS", "AS", "IDENTITY"):
		field.IdentityGeneration = "ALWAYS"
		return 4
	case startsWith(words, "GENERATED", "BY", "DEFAULT", "AS", "IDENTITY"):
		field.IdentityGeneration = "BY DEFAULT"
		return 5
	case startsWith(words, "NOT", "NULL"):
		field.Nullable = false
		return 2
	case startsWith(words, "NULL"):
		field.Nullable = true
		return 1
	case startsWith(words, "CHARACTER", "SET") && len(words) > 2:
		return 3
	case startsWith(words, "CHARSET") && len(words) > 1:
		return 2
	case startsWith(words, "COLLATE") && len(words) > 1:
		end := 1
		for end+2 < len(words) && words[end+1].MatchOperatorValue(".") {
			end += 2
		}
		if field.Collate == "" {
			field.Collate = text[words[1].Start:words[end].End]
		}
		return end + 1
	default:
		return 0
	}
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
