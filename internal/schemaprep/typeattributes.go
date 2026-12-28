package schemaprep

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlcharset"
	"ptah.run/internal/normalize"
)

// ComparedFields returns fields the way the catalog of dialect reports the
// columns they build: with the values each one overrides for dialect
// ([FieldsWithOverrides]), and with the attributes a type text carries apart
// from the type ([WithTypeAttributes]).
//
// aliases and defaults are the character set aliases and the default collations
// a read of the server reports, as [catalog.Database] holds them. A nil aliases
// selects those of the dialect's descriptor. Without defaults a CHARACTER SET
// stays in its type.
func ComparedFields(fields []schemamodel.Field, dialect string, aliases, defaults map[string]string) []schemamodel.Field {
	described := describe(dialect)
	names := described.collationNames
	if aliases != nil {
		names.CharsetAliases = aliases
	}
	collationOf := func(charset, collation string) string {
		return CharsetCollation(charset, collation, names, defaults)
	}
	compared := slices.Clone(FieldsWithOverrides(fields, dialect))
	for i, field := range compared {
		compared[i] = WithTypeAttributes(field, dialect, described.typeAttributes, collationOf)
	}
	return compared
}

// WithTypeAttributes returns field with the column attributes its type text
// carries moved out of the type, as a field that declares each of them in an
// attribute of its own. A field whose type carries none is returned as it is.
//
// The renderer writes a declared type as it stands, and MySQL reads
// `platform.mysql.type="INT AUTO_INCREMENT"` as a type and an attribute. The
// catalog reports the two apart, so compared as one word the type differs from
// the column it built on every run, and a plan modifies the column each time. A
// change of the column is planned from the answer too: planned from the type
// text, a changed identity reads as one the declaration does not have, and the
// plan drops it.
//
// attributes says which attributes the engine has ([descriptor.TypeAttributes]).
// AUTO_INCREMENT and IDENTITY set [schemamodel.Field.AutoInc] and NOT NULL,
// which the server gives such a column, GENERATED ... AS IDENTITY the identity
// generation and its options, NOT NULL and NULL the nullability, and COLLATE the
// collation of a field that names none. A CHARACTER SET is a collation too:
// collationOf answers the one a column of that character set has, declared with
// collation or with none where that is empty, and "" where it cannot tell.
//
// A type is read apart only as a whole. With one word behind it that is none of
// these, such as DEFAULT or CHECK, the field is returned as it is: what is left
// unread would read as an attribute the declaration takes away, and a plan
// would drop the default or the check the type text asks for.
//
// The overrides of a field read apart are left out of the answer: they are
// applied already, and applying the type again would bring its attributes back.
// The type is the one the whole text builds. A target replaces a name that
// stands alone, as MySQL's SERIAL becomes INT and SQL Server's TEXT becomes
// NVARCHAR(MAX), and writes the same name with an attribute behind it as it
// stands, so such a type is marked as declared text. A name with arguments is
// replaced either way, as SQL Server's VARCHAR(20) becomes NVARCHAR(20).
//
// The SERIAL of an engine that has the word itself is a type and three
// attributes too ([descriptor.TypeAttributes.Serial]).
func WithTypeAttributes(
	field schemamodel.Field,
	dialect string,
	attributes descriptor.TypeAttributes,
	collationOf func(charset, collation string) string,
) schemamodel.Field {
	if writesTypeAlone(field, dialect) {
		return field
	}
	words := typeWords(field.Type, dialect)
	start := attributesStart(words)
	if start < 0 {
		if SerialWritesAutoIncrement(field, dialect) {
			return field
		}
		return withServerSerial(field, attributes)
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
	// The binary character set changes the stored type. A binary
	// column has no collation for the catalog to report.
	if strings.EqualFold(charset, "binary") && read.Collate == "" {
		if binary, ok := mysqlcharset.BinaryType(read.Type); ok {
			read.Type, charset = binary, ""
		}
	}
	if charset != "" {
		read.Collate = collationOf(charset, read.Collate)
		if read.Collate == "" {
			return field
		}
	}
	if !strings.Contains(read.Type, "(") {
		read.TypeIsDeclaredText = true
	}
	return withServerSerial(read, attributes)
}

// withServerSerial returns field as the column the engine's own SERIAL builds,
// and field as it is where it declares another type or the engine has none. A
// primary key column takes no UNIQUE key beside its PRIMARY KEY: MySQL would hold
// two keys of one column, and MariaDB builds the one.
func withServerSerial(field schemamodel.Field, attributes descriptor.TypeAttributes) schemamodel.Field {
	if attributes.Serial == "" || !strings.EqualFold(strings.TrimSpace(field.Type), "SERIAL") {
		return field
	}
	field.Type, field.TypeIsDeclaredText, field.Overrides = attributes.Serial, true, nil
	field.AutoInc, field.Unique, field.Nullable = true, !field.Primary, false
	return field
}

// writesTypeAlone reports whether the renderer writes field's type as another
// one and drops what the text says behind it, as SQLite's does with the
// VARCHAR(20) CHARACTER SET utf8mb4 of a declaration shared with MySQL: the
// column is a plain TEXT. The attributes of a type named for the engine are
// kept ([withWrittenAttributes]).
func writesTypeAlone(field schemamodel.Field, dialect string) bool {
	return describe(dialect).typeAffinity && WrittenSQLiteType(field) != field.Type
}

// WrittenSQLiteType is the type SQLite's renderer writes for a field, which is
// the side of a comparison the affinity is taken from.
//
// A type the catalog stored verbatim is written as it stands; anything else
// goes through the canonical spelling. A type written as raw SQL counts as
// verbatim, for the reason the SQLite renderer gives: a document carries a
// catalog's type as `sql("BOOLEAN")`, and a comparison that did not read it so
// would ask about a type the renderer is not going to write.
func WrittenSQLiteType(field schemamodel.Field) string {
	if field.TypeIsDeclaredText || field.TypeRawSQL {
		return field.Type
	}
	return normalize.SQLiteColumnType(field.Type)
}

// withWrittenAttributes returns a type named for dialect so that the renderer
// writes all of it. SQLite's renderer writes VARCHAR(20) COLLATE NOCASE as TEXT
// alone, and TEXT COLLATE NOCASE as it stands.
func withWrittenAttributes(typeText, dialect string) string {
	if !describe(dialect).typeAffinity {
		return typeText
	}
	behind := behindArguments(typeText, dialect)
	written := normalize.SQLiteColumnType(typeText)
	if behind == "" || written == typeText {
		return typeText
	}
	return strings.ToUpper(written) + " " + behind
}

// behindArguments returns what a type text says behind the argument list of the
// type, such as the NOT NULL of VARCHAR(20) NOT NULL, and "" for a type with no
// arguments or with nothing behind them.
func behindArguments(typeText, dialect string) string {
	depth := 0
	scan := lexer.NewLexerWithOptions(typeText, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")") && depth == 1:
			return strings.TrimSpace(typeText[token.End:])
		case token.MatchOperatorValue(")"):
			depth--
		}
	}
	return ""
}

// CharsetCollation is the collation a column declared with charset has: the
// character set's default where collation is empty, and collation otherwise, with
// the character set in front of a name that leaves it out, as MariaDB's
// uca1400_ai_ci does. defaults are the default collations of the character sets
// the server has, keyed as [catalog.Database.CharsetDefaultCollations] is. The
// answer is empty for a character set they do not name, and for a collation of
// another character set, which the server refuses beside charset.
func CharsetCollation(charset, collation string, names descriptor.CollationNames, defaults map[string]string) string {
	stored := storedCharset(charset, names)
	byDefault, known := defaults[stored]
	if !known || collation == "" {
		return byDefault
	}
	prefix, _, _ := strings.Cut(collation, "_")
	switch _, named := defaults[storedCharset(prefix, names)]; {
	case !named:
		return stored + "_" + collation
	case storedCharset(prefix, names) != stored:
		return ""
	default:
		return collation
	}
}

// storedCharset is the name the server stores charset under, in lower case.
func storedCharset(charset string, names descriptor.CollationNames) string {
	charset = strings.ToLower(charset)
	if stored, aliased := names.CharsetAliases[charset]; aliased {
		return stored
	}
	return charset
}

// typeWord is a word of a type text outside any parentheses.
type typeWord struct {
	lexer.Token
	// arguments is the text between the parentheses that follow the word.
	arguments string
}

// typeWords returns the words of a type text outside any parentheses. A text
// of one word has no attributes and answers nil.
func typeWords(typeText, dialect string) []typeWord {
	if !strings.ContainsAny(strings.TrimSpace(typeText), " \t\r\n") {
		return nil
	}
	var words []typeWord
	depth, opened := 0, 0
	scan := lexer.NewLexerWithOptions(typeText, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
		case token.MatchOperatorValue("("):
			if depth == 0 {
				opened = token.End
			}
			depth++
		case token.MatchOperatorValue(")"):
			depth--
			if depth == 0 && len(words) > 0 {
				words[len(words)-1].arguments = strings.TrimSpace(typeText[opened:token.Start])
			}
		case depth == 0:
			words = append(words, typeWord{Token: token})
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
func attributesStart(words []typeWord) int {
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
	field *schemamodel.Field, charset *string, text string, words []typeWord, attributes descriptor.TypeAttributes,
) int {
	switch {
	case attributes.AutoIncrement && startsWith(words, "AUTO_INCREMENT"), attributes.Identity && startsWith(words, "IDENTITY"):
		field.AutoInc, field.Nullable = true, false
		seed, increment, _ := strings.Cut(words[0].arguments, ",")
		field.IdentityStart, field.IdentityIncrement = strings.TrimSpace(seed), strings.TrimSpace(increment)
		return 1
	case attributes.GeneratedIdentity && startsWith(words, "GENERATED", "ALWAYS", "AS", "IDENTITY"):
		field.IdentityGeneration, field.IdentityOptions = "ALWAYS", words[3].arguments
		return 4
	case attributes.GeneratedIdentity && startsWith(words, "GENERATED", "BY", "DEFAULT", "AS", "IDENTITY"):
		field.IdentityGeneration, field.IdentityOptions = "BY DEFAULT", words[4].arguments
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
// without the quotes MySQL takes around it, and answers how many words the
// clause takes, 0 where it names none.
func takeCharacterSet(charset *string, text string, words []typeWord) int {
	name := 1
	if startsWith(words, "CHARACTER", "SET") {
		name = 2
	}
	if name >= len(words) {
		return 0
	}
	*charset = strings.Trim(text[words[name].Start:words[name].End], "'\"`")
	return name + 1
}

// takeCollation writes the name behind COLLATE, qualified or not, on a field
// that declares no collation, without the quotes of a string, and answers how
// many words the clause takes, 0 where it names none.
func takeCollation(field *schemamodel.Field, text string, words []typeWord) int {
	if len(words) < 2 {
		return 0
	}
	end := 1
	for end+2 < len(words) && words[end+1].MatchOperatorValue(".") {
		end += 2
	}
	if field.Collate == "" {
		field.Collate = strings.Trim(text[words[1].Start:words[end].End], "'`")
		if words[1].Type == lexer.TokenString {
			field.Collate = strings.Trim(field.Collate, `"`)
		}
	}
	return end + 1
}

// startsWith reports whether words start with the given names, each compared
// ignoring ASCII case.
func startsWith(words []typeWord, names ...string) bool {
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
