// Package pgtypename is the one reading and the one spelling of the name of a
// PostgreSQL type a column, an attribute or a domain has. The catalog reader,
// the schema comparison and the renderer use it, so a type keeps its schema,
// its quotes and its letter case between them.
//
// A type is a schema and a name, both as the catalog stores them. A spelling
// is SQL text: PostgreSQL reads an unquoted part in lower case and a quoted
// one as written, so "Mood" and Mood name two types.
package pgtypename

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// Ref is what a type spelling names.
type Ref struct {
	// Schema is the schema the spelling names, empty when it names none.
	Schema string
	// Name is the type's name as the catalog stores it.
	Name string
	// Quoted reports that the spelling quotes the name. A quoted name is
	// never one of the grammar's own spellings, such as float or dec.
	Quoted bool
	// Modifier is the modifier list with its parentheses and without white
	// space, such as (384), and empty when the spelling has none.
	Modifier string
	// Array reports array markers. PostgreSQL stores neither their number nor
	// their bounds, so mood[], mood[3] and mood[][] are one type.
	Array bool
}

// String is the spelling PostgreSQL reads as r.
func (r Ref) String() string {
	return Spell(r.Schema, r.Name) + r.Modifier + arrayOf(r.Array).marker()
}

// QuotedString is [Ref.String] with every part of the name in quotes, as a
// catalog prints the type of an enum column.
func (r Ref) QuotedString() string {
	spelling := quoted(r.Name) + r.Modifier
	if r.Schema != "" {
		spelling = quoted(r.Schema) + "." + spelling
	}
	return spelling + arrayOf(r.Array).marker()
}

// Spell is the SQL text that names the type name in schema, each part quoted
// where PostgreSQL would otherwise read another name: a part that is not a
// plain lower-case word, and a word the grammar keeps for itself. A blank
// schema leaves the type to the search path.
func Spell(schema, name string) string {
	if schema == "" {
		return part(name)
	}
	return part(schema) + "." + part(name)
}

func part(name string) string {
	if plain(name) && !slices.Contains(quotedWords, name) {
		return name
	}
	return quoted(name)
}

func quoted(name string) string { return sqlident.Quote("postgres", name) }

// plain reports a name PostgreSQL reads back from its unquoted spelling.
func plain(name string) bool {
	for i := range len(name) {
		character := name[i]
		letter := character >= 'a' && character <= 'z' || character == '_'
		if !letter && (i == 0 || (character < '0' || character > '9') && character != '$') {
			return false
		}
	}
	return name != ""
}

// Parse reads a spelling of one or two name parts, a modifier list and array
// markers. It answers false for any other text, among it the built-in types
// whose names are several words, such as character varying(10) and
// timestamp(3) with time zone: no user-defined type is spelled that way.
func Parse(spelling string) (Ref, bool) {
	ref, _, ok := parse(spelling)
	return ref, ok
}

// Folded is spelling, SQL text, with an unquoted name of a created type in the
// lower case PostgreSQL reads it in: mood for Mood, and "Mood" as it is. A
// built-in type and text that names no type stay as written. Without it the
// text Mood reads like the name of a type declared as "Mood", as an annotation
// writes that name; see [Declared.Find]. The extra built-ins are the unqualified
// names a member of the PostgreSQL family adds to PostgreSQL's own.
func Folded(spelling string, extraBuiltIns ...string) string {
	ref, suffix, ok := parse(spelling)
	if !ok || BuiltIn(spelling) || strings.Contains(spelling, `"`) {
		return spelling
	}
	if ref.Schema == "" && slices.Contains(extraBuiltIns, ref.Name) {
		return spelling
	}
	name := strings.TrimSuffix(strings.TrimSpace(spelling), suffix)
	return identifier.ComparisonASCIIInsensitive.IdentityKey(name) + suffix
}

// parse is [Parse] with the text that follows the name: the modifier list and
// the array markers, as written.
func parse(spelling string) (ref Ref, suffix string, ok bool) {
	reader := reader{scan: lexer.NewLexerWithOptions(spelling, dialectlexer.Options("postgres"))}
	reader.next()
	if ref, ok = reader.name(); !ok {
		return Ref{}, "", false
	}
	if reader.token.Type != lexer.TokenEOF {
		suffix = strings.TrimSpace(spelling[reader.token.Start:])
	}
	if reader.at("(") {
		if ref.Modifier, ok = reader.modifier(); !ok {
			return Ref{}, "", false
		}
	}
	if ref.Array, ok = reader.array(); !ok || reader.token.Type != lexer.TokenEOF {
		return Ref{}, "", false
	}
	return ref, suffix, true
}

// reader reads the tokens of a type spelling, without white space and comments.
type reader struct {
	scan  *lexer.Lexer
	token lexer.Token
}

func (r *reader) next() {
	r.token = r.scan.NextToken()
	for r.token.Type == lexer.TokenWhitespace || r.token.Type == lexer.TokenComment {
		r.token = r.scan.NextToken()
	}
}

func (r *reader) at(symbol string) bool {
	return r.token.Type != lexer.TokenString && r.token.Value == symbol
}

// name reads one or two name parts separated by a dot.
func (r *reader) name() (Ref, bool) {
	name, quoted, ok := r.part()
	if !ok || !r.at(".") {
		return Ref{Name: name, Quoted: quoted}, ok
	}
	r.next()
	ref := Ref{Schema: name}
	ref.Name, ref.Quoted, ok = r.part()
	return ref, ok
}

// part reads one name part, folding an unquoted one as PostgreSQL does.
func (r *reader) part() (name string, quoted, ok bool) {
	switch {
	case r.token.Type == lexer.TokenIdentifier:
		name = identifier.ComparisonASCIIInsensitive.IdentityKey(r.token.Value)
	case r.token.Type == lexer.TokenString && len(r.token.Value) > 2 &&
		strings.HasPrefix(r.token.Value, `"`) && strings.HasSuffix(r.token.Value, `"`):
		name, quoted = sqlident.UnquoteDoubleQuoted(r.token.Value), true
	default:
		return "", false, false
	}
	r.next()
	return name, quoted, true
}

// modifier reads a parenthesized modifier list.
func (r *reader) modifier() (string, bool) {
	var text strings.Builder
	for depth := 0; r.token.Type != lexer.TokenEOF; {
		switch {
		case r.at("("):
			depth++
		case r.at(")"):
			depth--
		}
		text.WriteString(r.token.Value)
		r.next()
		if depth == 0 {
			return text.String(), true
		}
	}
	return "", false
}

// array reads the array markers a spelling ends with: brackets with or without
// a bound, and the word ARRAY.
func (r *reader) array() (found, ok bool) {
	if r.token.Type == lexer.TokenIdentifier && strings.EqualFold(r.token.Value, "array") {
		found = true
		r.next()
	}
	for r.at("[") {
		found = true
		r.next()
		for !r.at("]") {
			if r.token.Type == lexer.TokenEOF || !digits(r.token.Value) {
				return false, false
			}
			r.next()
		}
		r.next()
	}
	return found, true
}

func digits(text string) bool {
	return text != "" && strings.Trim(text, "0123456789") == ""
}

// quotedWords are the lower-case words PostgreSQL does not read as the name of
// a type or of a schema: every keyword pg_get_keywords reports outside the
// unreserved category, on PostgreSQL 14 to 18. quote_ident quotes the same
// words.
var quotedWords = strings.Fields(`
	all analyse analyze and any array as asc asymmetric authorization between
	bigint binary bit boolean both case cast char character check coalesce
	collate collation column concurrently constraint create cross
	current_catalog current_date current_role current_schema current_time
	current_timestamp current_user dec decimal default deferrable desc distinct
	do else end except exists extract false fetch float for foreign freeze from
	full grant greatest group grouping having ilike in initially inner inout int
	integer intersect interval into is isnull join json json_array json_arrayagg
	json_exists json_object json_objectagg json_query json_scalar json_serialize
	json_table json_value lateral leading least left like limit localtime
	localtimestamp merge_action national natural nchar none normalize not
	notnull null nullif numeric offset on only or order out outer overlaps
	overlay placing position precision primary real references returning right
	row select session_user setof similar smallint some substring symmetric
	system_user table tablesample then time timestamp to trailing treat trim
	true union unique user using values varchar variadic verbose when where
	window with xmlattributes xmlconcat xmlelement xmlexists xmlforest
	xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable`)

// QuotedWords returns the words [Spell] quotes although they are plain
// lower-case names, for the control that compares them with a server.
func QuotedWords() []string { return slices.Clone(quotedWords) }
