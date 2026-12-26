package pgtypename

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// catalogSpellings are the words format_type prints for the catalog names it
// does not print themselves.
var catalogSpellings = map[string]string{
	"bool": "boolean", "char": `"char"`, "float4": "real", "float8": "double precision",
	"int2": "smallint", "int4": "integer", "int8": "bigint", "varbit": "bit varying", "varchar": "character varying",
	"time": "time without time zone", "timetz": "time with time zone",
	"timestamp": "timestamp without time zone", "timestamptz": "timestamp with time zone",
}

// Format is the spelling format_type gives the type a spelling names, with the
// modifiers the server fills in: numeric(10,0) for numeric(10), character(1)
// for char, real for float(20) and timestamp(3) with time zone for
// timestamptz(3). Array bounds are left out, since the server keeps none. A
// user-defined type keeps the schema the spelling names or does not name.
//
// The table was measured on PostgreSQL 16.16 by creating a domain over
// each spelling and reading format_type of its base type.
func Format(spelling string) string { return formatter{}.format(spelling) }

// WithoutModifier is [Format] for a place that keeps the type and not its
// modifier, as the subtype of a range type and the argument of a routine do:
// numeric for numeric(10,2) and character for char(3).
func WithoutModifier(spelling string) string { return formatter{bare: true}.format(spelling) }

// formatter spells a type as format_type does, and without its modifier where
// bare is set.
type formatter struct{ bare bool }

func (f formatter) format(spelling string) string {
	formatCatalogType := formatCatalogType
	if f.bare {
		formatCatalogType = unmodifiedCatalogType
	}
	if ref, ok := Parse(spelling); ok && (ref.Quoted || ref.Schema != "" || !BuiltIn(spelling)) {
		name := ref.Name
		if (ref.Schema != "" && ref.Schema != "pg_catalog") || !slices.Contains(catalogNames, name) {
			if f.bare {
				ref.Modifier = ""
			}
			return ref.String()
		}
		return formatCatalogType(name, ref.Modifier) + arrayOf(ref.Array).marker()
	}
	words, modifier, array := splitWords(spelling)
	if name, ok := serialNames[words]; ok {
		return formatCatalogType(name, "") + arrayOf(array).marker()
	}
	if name, ok := grammarNames[words]; ok {
		name, modifier = impliedModifier(words, name, modifier)
		return formatCatalogType(name, modifier) + arrayOf(array).marker()
	}
	if slices.Contains(catalogNames, words) {
		return formatCatalogType(words, modifier) + arrayOf(array).marker()
	}
	// An interval that keeps some of its fields, and text that is no type.
	if f.bare {
		words, _, _ = strings.Cut(words, " ")
		modifier = ""
	}
	return words + modifier + arrayOf(array).marker()
}

// Same reports whether a declared type is the type the catalog reports as
// held, which format_type spelled. defaultSchema is the schema of a held type
// whose spelling names none; when it is empty that schema is unknown, and the
// name alone decides. A declared name without a schema is left to the search
// path, so it matches a held type of that name in any schema.
func Same(declared, held, defaultSchema string) bool {
	return sameFormatted(Format(declared), Format(held), defaultSchema)
}

// SameWithoutModifier is [Same] for two types a modifier is no part of; see
// [WithoutModifier].
func SameWithoutModifier(declared, held, defaultSchema string) bool {
	return sameFormatted(WithoutModifier(declared), WithoutModifier(held), defaultSchema)
}

func sameFormatted(declared, held, defaultSchema string) bool {
	if declared == held {
		return true
	}
	wanted, declaredByUser := userType(declared)
	present, heldByUser := userType(held)
	if !declaredByUser || !heldByUser {
		return false
	}
	if present.Schema == "" {
		present.Schema = cmp.Or(defaultSchema, wanted.Schema)
	}
	if wanted.Schema == "" {
		wanted.Schema = present.Schema
	}
	return wanted == present
}

// userType reads formatted, a spelling [Format] wrote, as the name of a type
// somebody created, and answers false for one of PostgreSQL's own.
func userType(formatted string) (Ref, bool) {
	ref, ok := Parse(formatted)
	return ref, ok && (ref.Schema != "" || !BuiltIn(formatted))
}

// impliedModifier is the catalog name and the modifier the server stores for a
// type the grammar reads from words, where the author left part of it out or
// wrote it in a form of its own.
func impliedModifier(words, name, modifier string) (stored, storedModifier string) {
	switch {
	case words == "float":
		digits, err := strconv.Atoi(strings.Trim(modifier, "()"))
		if err == nil && digits <= 24 {
			return "float4", ""
		}
		return name, ""
	case (name == "bpchar" || name == "bit") && modifier == "":
		return name, "(1)"
	case name == "numeric" && modifier != "" && !strings.Contains(modifier, ","):
		return name, strings.TrimSuffix(modifier, ")") + ",0)"
	default:
		return name, modifier
	}
}

// formatCatalogType is format_type for the type the catalog calls name, with
// its modifier.
func formatCatalogType(name, modifier string) string {
	// Without a modifier the catalog's bpchar holds text of any length, which
	// character does not say.
	if name == "bpchar" && modifier != "" {
		return "character" + modifier
	}
	spelled, ok := catalogSpellings[name]
	if !ok {
		return name + modifier
	}
	if first, rest, zoned := strings.Cut(spelled, " "); zoned && strings.HasSuffix(rest, "time zone") {
		return first + modifier + " " + rest
	}
	return spelled + modifier
}

// unmodifiedCatalogType is format_type for the type the catalog calls name
// where the modifier is dropped. The catalog's bpchar is then character: only a
// type that is known to have no modifier prints as bpchar.
func unmodifiedCatalogType(name, _ string) string {
	if name == "bpchar" {
		return "character"
	}
	return formatCatalogType(name, "")
}

// arrayOf says whether a type is an array of the type it is spelled after.
type arrayOf bool

func (a arrayOf) marker() string {
	if a {
		return "[]"
	}
	return ""
}

// splitWords reads a type spelled in unquoted words: the words in lower case,
// one space between them, the modifier list wherever it stands, and whether an
// array marker follows. Any other text is returned as its words.
func splitWords(spelling string) (words, modifier string, array bool) {
	reader := reader{scan: lexer.NewLexerWithOptions(spelling, dialectlexer.Options("postgres"))}
	reader.next()
	var read []string
	for ok := true; ok && reader.token.Type != lexer.TokenEOF; {
		switch {
		case reader.at("(") && modifier == "":
			modifier, ok = reader.modifier()
		case reader.at("[") || strings.EqualFold(reader.token.Value, "array"):
			array, ok = reader.array()
			ok = ok && reader.token.Type == lexer.TokenEOF
		case reader.token.Type == lexer.TokenIdentifier:
			read = append(read, identifier.ComparisonASCIIInsensitive.IdentityKey(reader.token.Value))
			reader.next()
		default:
			ok = false
		}
		if !ok {
			return strings.ToLower(strings.TrimSpace(spelling)), "", false
		}
	}
	return strings.Join(read, " "), modifier, array
}
