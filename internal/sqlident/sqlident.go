// Package sqlident quotes SQL identifiers (schema, table, and column names) for
// a given SQL dialect. It centralizes the per-dialect quote style and the
// standard "double the quote character" escaping so that identifiers taken from
// catalog metadata, annotations, or any other untrusted-shaped string cannot
// terminate the quoted identifier and inject SQL. It also reads back the names
// of a dialect that writes them its own way, as YDB writes one path in YQL
// backticks, so a SQL reader asks it rather than naming the dialect itself.
package sqlident

import (
	"fmt"
	"strings"
	"sync"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/barename"
	"ptah.run/internal/tableref"
)

// spelling is how one dialect writes an identifier, read once from its
// descriptor's Quoting.
type spelling struct {
	style descriptor.QuoteStyle
	bare  descriptor.BareNames
	paths bool
	// fold is the descriptor's Identifiers.UnquotedFold: the case the engine
	// records an unquoted name in, or empty.
	fold string
	// names is what the descriptor says about a name written without
	// quotes: its Identifiers.BareChars and LetterFirst and its
	// Quoting.Keywords, the one test [Ident] and the reads of a name share.
	names barename.Rules
	// backslash is the descriptor's Lexical.IdentifierBackslashEscapes: a
	// backslash inside a quoted name escapes the character after it, so one
	// the name holds is written doubled.
	backslash bool
}

// spellings caches the spelling of each dialect name a caller has asked
// about. Quoting runs for every identifier a statement names, and a lookup
// copies the whole descriptor, so the answer is read once per name. The cache
// is safe because a registered spelling keeps the descriptor it was first
// given for the life of the process; a name no descriptor carries is not
// cached, since a later platform.Register may describe it.
var spellings sync.Map

// spellingOf returns how dialect writes an identifier: by the quoting a
// provider declared for it ([RegisterQuoting]), or by its descriptor. A
// dialect neither describes, the empty name among them, writes the SQL
// standard's spelling: double quotes, and a plain name bare only where one is
// recorded bare.
func spellingOf(dialect string) spelling {
	if written, ok := declaredSpelling(dialect); ok {
		return written
	}
	if cached, ok := spellings.Load(dialect); ok {
		if written, ok := cached.(spelling); ok {
			return written
		}
	}
	described, found := platform.Lookup(dialect)
	if !found {
		return spelling{}
	}
	written := spellingFrom(described)
	spellings.Store(dialect, written)
	return written
}

// spellingFrom reads how described writes an identifier: its Quoting, the
// Identifiers rules a bare name follows, and Lexical.IdentifierBackslashEscapes.
// A registered descriptor and one a caller holds for an engine the registry
// does not describe are read by this one function, so a name is written alike
// whichever way its dialect reached the process.
func spellingFrom(described descriptor.Dialect) spelling {
	quoting := described.Quoting
	return spelling{
		style:     quoting.Style,
		bare:      quoting.Bare,
		paths:     quoting.Paths,
		fold:      described.Identifiers.UnquotedFold,
		names:     barename.FromDescriptor(described),
		backslash: described.Lexical.IdentifierBackslashEscapes,
	}
}

// IdentWith is [Ident] for a name written by described, for a caller that
// holds the descriptor of an engine the process registry does not describe,
// such as the query builder rendering a provider's declared spelling. It reads
// the fields of described that Ident reads of a registered descriptor, so a
// described Lexical.IdentifierBackslashEscapes doubles each backslash the name
// holds here too.
func IdentWith(described descriptor.Dialect, name string) string {
	return spellingFrom(described).ident(name)
}

// Quote returns name as a safely-quoted identifier for dialect. The quote
// style is the dialect descriptor's: backticks for MySQL, MariaDB, ClickHouse
// and YDB; square brackets for SQL Server; and double quotes for the
// PostgreSQL family, SQLite, Oracle and any unrecognized dialect. Embedded
// quote characters are doubled per the SQL standard so the value cannot
// terminate the quoted identifier, except on YDB, where a backslash escapes
// them; see [sqlutil.QuoteYQLIdentifier]. Where the descriptor states that a
// backslash escapes the next character inside a quoted name
// (Lexical.IdentifierBackslashEscapes), as on ClickHouse, each backslash the
// name holds is doubled too: measured on ClickHouse 26.10, `a\tb` names a, a
// tab and b, and a name that ends in a lone backslash leaves the quote open.
// MySQL and MariaDB read a backslash in a name as itself, so it stays single
// there. The dialect is resolved through the dialect registry, so every
// documented spelling of an engine (`mssql`,
// `tsql`, `sql-server`, `sql_server`; `ch`) picks the same quote style as its
// canonical name. name itself is quoted verbatim (it is not trimmed).
func Quote(dialect, name string) string {
	return spellingOf(dialect).quote(name)
}

func (w spelling) quote(name string) string {
	if w.style == descriptor.QuoteYQL {
		return sqlutil.QuoteYQLIdentifier(name)
	}
	if w.backslash {
		name = strings.ReplaceAll(name, `\`, `\\`)
	}
	switch w.style {
	case descriptor.QuoteBacktick:
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	case descriptor.QuoteBracket:
		return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
	default:
		return quoteDouble(name)
	}
}

// quoteDouble quotes name the SQL standard's way: in double quotes, with each
// quote inside doubled.
func quoteDouble(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// Ident returns the spelling that refers to name in dialect.
//
// For every dialect but Oracle this is [Quote]: a quoted name is the same name
// in the catalog, so quoting always is both safe and unambiguous.
//
// Oracle is the exception, because there quoting CHANGES which object is named.
// An unquoted identifier folds to upper case and a quoted one does not, and
// measured on 23.26 the two coexist: `CREATE TABLE ptah_fold (...)` and
// `CREATE TABLE "ptah_fold" (...)` produce two tables, reported by user_tables
// as PTAH_FOLD and ptah_fold. So the choice has to be the SAME one everywhere a
// name is written -- in the DDL that creates a table and in the query that
// reads it. When they disagreed, the Oracle DDL renderer wrote `ora_posts` and
// the query builder wrote `"ora_posts"`, which is a table nobody created.
//
// See the Oracle renderer's escapeIdentifier for why bare is the side both
// chose: a CHECK or a generated expression is author text this repository does
// not rewrite, and only the bare form agrees with it.
func Ident(dialect, name string) string {
	return spellingOf(dialect).ident(name)
}

func (w spelling) ident(name string) string {
	if w.bare == descriptor.BareEverywhere {
		return w.bareOrQuoted(name)
	}
	return w.quote(name)
}

// BareOrQuoted returns name unquoted when it is a plain, nonreserved identifier
// for dialect, and dialect-quoted otherwise.
//
// It exists for the positions where an engine records an identifier without
// quotes and reproducing that spelling matters: SQLite writes
// `USING fts5` rather than `USING "fts5"`, and a module named `fts-5` writes
// `USING "fts-5"`. Two callers have to agree about which form a render
// produces -- the renderer that writes the statement and the inspection check
// that looks for it -- and when they disagreed, a SQL document that carried the
// declaration perfectly was reported as lossy and refused under strict
// compatibility. See stokaro/ptah#1028.
//
// "Plain" is the conservative intersection: an ASCII letter or underscore
// followed by ASCII letters, digits or underscores, and the characters the
// descriptor's Identifiers.BareChars lists, such as Oracle's $ and #. Where
// the descriptor sets Identifiers.LetterFirst, as Oracle's does, the first
// character is a letter. Anything else, including the empty string, is
// quoted. SQLite keywords are also quoted because their
// bare forms are parsed as syntax in the virtual-table module position.
//
// A dialect whose descriptor writes no name bare, as YDB's does, is always
// quoted. A bare and a quoted YQL name are the same name, since YQL compares
// names case-sensitively either way, so nothing is gained by the bare form,
// and a keyword list would only have to be kept up to date.
func BareOrQuoted(dialect, name string) string {
	return spellingOf(dialect).bareOrQuoted(name)
}

func (w spelling) bareOrQuoted(name string) string {
	if w.bare == descriptor.BareNever {
		return w.quote(name)
	}
	if !w.names.Bare(name) {
		return w.quote(name)
	}
	return name
}

// CatalogName returns the name a schema model gives the object dialect's
// catalog records as stored, so that [Ident] writes it back as that object.
//
// It is stored itself unless no unquoted spelling reaches it, and then stored
// quoted. That happens only on a dialect whose descriptor states an
// UnquotedFold, for a name [Ident] writes bare and the fold changes. Oracle
// records an unquoted orders as ORDERS, so a catalog name orders was created
// quoted: its model name is `"orders"`, and a declared `orders` is the
// table ORDERS. A name [Ident] quotes anyway, such as a keyword, comes back as
// it is, because Ident already writes it with the spelling the catalog holds.
func CatalogName(dialect, stored string) string {
	written := spellingOf(dialect)
	if written.fold == "" || written.ident(stored) != stored || foldCase(written.fold, stored) == stored {
		return stored
	}
	return written.quote(stored)
}

// StoredName is the inverse of [CatalogName]: the name dialect's catalog
// records for name, a name as a schema model holds it. A double-quoted name
// is stored as written inside its quotes. A name [Ident] writes bare is stored
// as the server stores a bare name, in the case the descriptor's UnquotedFold
// names. Any other name is stored as it is, because Ident writes it quoted. On
// a dialect that states no fold, every name is stored as it is.
//
// It decides which names are bare with Ident's test, the one CatalogName uses,
// and it cannot use a test of its own. CatalogName gives a quoted `"_a"`,
// `"Comment"` or `"a b"` on Oracle as _a, Comment and a b, without quotes,
// because Ident quotes each of them anyway: _a starts with an underscore,
// Comment is a keyword, and a b holds a space. A second test that took them
// for bare names folded them again, to _A, COMMENT and A B, and two tables
// Oracle keeps apart read as one.
func StoredName(dialect, name string) string {
	written := spellingOf(dialect)
	if written.fold == "" {
		return name
	}
	if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
		return strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	if written.ident(name) != name {
		return name
	}
	return foldCase(written.fold, name)
}

// SameName reports that written, a name as a statement of dialect writes it, is
// the object the catalog stores as stored. A name in quotes is stored as it is.
// A bare one is stored in the case of the dialect, and compares without regard
// to case over all of Unicode: Oracle stores höhe as HÖHE and straße as STRAßE,
// and [StoredName] keeps the case of a name with a letter outside ASCII, since
// a statement Ptah writes puts it in quotes. On a dialect that states no fold
// the two names have to be equal.
func SameName(dialect, written, stored string) bool {
	if StoredName(dialect, written) == stored {
		return true
	}
	if spellingOf(dialect).fold == "" || strings.HasPrefix(written, `"`) {
		return false
	}
	// An equal fold is not enough: the upper case of ı is I, whose lower case
	// is i.
	upper := strings.ToUpper(written)
	return upper == stored || strings.EqualFold(written, stored)
}

// ModelIdent returns the spelling a statement of dialect needs to name the
// object name stands for, where name is a name as a schema model holds it. A
// name [CatalogName] left quoted stays quoted, so it names that object rather
// than its bare namesake, and every other name is spelled by [Ident]. A quoted
// name a bare spelling reaches, such as `"ORDERS"` on Oracle, is written bare.
//
// A quoted name may arrive quoted twice, `"""orders"""`, when a qualified name
// was built with [tableref.Canonical], which quotes a part holding a quote so
// that it parses back. No dialect with a fold takes a double quote inside a
// name, so a name that is still quoted once its quotes are gone is that
// spelling, and it is read as `"orders"`.
//
// On a dialect that states no fold it is Ident.
func ModelIdent(dialect, name string) string {
	written := spellingOf(dialect)
	if written.fold == "" {
		return written.ident(name)
	}
	bare := UnquoteDoubleQuoted(name)
	for bare != name && UnquoteDoubleQuoted(bare) != bare {
		name, bare = bare, UnquoteDoubleQuoted(bare)
	}
	if bare != name && CatalogName(dialect, bare) != bare {
		return written.quote(bare)
	}
	return written.ident(bare)
}

// UnquotedName returns the name a schema model gives the object a statement
// of dialect names with name written without quotes, so that [Ident] writes it
// back as that object. A name Ident writes bare is kept as written: Ident
// writes it back unquoted, and the server folds it again. Any other name is
// the name the server stores, in the case the descriptor's UnquotedFold
// names, which Ident writes quoted. On a dialect that states no fold, every
// name is kept as written.
//
// The fold covers every letter. Measured on Oracle Free 23.26.4 in an
// AL32UTF8 database, `CREATE TABLE été` creates ÉTÉ, ıdx creates IDX, σς
// creates ΣΣ, ა (U+10D0) creates Ა (U+1C90), and straße creates STRAßE. Of
// the 2,937 code points to which Unicode 17 gives a case mapping, Oracle took
// 2,882 in a bare name and stored each as unicode.ToUpper maps it, and refused
// the other 55, such as Ⓐ and Ω (U+2126); testdata/oracle_unquoted_fold.txt
// holds the measurement. Kept as written, `été` was rendered `"été"`, a table
// the server does not create for the file.
func UnquotedName(dialect, name string) string {
	written := spellingOf(dialect)
	if written.fold == "" || written.ident(name) == name {
		return name
	}
	return foldCase(written.fold, name)
}

// NamesakeHint explains a reference that reached nothing when the schema
// declares a quoted namesake of it. On a dialect whose descriptor states an
// UnquotedFold, `"customers"` and customers are different objects, so a file
// that declares the table quoted and references it bare names a table it does
// not declare. The result is a clause to append to the refusal, beginning with
// "; ", naming the quoted declaration and how to write the reference; it is
// empty on a dialect without a fold, for a reference that is itself quoted, and
// when no declaration differs from the reference only in case. noun is the
// kind of object, such as "table" or "column".
func NamesakeHint(dialect, noun, reference string, declared []string) string {
	if spellingOf(dialect).fold == "" {
		return ""
	}
	parts := SplitQualified(strings.TrimSpace(reference))
	leaf := strings.TrimSpace(parts[len(parts)-1])
	if leaf == "" || strings.HasPrefix(leaf, `"`) {
		return ""
	}
	for _, name := range declared {
		name = strings.TrimSpace(name)
		if len(name) < 2 || name[0] != '"' || name[len(name)-1] != '"' {
			continue
		}
		if strings.EqualFold(UnquoteDoubleQuoted(name), leaf) {
			return fmt.Sprintf("; the schema declares the %s %s quoted, which %s keeps apart from the bare %s: write %s to name it",
				noun, name, dialect, leaf, name)
		}
	}
	return ""
}

// foldCase folds name to the case fold names, "upper" or "lower". Upper maps
// each rune to the one unicode.ToUpper gives, as Oracle stores a bare name.
func foldCase(fold, name string) string {
	if fold == "lower" {
		return strings.ToLower(name)
	}
	return strings.ToUpper(name)
}

// QualifiedIdent returns the spelling that refers to name in dialect, qualified
// by schema when schema is not blank. Each part is spelled by [Ident], so a
// statement that names a table this way names the table the DDL renderers
// created: on Oracle `ora_flags` stays bare and folds to ORA_FLAGS, where
// [Qualified] would write `"ora_flags"`, a different table. On YDB the result
// is one path, as [Qualified] writes it.
func QualifiedIdent(dialect, schema, name string) string {
	if strings.TrimSpace(schema) == "" {
		return Ident(dialect, name)
	}
	if NamesArePaths(dialect) {
		return Qualified(dialect, schema, name)
	}
	return Ident(dialect, schema) + "." + Ident(dialect, name)
}

// TableReference returns the spelling that refers to table in dialect, where
// table is a name as the schema model holds one: `name` or `schema.name`,
// each part double-quoted where it holds a dot, a quote, a backtick or a
// bracket, as [tableref.Canonical] writes it. Each part is spelled by
// [QualifiedIdent]: the model name "t`q" is the table t`q, written in the
// dialect's quotes rather than as the double-quoted text. A name that does
// not parse as a reference is spelled whole, as one identifier.
//
// A renderer that writes a table it holds as a model name writes it with this
// function, so the statement that creates the table and the one that alters
// it name the same table.
func TableReference(dialect, table string) string {
	ref, ok := tableref.Parse(table)
	if !ok {
		return Ident(dialect, table)
	}
	return QualifiedIdent(dialect, ref.Schema, ref.Name)
}

// Qualified returns a dialect-quoted identifier optionally qualified by schema,
// as in "schema"."name". A whitespace-only schema yields just the quoted name.
// Otherwise, schema and name are quoted verbatim.
//
// YDB has no schemas: a table is a path, and Ptah's schema is the directory
// that holds it (stokaro/ptah#4015, decision 2). So a qualified YDB name is
// one quoted path, `dir/sub/t`, and never `dir`.`t`, which YQL reads as a
// cluster and a table: measured on YDB 26.2.1.14, SELECT * FROM `dir`.`t`
// answers `Unknown cluster: dir` while `dir/t` reads the table. The directory
// is joined with one slash; a trailing slash on it names the same directory
// and is dropped.
func Qualified(dialect, schema, name string) string {
	if strings.TrimSpace(schema) == "" {
		return Quote(dialect, name)
	}
	if NamesArePaths(dialect) {
		return Quote(dialect, strings.TrimRight(schema, "/")+"/"+name)
	}
	return Quote(dialect, schema) + "." + Quote(dialect, name)
}

// SplitQualified splits a dotted name whose parts may be double-quoted, as the
// PostgreSQL family writes one, into its parts. It reads no other quote style:
// a backticked part is split at its dots. [SplitQuoted] reads the styles the
// caller names.
func SplitQualified(name string) []string {
	return SplitQuoted(name, `"`)
}

// SplitQuoted splits a dotted name into its parts at the dots that stand
// outside a quoted part. openers holds the characters that open one: a double
// quote, a backtick, and a bracket, which a closing bracket ends. A character
// that openers leaves out is part of the name, and so is every quote
// character inside a part another one opened: with openers "\"`" the name
// "a`b"."c" has two parts. A doubled closing character is SQL's escape for a
// literal one and does not end the part. Each part keeps its quotes.
//
// Each part is a SLICE of the input, never a character-by-character copy. The
// delimiters this scan recognizes are ASCII, and UTF-8 is self
// synchronizing -- no byte of a multi-byte sequence is ever below 0x80 -- so a
// byte scan can find them without decoding, and slicing hands every other byte
// back exactly as it arrived. A form that accumulated `string(character)` from
// a byte re-encoded each byte as its own code point: `Ä` (C3 84) came back out
// as `Ã` plus U+0084, renaming every non-ASCII object (stokaro/ptah#1352).
//
// Decoding to runes would fix that case and introduce another: text that is not
// valid UTF-8 -- a Latin-1 schema file, say -- decodes to U+FFFD per bad byte
// and would be rewritten just as silently. A splitter owes its caller the bytes
// it was given.
func SplitQuoted(name, openers string) []string {
	var parts []string
	start := 0
	var closer byte
	for i := 0; i < len(name); i++ {
		character := name[i]
		switch {
		case closer != 0 && character != closer:
			// A quoted part holds its dots and the other quote characters.
		case closer != 0 && i+1 < len(name) && name[i+1] == closer:
			i++
		case closer != 0:
			closer = 0
		case character == '.':
			parts = append(parts, name[start:i])
			start = i + 1
		case strings.IndexByte(openers, character) >= 0:
			closer = closingQuote(character)
		}
	}
	return append(parts, name[start:])
}

// closingQuote is the character that ends a part opener opens.
func closingQuote(opener byte) byte {
	if opener == '[' {
		return ']'
	}
	return opener
}

// UnquoteDoubleQuoted removes one level of double quoting from one name part,
// as the PostgreSQL family quotes one, and undoubles the quotes inside it. A
// part that is not wrapped in double quotes is returned as it is.
func UnquoteDoubleQuoted(part string) string {
	if len(part) >= 2 && part[0] == '"' && part[len(part)-1] == '"' {
		return strings.ReplaceAll(part[1:len(part)-1], `""`, `"`)
	}
	return part
}

// PostgresName reads one PostgreSQL name part as the server binds it.
func PostgresName(written string) string {
	if unquoted := UnquoteDoubleQuoted(written); unquoted != written {
		return unquoted
	}
	return identifier.FoldLower.Apply(written)
}

// QuotePostgresQualified quotes every part of a dotted PostgreSQL-family name,
// split by [SplitQualified], in double quotes. Each part loses one level of
// double quoting first, so a part that arrives quoted is not quoted twice. It
// is the PostgreSQL family's spelling alone: another dialect quotes and
// qualifies differently, and a YDB name is one path.
func QuotePostgresQualified(name string) string {
	parts := SplitQualified(name)
	for i, part := range parts {
		parts[i] = quoteDouble(UnquoteDoubleQuoted(part))
	}
	return strings.Join(parts, ".")
}

// StringLiteral returns value as a SQL string literal: single quotes around
// it, and each single quote inside doubled, which is the standard's escape.
func StringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
