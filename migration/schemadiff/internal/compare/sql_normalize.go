package compare

import (
	"regexp"
	"strings"
	"unicode"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
)

// The helpers in this file rewrite SQL text outside its quoted parts. Each
// takes the dialect's quoting, which says where a quoted part ends: a helper
// that reads a backslash as an escape where the dialect does not loses track
// of the quotes, and then folds the text inside a string as if it were SQL.

// replaceMatchesOutsideQuotedSQL replaces each match of pattern that starts
// outside quoted text with what replace returns for it, and keeps a match
// that starts inside a string or a quoted name as written.
func replaceMatchesOutsideQuotedSQL(
	value string,
	pattern *regexp.Regexp,
	quoting normalize.Quoting,
	replace func(match string) string,
) string {
	matches := pattern.FindAllStringIndex(value, -1)
	if len(matches) == 0 {
		return value
	}
	var b strings.Builder
	written, next, quoteEnd := 0, 0, -1
	for _, match := range matches {
		for ; next < match[0]; next++ {
			if next > quoteEnd && (value[next] == '\'' || value[next] == '"') {
				quoteEnd = quoting.QuotedEnd(value, next)
			}
		}
		if match[0] <= quoteEnd {
			continue
		}
		b.WriteString(value[written:match[0]])
		b.WriteString(replace(value[match[0]:match[1]]))
		written, next = match[1], match[1]
	}
	b.WriteString(value[written:])
	return b.String()
}

func replaceSQLLiteralOutsideSingleQuotedSQL(value, old, replacement string, quoting normalize.Quoting) string {
	return replaceOutsideSingleQuotedSQL(value, old, replacement, quoting, func(value string, start int) bool {
		end := start + len(old)
		return end == len(value) || !isSQLIdentifierByte(value[end])
	})
}

func replaceOutsideSingleQuotedSQL(
	value,
	old,
	replacement string,
	quoting normalize.Quoting,
	allowed func(value string, start int) bool,
) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\'' || value[i] == '"' {
			i = copyQuotedSQL(&b, value, i, quoting)
			continue
		}
		if strings.HasPrefix(value[i:], old) && allowed(value, i) {
			b.WriteString(replacement)
			i += len(old) - 1
			continue
		}
		b.WriteByte(value[i])
	}
	return b.String()
}

// commentsAsLiterals is body with each comment, as dialect's lexer reads one,
// written as a string. The folds after it copy a string as it is, so a quote in
// a comment does not pair with one in the code, and the code on the line after
// a comment is not read as a part of it. The text of a comment is folded here
// to lower case and single spaces, since no server runs it.
func commentsAsLiterals(body, dialect string) string {
	if !strings.Contains(body, "--") && !strings.Contains(body, "/*") && !strings.Contains(body, "#") {
		return body
	}
	quoting := normalize.QuotingOf(dialect)
	var edits []bodyEdit
	l := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		if token.Type != lexer.TokenComment {
			continue
		}
		text := strings.Join(strings.Fields(strings.ToLower(body[token.Start:token.End])), " ")
		if quoting.BackslashEscapes {
			text = strings.ReplaceAll(text, `\`, `\\`)
		}
		edits = append(edits, bodyEdit{start: token.Start, end: token.End, text: " '" + strings.ReplaceAll(text, "'", "''") + "' "})
	}
	return applyEdits(body, edits)
}

// withoutComments is body, the query of a view, without its comments, where
// dialect's server stores a view without them
// ([descriptor.Comparison.ViewCommentsDropped]). A comment that holds code
// or a hint, /*! ... */, /*M! ... */ and /*+ ... */, stays.
func withoutComments(body, dialect string) string {
	if !comparisonOf(dialect).ViewCommentsDropped {
		return body
	}
	var edits []bodyEdit
	l := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		text := body[token.Start:token.End]
		if token.Type != lexer.TokenComment || strings.HasPrefix(text, "/*!") || strings.HasPrefix(text, "/*M!") || strings.HasPrefix(text, "/*+") {
			continue
		}
		edits = append(edits, bodyEdit{start: token.Start, end: token.End, text: " "})
	}
	return applyEdits(body, edits)
}

func normalizeSQLCaseAndIdentifierQuotes(value string, quoting normalize.Quoting) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		switch ch := value[i]; {
		case quoting.OpensString(value, i):
			i = copyQuotedSQL(&b, value, i, quoting)
		case ch == '`' || ch == '"':
			i = copyIdentifierQuote(&b, value, i, quoting)
		default:
			b.WriteByte(lowerASCII(ch))
		}
	}
	return b.String()
}

// stripSQLQualifiers removes the qualifiers a catalog adds to an expression of
// an object in schema. The schema keeps its bytes: a bare qualifier a. names
// the schema a and never " a", which a body can only write quoted, and
// [copyIdentifierQuote] keeps the quotes of " a". Trimmed, the body of an
// object in " a" would lose a qualifier naming the other schema, and two
// different bodies would compare equal. A schema of white space alone names
// none.
func stripSQLQualifiers(value, schema string, kept keptQualifiers, dialect string) string {
	if strings.TrimSpace(schema) != "" {
		value = stripMatchingSchemaQualifiers(value, schema, normalize.QuotingOf(dialect))
	}
	return stripSinglePartQualifiers(value, kept, dialect)
}

// stripMatchingSchemaQualifiers removes the object's own schema from the places
// a catalog puts it: in front of a relation, and in front of the table half of a
// three-part column reference.
//
// It is deliberately not "every occurrence of this name followed by a dot". A
// relation alias may be spelled the same as the database it lives in --
// `SELECT analytics.id FROM users AS analytics` in database `analytics` is legal
// -- and removing that prefix here would take it off the readback while the
// declaration kept it, reporting a change on an object nobody edited. On
// ClickHouse that reads as a body change and is planned as a drop and a create,
// which discards the view's accumulated rows.
//
// The schema is matched as [copyIdentifierQuote] writes it. A schema some bare
// spelling reaches is matched bare and lowered, and only then: where quoting
// says a quoted name keeps its case, a bare a. names a and never "A", so the
// body of a view in "A" that reads a.src reads another schema's table, and
// stripped it would compare equal to a declared src. A schema no bare spelling
// reaches is matched quoted, exactly.
func stripMatchingSchemaQualifiers(value, schema string, quoting normalize.Quoting) string {
	bare, bareReaches := bareSpelling(schema, quoting)
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '"' {
			if name, end := quotedIdentifier(value, i, quoting); name == schema &&
				end+1 < len(value) && value[end+1] == '.' &&
				qualifiesRelationAt(value, i, end+1) {
				i = end + 1
				continue
			}
		}
		if value[i] == '\'' || value[i] == '"' {
			i = copyQuotedSQL(&b, value, i, quoting)
			continue
		}
		if bareReaches && strings.HasPrefix(value[i:], bare+".") &&
			startsIdentifierAt(value, i) &&
			qualifiesRelationAt(value, i, i+len(bare)) {
			i += len(bare)
			continue
		}
		b.WriteByte(value[i])
	}
	return b.String()
}

// walkSQLQualifiers rewrites value, calling keep for every identifier that is
// directly followed by a dot outside quoted text. Returning false drops that
// identifier and its dot; returning true copies both through. Digits alone
// are the whole part of a number such as 1.5, not a name, and are copied
// through unasked: read as a qualifier, 1.5 and 2.5 both read as 5.
//
// One traversal serves all three questions asked about qualifiers -- which ones
// a body carries, which ones a readback may lose, and whether a body qualifies a
// relation -- so the three answers cannot drift apart.
func walkSQLQualifiers(value string, quoting normalize.Quoting, keep func(start, dot int, name string) bool) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\'' || value[i] == '"' {
			i = copyQuotedSQL(&b, value, i, quoting)
			continue
		}
		if !isSQLIdentifierByte(value[i]) {
			b.WriteByte(value[i])
			continue
		}
		start := i
		for i < len(value) && isSQLIdentifierByte(value[i]) {
			i++
		}
		if i < len(value) && value[i] == '.' && !isDigits(value[start:i]) && !keep(start, i, value[start:i]) {
			continue
		}
		b.WriteString(value[start:i])
		i--
	}
	return b.String()
}

// stripSinglePartQualifiers removes the one-part qualifiers a catalog adds to
// column references, keeping any name the authored body used as a qualifier
// itself.
//
// The strip exists because MySQL rewrites every column of a view body as
// `db`.`table`.`column`, which no declaration spells. It must not run on a
// qualifier the declaration does carry: measured on ClickHouse 26.7.3.19, a body
// authored as `SELECT u.id AS id FROM users AS u` reads back as
// `SELECT u.id AS id FROM wf9d_alias.users AS u`, so the alias is present on
// both sides and only the relation gained a qualifier. Stripping `u.` from the
// readback alone left the two sides unequal and reported a body change on a
// declaration nobody had touched.
//
// Keeping only the authored names is what separates that from a real change: a
// readback qualifier the declaration does not use is still stripped, so
// `SELECT a.id` against a readback of `SELECT b.id` stays a difference.
//
// A qualifier of a column a folded USING list joins is kept too, wherever it
// stands: it says which relation's column a reference reads, and the two may
// hold different values ([joinedColumns]). So is a qualifier that, where the
// server qualifies every column, reads a relation of a query around the one
// it stands in, or reads a column whose name the select list gives another
// expression ([bindingQualifiers]): without it, the column reads as one of
// the query's own relations, or as that expression.
func stripSinglePartQualifiers(value string, kept keptQualifiers, dialect string) string {
	binding := bindingQualifiers(value, dialect)
	return walkSQLQualifiers(value, normalize.QuotingOf(dialect), func(start, dot int, name string) bool {
		if !canStripSinglePartQualifier(value, start, dot) {
			return true
		}
		if _, used := kept.authored[name]; used || binding[start] {
			return true
		}
		return kept.joined.keeps(name, identifierAt(value, dot+1))
	})
}

// keptQualifiers are the one-part qualifiers a comparison keeps on both
// bodies: each name the declaration itself writes as a qualifier, and each
// qualifier of a column a folded USING list joins.
type keptQualifiers struct {
	authored map[string]struct{}
	joined   joinedColumns
}

// identifierAt is the identifier of value that starts at start, or "".
func identifierAt(value string, start int) string {
	end := start
	for end < len(value) && isSQLIdentifierByte(value[end]) {
		end++
	}
	return value[start:end]
}

// singlePartQualifierNames returns the one-part qualifiers value uses on
// columns -- aliases and table prefixes, not schemas.
func singlePartQualifierNames(value string, quoting normalize.Quoting) map[string]struct{} {
	names := make(map[string]struct{})
	walkSQLQualifiers(value, quoting, func(start, dot int, name string) bool {
		if canStripSinglePartQualifier(value, start, dot) {
			names[name] = struct{}{}
		}
		return true
	})
	return names
}

// bodyQualifiesRelation reports whether value names a relation with a qualifier
// of its own -- either directly after a relation introducer, or as the first
// part of a three-part name.
//
// This is the question "did the author write a schema qualifier", and it is the
// only reason to refuse the qualifier-stripping comparison: an authored
// qualifier is part of the declaration, so a readback that spells it differently
// is a real difference. A column prefix is not that. `SELECT u.id FROM users AS
// u` carries `u.`, and treating that as an authored schema made an unchanged
// materialized view read as drift -- which on ClickHouse plans a drop and a
// create and destroys the rows the view had accumulated.
func bodyQualifiesRelation(value string, quoting normalize.Quoting) bool {
	qualified := false
	walkSQLQualifiers(value, quoting, func(start, dot int, _ string) bool {
		if qualifiesRelationAt(value, start, dot) {
			qualified = true
		}
		return true
	})
	return qualified
}

func qualifiesRelationAt(value string, start, dot int) bool {
	if start > 0 && value[start-1] == '.' {
		return false
	}
	if previousSQLWordIsRelationIntroducer(value, start) {
		return true
	}
	return nextQualifierPartIsQualified(value, dot)
}

func canStripSinglePartQualifier(value string, start, dot int) bool {
	if start > 0 && value[start-1] == '.' {
		return false
	}
	if previousSQLWordIsRelationIntroducer(value, start) {
		return false
	}
	nextStart := dot + 1
	if nextStart >= len(value) || !isSQLIdentifierByte(value[nextStart]) {
		return false
	}
	return !nextQualifierPartIsQualified(value, dot)
}

// nextQualifierPartIsQualified reports whether the identifier after dot is
// itself followed by a dot, which makes the qualifier before dot the first part
// of a three-part name and therefore a schema.
func nextQualifierPartIsQualified(value string, dot int) bool {
	nextStart := dot + 1
	if nextStart >= len(value) || !isSQLIdentifierByte(value[nextStart]) {
		return false
	}
	nextEnd := nextStart
	for nextEnd < len(value) && isSQLIdentifierByte(value[nextEnd]) {
		nextEnd++
	}
	return nextEnd < len(value) && value[nextEnd] == '.'
}

func previousSQLWordIsRelationIntroducer(value string, start int) bool {
	end := start
	for end > 0 && isSQLWhitespace(value[end-1]) {
		end--
	}
	start = end
	for start > 0 && isSQLIdentifierByte(value[start-1]) {
		start--
	}
	switch value[start:end] {
	case "from", "join", "update", "into", "table":
		return true
	default:
		return false
	}
}

func startsIdentifierAt(value string, start int) bool {
	return (start == 0 || !isSQLIdentifierByte(value[start-1])) &&
		start+1 < len(value) && isSQLIdentifierByte(value[start])
}

// collapseWhitespaceOutsideQuotedSQL folds each run of white space outside
// quoted text to one space. The space before a quoted part is kept too: a name
// [copyIdentifierQuote] keeps quoted stands where a bare one would, and
// `from" a".src` loses the word boundary the qualifier strip reads.
func collapseWhitespaceOutsideQuotedSQL(value string, quoting normalize.Quoting) string {
	var b strings.Builder
	inWhitespace := false
	for i := 0; i < len(value); i++ {
		if value[i] == '\'' || value[i] == '"' {
			if inWhitespace && b.Len() > 0 {
				b.WriteByte(' ')
			}
			i = copyQuotedSQL(&b, value, i, quoting)
			inWhitespace = false
			continue
		}
		if isSQLWhitespace(value[i]) {
			inWhitespace = true
			continue
		}
		if inWhitespace && b.Len() > 0 {
			b.WriteByte(' ')
		}
		inWhitespace = false
		b.WriteByte(value[i])
	}
	return strings.TrimSpace(b.String())
}

// normalizeCommaSpacingOutsideQuotedSQL is value without the spaces, tabs
// and line breaks on either side of each comma outside quoted text. A run of
// them is held back until the byte after it says whether a comma follows, so
// value is read once, however many commas it holds.
func normalizeCommaSpacingOutsideQuotedSQL(value string, quoting normalize.Quoting) string {
	var b strings.Builder
	b.Grow(len(value))
	held := -1
	flush := func(end int) {
		if held >= 0 {
			b.WriteString(value[held:end])
			held = -1
		}
	}
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\'', '"':
			flush(i)
			i = copyQuotedSQL(&b, value, i, quoting)
		case ',':
			held = -1
			b.WriteByte(',')
			for i+1 < len(value) && isSQLWhitespace(value[i+1]) {
				i++
			}
		case ' ', '\t', '\n', '\r':
			if held < 0 {
				held = i
			}
		default:
			flush(i)
			b.WriteByte(value[i])
		}
	}
	flush(len(value))
	return b.String()
}

// copyQuotedSQL copies the quoted text that opens at value[start] as written
// and returns the index of its closing quote.
func copyQuotedSQL(b *strings.Builder, value string, start int, quoting normalize.Quoting) int {
	end := quoting.QuotedEnd(value, start)
	b.WriteString(value[start : end+1])
	return end
}

// copyIdentifierQuote copies the name quoted at value[start] and returns the
// index of its closing quote. A backslash escapes the next byte where quoting
// says a quoted name reads one.
//
// A name some bare spelling reaches is written as that spelling would be:
// without its quotes, and lowered. Any other name keeps its quotes and its
// bytes, written in double quotes whichever quote opened it: a name holding
// white space, which no bare spelling holds, and where quoting says a quoted
// name keeps its case, a double-quoted name holding an upper-case letter.
// Without the quotes `" a".src` reads as ` a.src`, the white-space collapse
// makes that `a.src`, and a view reading the table src of " a" compares equal
// to one reading the src of a.
func copyIdentifierQuote(b *strings.Builder, value string, start int, quoting normalize.Quoting) int {
	name, end := quotedIdentifier(value, start, quoting)
	if !identifierKeepsQuotes(name, value[start], quoting) {
		for i := range len(name) {
			b.WriteByte(lowerASCII(name[i]))
		}
		return end
	}
	b.WriteByte('"')
	b.WriteString(strings.ReplaceAll(name, `"`, `""`))
	b.WriteByte('"')
	return end
}

// quotedIdentifier returns the name quoted at value[start], its doubled quotes
// and escapes read, and the index of its closing quote.
func quotedIdentifier(value string, start int, quoting normalize.Quoting) (string, int) {
	quote := value[start]
	var name strings.Builder
	for i := start + 1; i < len(value); i++ {
		if quoting.IdentifierBackslashEscapes && value[i] == '\\' && i+1 < len(value) {
			i++
			name.WriteByte(value[i])
			continue
		}
		if value[i] == quote {
			if i+1 < len(value) && value[i+1] == quote {
				i++
				name.WriteByte(value[i])
				continue
			}
			return name.String(), i
		}
		name.WriteByte(value[i])
	}
	return name.String(), len(value) - 1
}

// identifierKeepsQuotes reports whether name, quoted with quote, is a name no
// bare spelling reaches, so the comparison keeps it apart from them.
func identifierKeepsQuotes(name string, quote byte, quoting normalize.Quoting) bool {
	if strings.ContainsFunc(name, unicode.IsSpace) {
		return true
	}
	return quote == '"' && quoting.QuotedNamesKeepCase && strings.ContainsFunc(name, isASCIIUpper)
}

// bareSpelling returns the spelling [copyIdentifierQuote] writes for name
// quoted, and whether it is a bare one: false for a name that keeps its quotes,
// which no bare spelling reaches. It reads [identifierKeepsQuotes], so the
// qualifier a body writes and the qualifier the strip looks for cannot be read
// by two rules.
func bareSpelling(name string, quoting normalize.Quoting) (string, bool) {
	if identifierKeepsQuotes(name, '"', quoting) {
		return "", false
	}
	lowered := []byte(name)
	for i := range lowered {
		lowered[i] = lowerASCII(lowered[i])
	}
	return string(lowered), true
}

func isASCIIUpper(r rune) bool {
	return r >= 'A' && r <= 'Z'
}

func isSQLIdentifierByte(ch byte) bool {
	return ch == '_' ||
		(ch >= '0' && ch <= '9') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= 'a' && ch <= 'z')
}

func isSQLWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func lowerASCII(ch byte) byte {
	if ch >= 'A' && ch <= 'Z' {
		return ch + ('a' - 'A')
	}
	return ch
}
