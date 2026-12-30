package lintkit

import (
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/core/lintext"
)

// RoutineHeaderWords returns the words of a routine definition's header, and
// reports whether the statement is one.
//
// The header ends where the body begins, which is AS, BEGIN or RETURN. Reading
// past it is what a scan of the whole statement does, and a body is words: one
// carrying `SET` would satisfy the rule for a header that pins nothing.
func RoutineHeaderWords(w []string) ([]string, bool) {
	if _, ok := RoutineDefinitionKind(w); !ok {
		return nil, false
	}
	for i, word := range w {
		switch word {
		case "AS", "BEGIN", "RETURN":
			return w[:i], true
		}
	}
	return w, true
}

// ContainsWord reports whether a word list holds one.
func ContainsWord(w []string, want string) bool {
	return slices.Contains(w, want)
}

// RoutineDefinitionKind names the routine a statement defines, and reports
// whether it defines one.
//
// Anchored on the statement, for the reason destructive/remove-enum-value is: a routine body is words,
// and a scan that walked them would answer for the body rather than about it.
func RoutineDefinitionKind(w []string) (string, bool) {
	_, kind := CreatedObjectKind(w)
	if HasWordPrefix(w, "ALTER") && len(w) > 1 && slices.Contains(w, "AS") {
		kind = w[1]
	}
	switch kind {
	case "FUNCTION":
		return "function", true
	case "PROCEDURE", "PROC":
		return "procedure", true
	default:
		return "", false
	}
}

// IsAlterTable reports whether the statement's words begin with ALTER TABLE.
func IsAlterTable(w []string) bool {
	return HasWordPrefix(w, "ALTER", "TABLE")
}

// IsCreateIndex reports whether the statement's words begin with
// CREATE [UNIQUE] INDEX.
func IsCreateIndex(w []string) bool {
	if len(w) == 0 || w[0] != "CREATE" {
		return false
	}
	j := 1
	if j < len(w) && w[j] == "UNIQUE" {
		j++
	}
	return j < len(w) && w[j] == "INDEX"
}

// CreatesIndex reports a CREATE INDEX w, with any of the words that may stand
// between CREATE and INDEX: UNIQUE, CLUSTERED, NONCLUSTERED, FULLTEXT,
// SPATIAL or BITMAP.
func CreatesIndex(w []string) bool {
	if !HasWordPrefix(w, "CREATE") {
		return false
	}
	for _, word := range w[1:] {
		switch word {
		case "INDEX":
			return true
		case "UNIQUE", "CLUSTERED", "NONCLUSTERED", "FULLTEXT", "SPATIAL", "BITMAP":
		default:
			return false
		}
	}
	return false
}

// HasWordPrefix reports whether the word sequence starts with the given words.
func HasWordPrefix(w []string, prefix ...string) bool {
	if len(w) < len(prefix) {
		return false
	}
	for i, p := range prefix {
		if w[i] != p {
			return false
		}
	}
	return true
}

// HasWordSeq reports whether the given words appear consecutively anywhere in
// the sequence.
func HasWordSeq(w []string, seq ...string) bool {
	for i := 0; i+len(seq) <= len(w); i++ {
		if HasWordPrefix(w[i:], seq...) {
			return true
		}
	}
	return false
}

// StringLiteral reports whether a word is a string literal: 'text', or
// E'text', the escape string of a dialect whose scanner reads one, which the
// scanner keeps as one word.
func StringLiteral(word string) bool {
	if len(word) > 2 && (word[0] == 'E' || word[0] == 'e') && word[1] == '\'' {
		word = word[1:]
	}
	return len(word) >= 2 && word[0] == '\'' && word[len(word)-1] == '\''
}

// IdentLike reports whether a word can name a column or table: a quoted
// identifier, or a bare word starting with a letter, underscore, or digit.
// String literals are values, never identifiers.
func IdentLike(word string) bool {
	if word == "" || StringLiteral(word) {
		return false
	}
	switch word[0] {
	case '`', '"':
		return true
	case '[':
		return len(word) > 2 && strings.HasSuffix(word, "]")
	case '\'':
		return false
	}
	r, _ := utf8.DecodeRuneInString(word)
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// SkipIfExists advances past an optional IF EXISTS at w[j].
func SkipIfExists(w []string, j int) int {
	if j+1 < len(w) && w[j] == "IF" && w[j+1] == "EXISTS" {
		return j + 2
	}
	return j
}

// ClauseStarts returns the word indices where the clauses of an ALTER TABLE
// statement begin: the first word after the table reference and the options an
// engine takes there ([descriptor.Lint.AlterTableOptions]), and each word
// after a top-level comma. Commas inside parentheses (type parameters,
// expressions) do not start a clause. Anchoring scans to clause heads keeps
// clause keywords (DROP, MODIFY, RENAME, ...) from being confused with
// column names appearing mid-clause, e.g. ADD COLUMN modify TEXT.
//
// ClickHouse also takes a clause in parentheses of its own, as in `ALTER TABLE
// t (ADD COLUMN a Int8), (DROP COLUMN b)`. Such a clause starts at the word
// after its parenthesis.
func ClauseStarts(w []string) []int {
	j := 2
	// PostgreSQL grammar: ALTER TABLE [ IF EXISTS ] [ ONLY ] name [ * ].
	// Skip the modifiers in any order to stay robust.
	for j < len(w) {
		if w[j] == "ONLY" {
			j++
			continue
		}
		if next := SkipIfExists(w, j); next != j {
			j = next
			continue
		}
		break
	}
	if ref, next := TableRefAt(w, w, j); ref.Normalized != "" {
		j = next
		if j < len(w) && w[j] == "*" {
			j++ // postgres: name * (include descendant tables)
		}
		j = skipAlterTableOptions(w, j)
	}
	starts := []int{pastOpening(w, j)}
	depth := 0
	for k := j; k < len(w); k++ {
		switch w[k] {
		case "(":
			depth++
		case ")":
			if depth > 0 {
				depth--
			}
		case ",":
			if depth == 0 {
				starts = append(starts, pastOpening(w, k+1))
			}
		}
	}
	return starts
}

// pastOpening returns the index after a parenthesis at w[at], or at.
func pastOpening(w []string, at int) int {
	if at < len(w) && w[at] == "(" {
		return at + 1
	}
	return at
}

// ScanDropClause reports whether any clause of an ALTER TABLE statement begins
// with the given word sequence, anchoring on the clause heads so that only a
// top-level DROP form matches. It backs the typed constraint-drop predicates.
func ScanDropClause(w []string, prefix ...string) bool {
	for _, i := range ClauseStarts(w) {
		if HasWordPrefix(w[i:], prefix...) {
			return true
		}
	}
	return false
}

// ScanDropPrimaryKey reports whether an ALTER TABLE statement drops a primary
// key via the DROP PRIMARY KEY form.
func ScanDropPrimaryKey(w []string) bool { return ScanDropClause(w, "DROP", "PRIMARY", "KEY") }

// ScanAddStoredGeneratedColumn reports whether an ALTER TABLE adds a column
// GENERATED ALWAYS AS ... STORED.
func ScanAddStoredGeneratedColumn(w []string) bool {
	for _, column := range AddedColumns(w, false) {
		definition := w[column.Name+1 : column.End]
		if HasWordSeq(definition, "AS", "(") && slices.Contains(definition, "STORED") {
			return true
		}
	}
	return false
}

// AddedColumn identifies a column name and the exclusive end of its
// definition. Guarded columns may exist when the file starts.
type AddedColumn struct {
	Name    int
	End     int
	Guarded bool
}

// AddedColumns reads both ADD [COLUMN] (a ..., b ...) and, on engines
// that support it, ADD a ..., b ... . ClauseEnd skips nested type and
// expression commas. A new ADD starts its own group.
func AddedColumns(w []string, bareList bool) []AddedColumn {
	var out []AddedColumn
	continued := false
	for _, i := range ClauseStarts(w) {
		if i >= len(w) {
			continue
		}
		end := ClauseEnd(w, i)
		if w[i] != "ADD" {
			if continued && columnAt(w[i:end], false) {
				out = append(out, AddedColumn{Name: i, End: end})
			}
			continue
		}
		continued = bareList
		j, explicit, guarded := addTarget(w, i)
		if j >= end {
			continue
		}
		if w[j] == "(" {
			continued = false
			for k := j + 1; k < end && w[k] != ")"; {
				next := ClauseEnd(w, k)
				if columnAt(w[k:next], false) {
					out = append(out, AddedColumn{Name: k, End: next, Guarded: guarded})
				}
				if next >= end || w[next] != "," {
					break
				}
				k = next + 1
			}
		} else if columnAt(w[j:end], explicit) {
			out = append(out, AddedColumn{Name: j, End: end, Guarded: guarded})
		}
	}
	return out
}

func addTarget(w []string, i int) (name int, explicit, guarded bool) {
	j := i + 1
	explicit = j < len(w) && w[j] == "COLUMN"
	if explicit {
		j++
	}
	name = SkipIfNotExists(w, j)
	return name, explicit, name != j
}

// An explicit COLUMN or a quoted identifier disambiguates a name.
// Otherwise use the following words to distinguish e.g. EXCLUDE int
// from an exclusion constraint.
func columnAt(part []string, explicit bool) bool {
	if len(part) == 0 || !IdentLike(part[0]) {
		return false
	}
	return explicit || implicitColumn(part)
}

func implicitColumn(part []string) bool {
	// SQLite accepts ADD name without a type.
	if len(part) == 1 {
		return !AddConstraintTargets[part[0]]
	}
	switch part[0] {
	case "EXCLUDE":
		return part[1] != "USING" && part[1] != "("
	case "PARTITION":
		return part[1] != "("
	case "PROJECTION":
		return len(part) < 3 || part[2] != "("
	case "PERIOD":
		return part[1] != "FOR"
	case "NOT":
		return part[1] != "NULL"
	case "DEFAULT":
		return !slices.Contains(part[1:], "FOR")
	}
	return !AddConstraintTargets[part[0]]
}

// AddColumnClause reads the ADD [COLUMN] [IF NOT EXISTS] name clause that
// starts at i, and returns the word range of the column definition after the
// name. A clause that adds a constraint or an index is not one.
func AddColumnClause(w []string, i int) (start, end int, ok bool) {
	if i >= len(w) || w[i] != "ADD" {
		return 0, 0, false
	}
	j, explicit, _ := addTarget(w, i)
	end = ClauseEnd(w, i)
	if j >= end || !columnAt(w[j:end], explicit) {
		return 0, 0, false
	}
	return j + 1, end, true
}

// AddConstraintTargets are the words after ADD that start a constraint or an
// index rather than a column.
var AddConstraintTargets = map[string]bool{
	"CHECK":      true,
	"CONSTRAINT": true,
	"FOREIGN":    true,
	"FULLTEXT":   true,
	"INDEX":      true,
	"KEY":        true,
	"PRIMARY":    true,
	"SPATIAL":    true,
	"UNIQUE":     true,
}

// SkipIfNotExists returns the position after an IF NOT EXISTS at j, or j.
func SkipIfNotExists(w []string, j int) int {
	if j+2 < len(w) && w[j] == "IF" && w[j+1] == "NOT" && w[j+2] == "EXISTS" {
		return j + 3
	}
	return j
}

// ClauseEnd returns the position of the comma that ends the clause starting
// at start, or of the parenthesis that closes around it, and the end of the
// words where neither follows. Commas inside the clause's own parentheses end
// nothing.
func ClauseEnd(w []string, start int) int {
	depth := 0
	for i := start; i < len(w); i++ {
		switch w[i] {
		case "(":
			depth++
		case ")":
			if depth == 0 {
				return i
			}
			depth--
		case ",":
			if depth == 0 {
				return i
			}
		}
	}
	return len(w)
}

// ScanAddPrimaryKey reports whether an ALTER TABLE adds a primary key, bare
// or as a named constraint.
func ScanAddPrimaryKey(w []string) bool {
	for _, i := range ClauseStarts(w) {
		if HasWordPrefix(w[i:], "ADD", "PRIMARY", "KEY") ||
			HasWordPrefix(w[i:], "ADD", "CONSTRAINT") && slices.Contains(w[i:ClauseEnd(w, i)], "PRIMARY") {
			return true
		}
	}
	return false
}

// AnyAlterClause reports whether any clause of an ALTER TABLE satisfies match.
func AnyAlterClause(w []string, match func(clause []string) bool) bool {
	for _, i := range ClauseStarts(w) {
		if match(w[i:ClauseEnd(w, i)]) {
			return true
		}
	}
	return false
}

// AddsCheckConstraint reports whether one ALTER TABLE clause adds a CHECK
// constraint.
func AddsCheckConstraint(clause []string) bool {
	return HasWordPrefix(clause, "ADD", "CHECK") ||
		HasWordPrefix(clause, "ADD", "CONSTRAINT") && slices.Contains(clause, "CHECK")
}

// AddsForeignKey reports whether one ALTER TABLE clause adds a foreign key.
func AddsForeignKey(clause []string) bool {
	return HasWordPrefix(clause, "ADD", "FOREIGN", "KEY") ||
		HasWordPrefix(clause, "ADD", "CONSTRAINT") && HasWordSeq(clause, "FOREIGN", "KEY")
}

// ScanSetNotNull reports whether an ALTER TABLE sets a column NOT NULL, which
// PostgreSQL 18 also spells `ADD CONSTRAINT name NOT NULL column` and `ADD NOT NULL
// column`. Each scans the rows and fails on a NULL, measured on PostgreSQL 18.6.
func ScanSetNotNull(w []string) bool {
	for _, i := range ClauseStarts(w) {
		if HasWordPrefix(w[i:], "ADD", "NOT", "NULL") ||
			HasWordPrefix(w[i:], "ADD", "CONSTRAINT") && i+3 < len(w) && HasWordPrefix(w[i+3:], "NOT", "NULL") {
			return true
		}
		if HasWordPrefix(w[i:], "ALTER", "COLUMN") && HasWordSeq(w[i:], "SET", "NOT", "NULL") {
			return true
		}
		if HasWordPrefix(w[i:], "ALTER") && len(w[i:]) > 1 && IdentLike(w[i+1]) && HasWordSeq(w[i:], "SET", "NOT", "NULL") {
			return true
		}
	}
	return false
}

// SetNotNullColumns returns the columns an ALTER TABLE statement sets NOT NULL
// through ALTER [COLUMN] name SET NOT NULL, as written, in clause order. The
// spellings that add a NOT NULL constraint name no column here.
func SetNotNullColumns(w, sourceWords []string) []string {
	var columns []string
	for _, i := range ClauseStarts(w) {
		if !HasWordPrefix(w[i:], "ALTER") {
			continue
		}
		j := i + 1
		if j < len(w) && w[j] == "COLUMN" {
			j++
		}
		if j < len(w) && IdentLike(w[j]) && HasWordPrefix(w[j+1:], "SET", "NOT", "NULL") {
			columns = append(columns, SourceWordAt(w, sourceWords, j))
		}
	}
	return columns
}

// CreatesTableFromQuery reports when a table's creation can supply rows.
// SELECT can appear without AS. Other query forms need the top-level AS
// that introduces the query, outside generated column definitions.
func CreatesTableFromQuery(w []string) bool {
	if slices.Contains(w, "SELECT") {
		return true
	}
	at := topLevelWord(w, "AS")
	if at < 0 {
		return false
	}
	for i := at + 1; i < len(w); i++ {
		switch w[i] {
		case "(":
			continue
		case "TABLE", "VALUES", "WITH", "EXECUTE":
			return true
		default:
			return false
		}
	}
	return false
}

// CreatedTableRef returns the normalized reference of the table a CREATE
// TABLE statement creates, or "" for any other statement. Temporary-table
// modifiers and IF NOT EXISTS are skipped.
func CreatedTableRef(w []string) string {
	return CreatedTable(w, w).Normalized
}

// CreatesTableIfNotExists reports a CREATE TABLE IF NOT EXISTS statement: one
// that may find the table already there, holding rows.
func CreatesTableIfNotExists(w []string) bool {
	ref, end := createdTableAt(w, w)
	return ref.Normalized != "" && HasWordSeq(w[:end], "IF", "NOT", "EXISTS")
}

// CreatedTable returns the table a CREATE TABLE statement creates, as the
// author spelled it and normalized, or the zero value for any other statement.
// Temporary-table modifiers and IF NOT EXISTS are skipped.
func CreatedTable(w, sourceWords []string) TableReference {
	ref, _ := createdTableAt(w, sourceWords)
	return ref
}

// createdTableAt is [CreatedTable] and the index past the table's name.
func createdTableAt(w, sourceWords []string) (TableReference, int) {
	if len(w) == 0 || w[0] != "CREATE" {
		return TableReference{}, 0
	}
	j := 1
	for j < len(w) {
		switch w[j] {
		case "GLOBAL", "LOCAL", "TEMPORARY", "TEMP", "UNLOGGED":
			j++
			continue
		}
		break
	}
	if j >= len(w) || w[j] != "TABLE" {
		return TableReference{}, 0
	}
	j++
	if j+2 < len(w) && w[j] == "IF" && w[j+1] == "NOT" && w[j+2] == "EXISTS" {
		j += 3
	}
	return TableRefAt(w, sourceWords, j)
}

// TableRefAt reads a possibly schema-qualified table reference at w[j] and
// returns separate display and comparison forms plus the index past its end.
func TableRefAt(w, sourceWords []string, j int) (TableReference, int) {
	identifier, next, ok := tablePartAt(w, sourceWords, j)
	if !ok {
		return TableReference{}, j
	}
	displayParts := []string{identifier.Name}
	normalizedParts := []string{identifier.Normalized}
	j = next
	for j < len(w) && w[j] == "." {
		// SQL Server's `db..t` leaves the schema out.
		if HasWordPrefix(w[j:], ".", ".") {
			displayParts, normalizedParts = append(displayParts, ""), append(normalizedParts, "")
			j++
		}
		identifier, next, ok = tablePartAt(w, sourceWords, j+1)
		if !ok {
			break
		}
		displayParts = append(displayParts, identifier.Name)
		normalizedParts = append(normalizedParts, identifier.Normalized)
		j = next
	}
	return TableReference{
		Name:       strings.Join(displayParts, "."),
		Normalized: strings.Join(normalizedParts, "."),
	}, j
}

// tablePartAt is [IdentifierAt] for one part of a table's name, which may also
// be SQL Server's temporary table #t or ##t, or its table variable @t.
func tablePartAt(w, sourceWords []string, index int) (TableReference, int, bool) {
	switch {
	case index < len(w) && len(w[index]) > 1 && w[index][0] == '#':
		return TableReference{Name: SourceWordAt(w, sourceWords, index), Normalized: w[index]}, index + 1, true
	case index+1 < len(w) && w[index] == "@" && IdentLike(w[index+1]):
		return TableReference{Name: "@" + SourceWordAt(w, sourceWords, index+1), Normalized: "@" + w[index+1]}, index + 2, true
	default:
		return IdentifierAt(w, sourceWords, index)
	}
}

// IdentifierAt reads one identifier at index: a bare or quoted word, or a
// bracketed name. It returns the reference, the position after it, and
// whether one was there.
func IdentifierAt(w, sourceWords []string, index int) (TableReference, int, bool) {
	if index >= len(w) {
		return TableReference{}, index, false
	}
	if IdentLike(w[index]) {
		return TableReference{
			Name:       SourceWordAt(w, sourceWords, index),
			Normalized: NormalizeIdent(w[index]),
		}, index + 1, true
	}
	if w[index] != "[" {
		return TableReference{}, index, false
	}
	end := index + 1
	for end < len(w) && w[end] != "]" {
		end++
	}
	if end == index+1 || end >= len(w) {
		return TableReference{}, index, false
	}
	return TableReference{
		Name:       "[" + strings.Join(sourceWords[index+1:end], " ") + "]",
		Normalized: strings.ToUpper(strings.Join(w[index+1:end], " ")),
	}, end + 1, true
}

// TableReference is a table a statement names: as the author spelled it, and
// normalized for comparison.
type TableReference struct {
	Name       string
	Normalized string
}

// AlterTableReference is the table an ALTER TABLE statement alters, past ONLY
// and IF EXISTS; the zero value for any other statement.
func AlterTableReference(w, sourceWords []string) TableReference {
	if !HasWordPrefix(w, "ALTER", "TABLE") {
		return TableReference{}
	}
	j := 2
	for j < len(w) {
		if w[j] == "ONLY" {
			j++
			continue
		}
		if next := SkipIfExists(w, j); next != j {
			j = next
			continue
		}
		break
	}
	ref, _ := TableRefAt(w, sourceWords, j)
	return ref
}

// SourceWordAt is the word at index as the author spelled it, or the
// uppercased word where the source spelling is missing.
func SourceWordAt(words, sourceWords []string, index int) string {
	if index < len(sourceWords) {
		return sourceWords[index]
	}
	return words[index]
}

// NormalizeIdent strips identifier quoting and uppercases for comparison.
func NormalizeIdent(word string) string {
	if len(word) >= 2 && word[0] == '[' && word[len(word)-1] == ']' {
		return strings.ToUpper(strings.ReplaceAll(word[1:len(word)-1], "]]", "]"))
	}
	return strings.ToUpper(strings.Trim(word, "`\"[]"))
}

// RefersToCreated reports whether ref names one of the created tables,
// comparing full references when both sides are schema-qualified and last
// components otherwise.
func RefersToCreated(created map[string]bool, ref string) bool {
	if ref == "" {
		return false
	}
	if created[ref] {
		return true
	}
	last := ref[strings.LastIndex(ref, ".")+1:]
	for c := range created {
		if c[strings.LastIndex(c, ".")+1:] != last {
			continue
		}
		if !strings.Contains(ref, ".") || !strings.Contains(c, ".") {
			return true
		}
	}
	return false
}

// AlterColumnTypeClause reports whether the clause at i is an ALTER [COLUMN]
// name [SET DATA] TYPE clause.
func AlterColumnTypeClause(w []string, i int) bool {
	if i >= len(w) || w[i] != "ALTER" {
		return false
	}
	j := i + 1
	if j < len(w) && w[j] == "COLUMN" {
		j++
	}
	j = SkipIfExists(w, j)
	if j >= len(w) || !IdentLike(w[j]) {
		return false
	}
	k := j + 1
	if k+1 < len(w) && w[k] == "SET" && w[k+1] == "DATA" {
		k += 2
	}
	return k < len(w) && w[k] == "TYPE"
}

// RestatedColumnClause reports SQL Server's ALTER COLUMN name type ..., which names the
// type with no word before it and has to, whatever else the clause changes. It returns
// the column and where the type starts. The words it refuses begin every other engine's
// clause of the same shape, and a MASKED or SPARSE clause on SQL Server itself.
func RestatedColumnClause(w, sourceWords []string, i int) (column TableReference, typeStart int, ok bool) {
	end := ClauseEnd(w, i)
	if i+1 >= end || w[i] != "ALTER" || w[i+1] != "COLUMN" {
		return TableReference{}, 0, false
	}
	column, typeStart, ok = IdentifierAt(w, sourceWords, SkipIfExists(w, i+2))
	if !ok || typeStart >= end {
		return TableReference{}, 0, false
	}
	switch w[typeStart] {
	case "SET", "DROP", "TYPE", "ADD", "RESET", "RESTART":
		return TableReference{}, 0, false
	default:
		return column, typeStart, true
	}
}

// RedefinesPrimaryKey reports one statement that drops a primary key
// and adds another.
//
// Both halves in one statement is the point: dropping alone is rewrite/drop-primary-key and
// integrity/drop-primary-key's subject, adding alone is rewrite/add-primary-key's and locking/add-primary-key's, and the redefinition
// costs what neither of those reports on its own.
func RedefinesPrimaryKey(w []string) bool {
	if !IsAlterTable(w) {
		return false
	}
	dropped := ScanDropPrimaryKey(w) || ScanDropClause(w, "DROP", "CONSTRAINT")
	return dropped && ScanAddPrimaryKey(w)
}

// Plural is the suffix that makes a count of n read as English: "s" unless n
// is one.
func Plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// ParseTypeParams reads an optional ( n [, m] ) after a type keyword.
func ParseTypeParams(words []string, j int) ([]int, int, bool) {
	if j >= len(words) || words[j] != "(" {
		return nil, j, true
	}
	var params []int
	k := j + 1
	for k < len(words) {
		switch words[k] {
		case ")":
			return params, k + 1, true
		case ",":
			k++
			continue
		}
		n, err := strconv.Atoi(words[k])
		if err != nil {
			return nil, j, false
		}
		params = append(params, n)
		k++
	}
	return nil, j, false
}

// ClauseEndFrom is the end of the clause a word index sits in.
func ClauseEndFrom(w []string, index int) int {
	in := 0
	for _, start := range ClauseStarts(w) {
		if start > index {
			break
		}
		in = start
	}
	return ClauseEnd(w, in)
}

// ScanModifyChange reports whether an ALTER TABLE statement rewrites a column
// via the MySQL-family MODIFY/CHANGE clauses (COLUMN keyword optional).
func ScanModifyChange(w []string) bool {
	for _, i := range ClauseStarts(w) {
		if i >= len(w) || (w[i] != "MODIFY" && w[i] != "CHANGE") {
			continue
		}
		j := i + 1
		if j < len(w) && w[j] == "COLUMN" {
			j++
		}
		j = SkipIfExists(w, j)
		if j < len(w) && IdentLike(w[j]) {
			return true
		}
	}
	return false
}

// AddedColumnPolicy selects the dialect's ADD syntax and the value
// sources that the caller counts as missing.
type AddedColumnPolicy struct {
	BareList bool
	// Atlas MF103 also considers columns the server fills.
	IncludeGenerated bool
}

// NonNullableAddedColumnSubjects returns the required columns an ALTER TABLE
// adds without a non-null default.
func NonNullableAddedColumnSubjects(w, sourceWords []string, policy AddedColumnPolicy) []lintext.Subject {
	table := AlterTableReference(w, sourceWords)
	var subjects []lintext.Subject
	for _, column := range AddedColumns(w, policy.BareList) {
		start, end := column.Name+1, column.End
		clause := w[start:end]
		shape := column.Constraints(w)
		if shape.NotNull && !shape.DefaultValue && (policy.IncludeGenerated || !shape.Generated) {
			subjects = append(subjects, lintext.Subject{
				Kind:     lintext.SubjectColumn,
				Name:     SourceWordAt(w, sourceWords, start-1),
				Parent:   table.Name,
				DataType: ColumnDataType(clause, sourceWords[start:end]),
			})
		}
	}
	return subjects
}

// ColumnDataType is the type part of a column definition as written: the
// words before the first constraint word outside parentheses.
func ColumnDataType(definition, sourceDefinition []string) string {
	end := len(definition)
	depth := 0
	for i, word := range definition {
		switch word {
		case "(", "[":
			depth++
		case ")", "]":
			depth = max(0, depth-1)
		default:
			if depth == 0 && ColumnConstraintWord(word) {
				end = i
				return strings.Join(sourceDefinition[:end], " ")
			}
		}
	}
	return strings.Join(sourceDefinition[:end], " ")
}

// ColumnConstraintWord reports a word that starts a column constraint or
// attribute after the type.
func ColumnConstraintWord(word string) bool {
	switch word {
	case "CHECK", "COLLATE", "COMMENT", "CONSTRAINT", "DEFAULT", "GENERATED",
		"IDENTITY", "NOT", "NULL", "PRIMARY", "REFERENCES", "UNIQUE":
		return true
	default:
		return false
	}
}

// DroppedTables returns the tables a DROP TABLE names and whether every one was
// read. A drop with a name that was not read stays destructive: an unknown
// table is not a safe one.
func DroppedTables(w, sourceWords []string) ([]TableReference, bool) {
	var tables []TableReference
	j := SkipIfExists(w, 2)
	for {
		if j < len(w) && w[j] == "ONLY" {
			j++
		}
		ref, next := TableRefAt(w, sourceWords, j)
		if ref.Normalized == "" {
			return tables, false
		}
		tables = append(tables, ref)
		if next < len(w) && w[next] == "*" {
			next++
		}
		if next >= len(w) || w[next] != "," {
			return tables, true
		}
		j = next + 1
	}
}

// ColumnConstraints describes top-level constraints on an added column.
// A DEFAULT expression or CHECK predicate may contain the same words.
type ColumnConstraints struct {
	Column                                                    int
	DefaultValue, Unique, Check, References, NullsNotDistinct bool
	NotNull, Generated                                        bool
}

// InlineConstraints recognizes a single ADD COLUMN clause. A missing
// default or explicit DEFAULT NULL leaves existing rows null.
func InlineConstraints(w []string, i int) ColumnConstraints {
	start, end, ok := AddColumnClause(w, i)
	if !ok {
		return ColumnConstraints{}
	}
	return AddedColumn{Name: start - 1, End: end}.Constraints(w)
}

// Constraints reads inline constraints on this column only.
func (a AddedColumn) Constraints(w []string) ColumnConstraints {
	start, end := a.Name+1, a.End
	shape := ColumnConstraints{Column: start - 1}
	depth := 0
	for j := start; j < end; j++ {
		switch w[j] {
		case "(":
			depth++
		case ")":
			depth--
		default:
			if depth != 0 {
				continue
			}
			switch w[j] {
			case "NOT":
				shape.NotNull = shape.NotNull || HasWordPrefix(w[j:end], "NOT", "NULL")
			case "PRIMARY":
				shape.NotNull = shape.NotNull || HasWordPrefix(w[j:end], "PRIMARY", "KEY")
			case "UNIQUE":
				shape.Unique = true
				shape.NullsNotDistinct = HasWordPrefix(w[j+1:end], "NULLS", "NOT", "DISTINCT")
			case "CHECK":
				shape.Check = true
			case "REFERENCES":
				shape.References = true
			default:
				shape.readFill(w[start:end], j-start)
			}
		}
	}
	return shape
}

// readFill recognizes a value supplied by the type or a top-level option.
// The definition starts with the type and excludes the column name.
func (s *ColumnConstraints) readFill(definition []string, i int) {
	switch definition[i] {
	case "GENERATED", "IDENTITY", "AUTO_INCREMENT":
		// A type, constraint or referenced table can have a name
		// such as IDENTITY without supplying a value.
		if i > 0 && definition[i-1] != "CONSTRAINT" && definition[i-1] != "REFERENCES" && definition[i-1] != "." {
			s.Generated = true
		}
	case "AS":
		s.Generated = s.Generated || HasWordPrefix(definition[i:], "AS", "(")
	case "SERIAL", "BIGSERIAL", "SMALLSERIAL", "SERIAL2", "SERIAL4", "SERIAL8":
		s.Generated = s.Generated || i == 0 && (len(definition) < 2 || definition[1] != ".")
	case "DEFAULT":
		// ON DELETE or ON UPDATE SET DEFAULT uses the column's default.
		// The action does not declare one.
		if i > 0 && definition[i-1] == "SET" {
			return
		}
		value := definition[i+1:]
		s.DefaultValue = !HasWordPrefix(value, "NULL") && !HasWordPrefix(value, "(", "NULL", ")")
	}
}

// RiskyUnique reports whether building the inline index can reject
// existing rows. Ordinary unique indexes admit multiple nulls.
func (s ColumnConstraints) RiskyUnique() bool {
	return s.Unique && (s.DefaultValue || s.NullsNotDistinct)
}

// ExchangedTables reads ClickHouse's EXCHANGE TABLES a AND b, which swaps the
// names of two tables in one step.
func ExchangedTables(w, sourceWords []string) (a, b TableReference, ok bool) {
	if !HasWordPrefix(w, "EXCHANGE", "TABLES") {
		return a, b, false
	}
	first, next := TableRefAt(w, sourceWords, 2)
	if first.Normalized == "" || next >= len(w) || w[next] != "AND" {
		return a, b, false
	}
	second, _ := TableRefAt(w, sourceWords, next+1)
	return first, second, second.Normalized != ""
}
