package lintkit

import (
	"strconv"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/descriptor"
)

// UniqueIndexSite is one unique index or constraint a statement builds.
type UniqueIndexSite struct {
	// Expressions marks a key with parts that cannot prove column uniqueness.
	Expressions bool
	// InlineColumn is the added column carrying an inline UNIQUE when End is positive.
	InlineColumn AddedColumn
	// Statement is the position of the statement in its file.
	Statement int
	// Name is the index or constraint name as written, empty when the
	// server picks one.
	Name string
	// Table is the indexed table and Columns its key columns, as written.
	Table   TableReference
	Columns []string
	// Concurrently and NullsNotDistinct are the PostgreSQL modifiers that
	// change what a failure leaves behind and what counts as a duplicate.
	Concurrently     bool
	NullsNotDistinct bool
	// Spelled is the clause head for the message: CREATE UNIQUE INDEX,
	// ADD UNIQUE, or a dialect's own, such as YQL's ADD INDEX.
	Spelled string
	// Failure is the engine's own words for the error a failed build ends
	// with, where the dialect's owner reported them; empty for the
	// spellings this package reads itself.
	Failure string
}

// UniqueIndexSites finds every unique index a file's statements build, in
// file order: the CREATE UNIQUE INDEX and ADD UNIQUE spellings, then, per
// statement, each one its dialect's owner reported as a
// [lintext.FactUniqueIndex] effect.
func UniqueIndexSites(statements []lintext.Statement) []UniqueIndexSite {
	return UniqueIndexSitesFor(statements, descriptor.Lint{})
}

// UniqueIndexSitesFor applies the dialect's ADD list and prefix key grammar.
func UniqueIndexSitesFor(statements []lintext.Statement, policy descriptor.Lint) []UniqueIndexSite {
	var sites []UniqueIndexSite
	for index := range statements {
		stmt := &statements[index]
		w := stmt.Words
		switch {
		case IsCreateIndex(w) && len(w) > 1 && w[1] == "UNIQUE":
			if site, ok := CreateUniqueIndexSite(w, stmt.SourceWords, policy); ok {
				site.Statement = index
				sites = append(sites, site)
			}
		case IsAlterTable(w):
			table := AlterTableReference(w, stmt.SourceWords)
			for _, column := range AddedColumns(w, policy.BareAddColumnList) {
				inline := column.Constraints(w)
				if inline.RiskyUnique() || policy.TypeRestatements == "mytype" && inline.Unique && inline.NotNull {
					sites = append(sites, UniqueIndexSite{
						Table: table, Statement: index, Columns: []string{SourceWordAt(w, stmt.SourceWords, column.Name)}, Spelled: "ADD COLUMN ... UNIQUE",
						InlineColumn: column, NullsNotDistinct: inline.NullsNotDistinct,
					})
				}
			}
			for _, i := range ClauseStarts(w) {
				site, ok := AddUniqueSite(w, stmt.SourceWords, i, policy)
				if !ok {
					continue
				}
				site.Statement = index
				site.Table = table
				sites = append(sites, site)
			}
		}
		for _, effect := range stmt.Effects {
			if effect.Fact != lintext.FactUniqueIndex {
				continue
			}
			sites = append(sites, UniqueIndexSite{
				Statement: index,
				Name:      effect.Object,
				Table:     TableReference{Name: effect.Table, Normalized: NormalizeReference(effect.Table)},
				Columns:   effect.Columns,
				Spelled:   effect.Clause,
				Failure:   effect.Failure,
			})
		}
	}
	return sites
}

// NormalizeReference folds a dotted reference as written the way
// [TableRefAt] folds the words it reads one from: each part stripped of its
// double quotes or backquotes and uppercased, the parts joined with a dot. A
// dot inside quotes belongs to its part.
func NormalizeReference(reference string) string {
	var parts []string
	var quote rune
	start := 0
	for i, r := range reference {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote == 0 && (r == '"' || r == '`'):
			quote = r
		case quote == 0 && r == '.':
			parts = append(parts, NormalizeIdent(reference[start:i]))
			start = i + 1
		}
	}
	parts = append(parts, NormalizeIdent(reference[start:]))
	return strings.Join(parts, ".")
}

// CreateUniqueIndexSite reads CREATE UNIQUE INDEX [CONCURRENTLY] [IF NOT
// EXISTS] [name] ON [ONLY] table [USING method] (columns) [NULLS NOT DISTINCT].
func CreateUniqueIndexSite(w, sourceWords []string, policy descriptor.Lint) (UniqueIndexSite, bool) {
	site := UniqueIndexSite{Spelled: "CREATE UNIQUE INDEX"}
	j := 3
	if j < len(w) && w[j] == "CONCURRENTLY" {
		site.Concurrently = true
		j++
	}
	j = SkipIfNotExists(w, j)
	if j < len(w) && w[j] != "ON" && IdentLike(w[j]) {
		site.Name = SourceWordAt(w, sourceWords, j)
		j++
	}
	if j+1 < len(w) && w[j] == "USING" {
		j += 2
	}
	if j >= len(w) || w[j] != "ON" {
		return site, false
	}
	j++
	if j < len(w) && w[j] == "ONLY" {
		j++
	}
	table, next := TableRefAt(w, sourceWords, j)
	if table.Normalized == "" {
		return site, false
	}
	site.Table = table
	j = next
	if j+1 < len(w) && w[j] == "USING" {
		j += 2
	}
	columns, next, expressions := uniqueKeyParts(w, sourceWords, j, policy)
	site.Expressions = expressions
	if len(columns) == 0 {
		return site, false
	}
	site.Columns = columns
	site.NullsNotDistinct = HasWordSeq(w[next:], "NULLS", "NOT", "DISTINCT")
	return site, true
}

// AddUniqueSite reads ADD [CONSTRAINT name] UNIQUE [INDEX|KEY] [name]
// [USING method] (columns) at a clause start.
func AddUniqueSite(w, sourceWords []string, i int, policy descriptor.Lint) (UniqueIndexSite, bool) {
	end := ClauseEnd(w, i)
	site := UniqueIndexSite{Spelled: "ADD UNIQUE"}
	j := i
	if j >= end || w[j] != "ADD" {
		return site, false
	}
	j++
	if j+1 < end && w[j] == "CONSTRAINT" && IdentLike(w[j+1]) {
		site.Name = SourceWordAt(w, sourceWords, j+1)
		j += 2
	}
	if j >= end || w[j] != "UNIQUE" {
		return site, false
	}
	j++
	if j < end && (w[j] == "INDEX" || w[j] == "KEY") {
		j++
	}
	switch {
	case HasWordPrefix(w[j:end], "NULLS", "NOT", "DISTINCT"):
		site.NullsNotDistinct = true
		j += 3
	case HasWordPrefix(w[j:end], "NULLS", "DISTINCT"):
		j += 2
	case j < end && (w[j] == "CLUSTERED" || w[j] == "NONCLUSTERED"):
		j++
	}
	name, j := UniqueNameAndMethod(w[:end], sourceWords, j)
	if name != "" {
		site.Name = name
	}
	columns, next, expressions := uniqueKeyParts(w[:end], sourceWords, j, policy)
	site.Expressions = expressions
	if len(columns) == 0 {
		return site, false
	}
	site.Columns = columns
	site.NullsNotDistinct = site.NullsNotDistinct || HasWordSeq(w[next:end], "NULLS", "NOT", "DISTINCT")
	return site, true
}

// UniqueNameAndMethod reads the optional index name and USING method between
// UNIQUE [INDEX|KEY] and the column list. The PostgreSQL USING INDEX form
// attaches an index that already exists: it names no column list, so the
// caller's column-list requirement is what keeps it from being a site.
func UniqueNameAndMethod(w, sourceWords []string, j int) (name string, next int) {
	if j < len(w) && w[j] != "(" && w[j] != "USING" && IdentLike(w[j]) {
		name = SourceWordAt(w, sourceWords, j)
		j++
	}
	if j+1 < len(w) && w[j] == "USING" {
		j += 2
	}
	return name, j
}

// KeyColumnList reads ( a, b (10), c DESC, (expr) ) and returns the column
// names it names, in order, and the index after the closing parenthesis.
// A key part that is an expression contributes no name.
func KeyColumnList(w, sourceWords []string, j int) ([]string, int, bool) {
	if j >= len(w) || w[j] != "(" {
		return nil, j, false
	}
	var columns []string
	depth := 0
	partStart := true
	for k := j; k < len(w); k++ {
		switch w[k] {
		case "(":
			depth++
			partStart = depth == 1
			continue
		case ")":
			depth--
			if depth == 0 {
				return columns, k + 1, len(columns) > 0
			}
		case ",":
			if depth == 1 {
				partStart = true
			}
		default:
			if depth == 1 && partStart && IdentLike(w[k]) {
				columns = append(columns, SourceWordAt(w, sourceWords, k))
			}
			partStart = false
		}
	}
	return nil, j, false
}

// LastComponent is the part of a dotted name after its last dot.
func LastComponent(word string) string {
	return word[strings.LastIndex(word, ".")+1:]
}

// Label names the site in a message: its clause head and, where the author
// gave one, its name.
func (s UniqueIndexSite) Label() string {
	if s.Name != "" {
		return s.Spelled + " " + s.Name
	}
	return s.Spelled
}

// Keep expressions in duplicate checks. The add-back reader needs plain
// columns and must never take a function name for proof of coverage.
func uniqueKeyParts(w, source []string, open int, policy descriptor.Lint) ([]string, int, bool) {
	if open >= len(w) || w[open] != "(" {
		return nil, open, false
	}
	var keys []string
	expressions := false
	for i := open + 1; i < len(w); {
		end := ClauseEnd(w, i)
		if end == i || end >= len(w) {
			break
		}
		part := w[i:end]
		switch {
		case part[0] == "(" || len(part) > 1 && (part[1] == "(" || part[1] == "."):
			expressions = true
			keys = append(keys, keyExpression(w, source, i, end, policy))
		case IdentLike(part[0]):
			keys = append(keys, SourceWordAt(w, source, i))
		default:
			return nil, open, false
		}
		if w[end] == ")" {
			return keys, end + 1, expressions
		}
		i = end + 1
	}
	return nil, open, false
}

func keyExpression(w, source []string, start, end int, policy descriptor.Lint) string {
	// The last parenthesis of the expression precedes ASC, DESC or an operator class.
	for end > start && w[end-1] != ")" {
		end--
	}
	// A bare name(n) indexes a prefix in the MySQL family. A functional
	// part is parenthesized, so (f(8)) remains a function call.
	if policy.TypeRestatements == "mytype" && end-start == 4 && IdentLike(w[start]) && w[start+1] == "(" {
		if length, err := strconv.Atoi(w[start+2]); err == nil && length > 0 {
			return "LEFT(" + SourceWordAt(w, source, start) + ", " + w[start+2] + ")"
		}
	}
	if end > start+1 && w[start] == "(" {
		start++
		end--
	}
	var b strings.Builder
	for i := start; i < end; i++ {
		if i > start && w[i] != "(" && w[i] != ")" && w[i] != "," && w[i] != "." && w[i-1] != "(" && w[i-1] != "." {
			b.WriteByte(' ')
		}
		b.WriteString(SourceWordAt(w, source, i))
	}
	return b.String()
}
