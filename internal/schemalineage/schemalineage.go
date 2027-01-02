// Package schemalineage derives column-to-column dependencies from the view and
// materialized-view bodies a schema declares.
//
// # What this answers
//
// "What breaks if I drop this column." Ptah models views and reads their
// bodies, but nothing connected a base column to the view column it feeds, so
// the question could only be answered after the drop. The edges here are
// ordinary static analysis over material the schema model already holds: no
// server, no account, no hosted service (stokaro/ptah#1712).
//
// # Why undecidability is part of the result
//
// A view body is SQL, and SQL says things this package does not resolve: a
// function call over three columns, a UNION, a subquery in the select list. The
// honest answer for those is "this view has a dependency I did not resolve",
// not silence. [Result.Undecided] carries them, so a caller asking "is it safe
// to drop this column" can tell "nothing depends on it" from "I could not
// tell" -- a distinction that decides whether the answer may be trusted.
package schemalineage

import (
	"sort"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// Edge is one column-to-column dependency: a base column feeding a view column.
type Edge struct {
	// FromTable and FromColumn name the source the view reads.
	FromTable  string `json:"from_table"`
	FromColumn string `json:"from_column"`
	// ToView and ToColumn name the view column that source feeds.
	ToView   string `json:"to_view"`
	ToColumn string `json:"to_column"`
	// Materialized reports whether the consuming view is materialized.
	Materialized bool `json:"materialized,omitempty"`
}

// ViewRead is one source column read by a view outside its select list.
type ViewRead struct {
	Table        string `json:"table"`
	Column       string `json:"column"`
	ByView       string `json:"by_view"`
	Materialized bool   `json:"materialized,omitempty"`
}

// ViewSource is the relation a resolved view selects from. A view can read a
// relation without one of its columns, as count(*) does, and no edge names the
// relation then.
type ViewSource struct {
	Relation string
	ByView   string
	// Function reports that the FROM clause calls a function of that name, so
	// the rows come from no relation.
	Function bool
}

// Undecided records a view body this package could not fully resolve, and why.
//
// It names the view rather than a column because the whole body is what went
// unresolved: a caller cannot know which columns would have appeared.
type Undecided struct {
	View   string `json:"view"`
	Reason string `json:"reason"`
	// Materialized reports whether the unresolved view is materialized.
	Materialized bool `json:"materialized,omitempty"`
}

// Result is the derived lineage plus what could not be derived.
type Result struct {
	Edges     []Edge      `json:"edges"`
	Reads     []ViewRead  `json:"reads,omitempty"`
	Undecided []Undecided `json:"undecided,omitempty"`
	// Sources are the relations of the resolved views. No document holds them:
	// the reader of one learns a relation from its edges.
	Sources []ViewSource `json:"-"`
}

// Derive returns the column-level edges a schema's views declare.
//
// Edges are sorted, so two runs over the same schema produce the same document
// and a diff of two schemas is a diff of their lineage rather than of Go's map
// iteration order.
func Derive(db *schemamodel.Database) Result {
	return DeriveForDialect(db, "")
}

// DeriveForDialect is [Derive] for bodies written in dialect's SQL. It
// matters for a dialect with a lexer of its own, such as an engine whose
// provider scans its text, and for one that names a table by one path. On
// YDB a double-quoted text is a string rather than a name, and a table is a
// path, `dir/sub/t`, which a FROM names as one quoted identifier. The source
// of an edge is then the table's Ptah name, `dir/sub.t`, the name a view in
// that directory goes by too, so a view over a view links up. Every other
// dialect reads as [Derive] does.
func DeriveForDialect(db *schemamodel.Database, dialect string) Result {
	return deriveForReading(db, readingFor(dialect))
}

// DeriveQualified keeps schema qualifiers on a view's source tables so a
// catalog read of several schemas can tell their namesakes apart.
func DeriveQualified(db *schemamodel.Database, dialect string) Result {
	reading := readingFor(dialect)
	reading.qualified = true
	return deriveForReading(db, reading)
}

func deriveForReading(db *schemamodel.Database, reading bodyReading) Result {
	if db == nil {
		return Result{}
	}
	columns := columnsByTable(db, reading)
	var result Result
	for _, view := range db.Views {
		result.absorb(deriveView(view.Name, view.Body, false, columns, reading))
	}
	for _, view := range db.MaterializedViews {
		result.absorb(deriveView(view.Name, view.Body, true, columns, reading))
	}
	sort.Slice(result.Edges, func(i, j int) bool {
		a, b := result.Edges[i], result.Edges[j]
		if a.ToView != b.ToView {
			return a.ToView < b.ToView
		}
		if a.ToColumn != b.ToColumn {
			return a.ToColumn < b.ToColumn
		}
		if a.FromTable != b.FromTable {
			return a.FromTable < b.FromTable
		}
		return a.FromColumn < b.FromColumn
	})
	sort.Slice(result.Reads, func(i, j int) bool {
		a, b := result.Reads[i], result.Reads[j]
		if a.ByView != b.ByView {
			return a.ByView < b.ByView
		}
		if a.Table != b.Table {
			return a.Table < b.Table
		}
		return a.Column < b.Column
	})
	sort.Slice(result.Sources, func(i, j int) bool { return result.Sources[i].ByView < result.Sources[j].ByView })
	sort.Slice(result.Undecided, func(i, j int) bool {
		return result.Undecided[i].View < result.Undecided[j].View
	})
	return result
}

func (r *Result) absorb(other Result) {
	r.Edges = append(r.Edges, other.Edges...)
	r.Reads = append(r.Reads, other.Reads...)
	r.Undecided = append(r.Undecided, other.Undecided...)
	r.Sources = append(r.Sources, other.Sources...)
}

// columnIndex keeps a qualified key for each table. A bare name resolves
// only when it names one table. An empty entry marks an ambiguous name.
type columnIndex struct {
	fields  map[string][]string
	bare    map[string]string
	reading bodyReading
	names   identifier.Semantics
}

func columnsByTable(db *schemamodel.Database, reading bodyReading) columnIndex {
	byStruct := make(map[string][]string, len(db.Tables))
	for _, field := range db.Fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], field.Name)
	}
	index := columnIndex{
		fields:  make(map[string][]string, len(db.Tables)),
		bare:    make(map[string]string, len(db.Tables)),
		reading: reading,
		names:   identifier.ForDialect(reading.dialect),
	}
	for _, table := range db.Tables {
		name := index.key(tableref.Canonical("", table.Name))
		qualified := tableref.Canonical(table.Schema, table.Name)
		if _, seen := index.bare[name]; seen {
			index.bare[name] = ""
		} else {
			index.bare[name] = qualified
		}
		index.fields[index.key(qualified)] = byStruct[table.StructName]
	}
	return index
}

// key compares stored names. On a target that folds bare identifiers,
// folding a catalog name again would merge distinct quoted names.
func (idx columnIndex) key(name string) string {
	if idx.reading.fold != "" {
		return name
	}
	return strings.ToLower(name)
}

// resolve preserves explicit names of unknown sources. A view may read
// another view whose fields are outside the table inventory.
func (idx columnIndex) resolve(name string) (display, key string, ok bool) {
	key = idx.key(name)
	part, parsed := tableref.Parse(name)
	if !parsed || !part.Qualified {
		if match, known := idx.bare[key]; known {
			if match == "" {
				return "", "", false
			}
			name, key = match, idx.key(match)
			part, parsed = tableref.Parse(name)
		}
	}
	display = name
	if parsed && part.Qualified && idx.key(part.Schema) == idx.key(idx.names.DefaultSchema) {
		bare := tableref.Canonical("", part.Name)
		if _, known := idx.fields[key]; !known {
			key = idx.key(bare)
		}
		if !idx.reading.qualified {
			display = bare
		}
	}
	return display, key, true
}

func lowerName(name string) string { return strings.ToLower(unquote(name)) }

func sameName(a, b string) bool { return lowerName(a) == lowerName(b) }
