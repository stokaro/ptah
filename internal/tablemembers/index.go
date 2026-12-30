// Package tablemembers groups declaration candidates for repeated table
// captures. The capture still decides ownership, including ambiguous names.
package tablemembers

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// Index holds positions in an immutable declaration. Rebuild it when a member
// changes owners or a declaration list changes order.
type Index struct {
	source                         *schemamodel.Database
	semantics                      identifier.Semantics
	fields                         map[string][]int
	embedded                       map[string]bool
	constraints, indexes, triggers references
}

type references struct {
	named    map[string][]int
	implicit map[string][]int
}

func (r *references) record(i int, name, owner string) {
	if r.named == nil {
		r.named = make(map[string][]int)
		r.implicit = make(map[string][]int)
	}
	if name = strings.TrimSpace(name); name != "" {
		r.named[name] = append(r.named[name], i)
	} else {
		r.implicit[owner] = append(r.implicit[owner], i)
	}
}

func (r references) candidates(t schemamodel.Table) []int {
	return ordered(r.named[t.QualifiedName()], r.named[t.Name], r.implicit[t.StructName])
}

// ordered joins the distinct ways to name a table in declaration order.
// An unqualified table can reach the same member through both names.
func ordered(a, b, c []int) []int {
	if len(b) == 0 && len(c) == 0 {
		return a
	}
	if len(a) == 0 && len(c) == 0 {
		return b
	}
	if len(a) == 0 && len(b) == 0 {
		return c
	}
	positions := slices.Concat(a, b, c)
	slices.Sort(positions)
	return slices.Compact(positions)
}

// New groups the source once for all captures using semantics.
func New(source *schemamodel.Database, semantics identifier.Semantics) *Index {
	m := &Index{source: source, semantics: semantics, fields: make(map[string][]int), embedded: make(map[string]bool)}
	for i := range source.Fields {
		owner := source.Fields[i].StructName
		m.fields[owner] = append(m.fields[owner], i)
	}
	for _, e := range source.EmbeddedFields {
		m.embedded[e.StructName] = true
	}
	for i := range source.Constraints {
		c := &source.Constraints[i]
		m.constraints.record(i, c.Table, c.StructName)
	}
	for i := range source.Indexes {
		index := &source.Indexes[i]
		m.indexes.record(i, index.TableName, index.StructName)
	}
	// A trigger can match by normalized identity or by its exact bare name.
	for i := range source.Triggers {
		if i == 0 {
			m.triggers.named = make(map[string][]int)
			m.triggers.implicit = make(map[string][]int)
		}
		name := source.Triggers[i].Table
		key := semantics.QualifiedTableIdentityKey(name)
		m.triggers.named[key] = append(m.triggers.named[key], i)
		m.triggers.implicit[name] = append(m.triggers.implicit[name], i)
	}
	return m
}

// Declare returns the same independent snapshot as schemacapture.DeclareTable.
// Keep the full set of relations for trigger resolution and all helper fields
// for a struct with a raw embedding.
func (m *Index) Declare(table schemamodel.Table) schemacapture.TableDeclaration {
	view := *m.source
	if !m.embedded[table.StructName] {
		view.EmbeddedFields = nil
		view.Fields = take(view.Fields, m.fields[table.StructName])
	}
	view.Constraints = take(view.Constraints, m.constraints.candidates(table))
	view.Indexes = take(view.Indexes, m.indexes.candidates(table))
	if len(view.Triggers) > 0 {
		key := m.semantics.QualifiedTableIdentityKey(table.QualifiedName())
		view.Triggers = take(view.Triggers, ordered(m.triggers.named[key], m.triggers.implicit[table.Name], nil))
	}
	return schemacapture.DeclareTable(&view, table, m.semantics)
}

func take[T any](items []T, positions []int) []T {
	if len(positions) == 0 {
		return nil
	}
	if positions[len(positions)-1]-positions[0]+1 == len(positions) {
		return items[positions[0] : positions[0]+len(positions)]
	}
	values := make([]T, len(positions))
	for i, pos := range positions {
		values[i] = items[pos]
	}
	return values
}

// PrimaryKeyFacets returns the writable slot in the original declaration.
// Facet normalization must update the original constraint, even when the
// candidates are interleaved with declarations on another table.
func (m *Index) PrimaryKeyFacets(table *schemamodel.Table) *schemaext.Facets {
	var own []*schemamodel.Constraint
	for _, i := range m.constraints.candidates(*table) {
		constraint := &m.source.Constraints[i]
		if schemacapture.Owns(*table, *constraint) {
			own = append(own, constraint)
		}
	}
	return schemacapture.PrimaryKeyFacets(table, own)
}
