package atlasfilter

import (
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

// generatedRelations is every relation a declared index or trigger may belong
// to: the tables, views and materialized views of a whole description, the
// ones a selection leaves out included. An index is a table's or a
// materialized view's, and an INSTEAD OF trigger is a view's.
//
// A child names its owner here first, and the selection is asked about that
// owner second, as the database side asks about the owner a read reports.
// Looked up among the tables alone, a view's child belongs to nothing and
// leaves the declared side only, so an unchanged database is planned with a
// DROP INDEX or a DROP TRIGGER. Looked up among the kept relations alone, a
// name without a schema finds a kept relation of the same name in another
// schema.
type generatedRelations struct {
	relations []generatedRelation
	// names is how the target compares the names of the description.
	names relationNames
	// byStruct, byIdentity and byBareName are positions in relations: the
	// tables of a struct, the first relation of an identity, and the only
	// one of a bare name in any schema, or ambiguousName where there are more.
	byStruct   map[string][]int
	byIdentity map[relationID]int
	byBareName map[string]int
}

// generatedRelation is one declared relation.
type generatedRelation struct {
	// table is the relation as the selectors of its children address it.
	table schemamodel.Table
	// kind says what declares it.
	kind relationKind
}

// relationKind is what a description declares a relation as.
type relationKind int

const (
	// undeclared is a relation a child names and the description does not
	// declare.
	undeclared relationKind = iota
	declaredTable
	declaredView
)

// newGeneratedRelations collects the relations of db, whose names compare as
// names says.
func newGeneratedRelations(db *schemamodel.Database, names relationNames) generatedRelations {
	out := generatedRelations{
		names:      names,
		byStruct:   make(map[string][]int, len(db.Tables)),
		byIdentity: make(map[relationID]int, len(db.Tables)),
		byBareName: make(map[string]int, len(db.Tables)),
	}
	for _, table := range db.Tables {
		out.byStruct[table.StructName] = append(out.byStruct[table.StructName], len(out.relations))
		out.add(generatedRelation{table: table, kind: declaredTable})
	}
	for _, view := range db.Views {
		out.add(generatedRelation{table: names.relation(view.Name), kind: declaredView})
	}
	for _, view := range db.MaterializedViews {
		out.add(generatedRelation{table: names.relation(view.Name), kind: declaredView})
	}
	return out
}

func (r *generatedRelations) add(relation generatedRelation) {
	id, position := r.names.identity(relation.table), len(r.relations)
	r.relations = append(r.relations, relation)
	if _, ok := r.byIdentity[id]; !ok {
		r.byIdentity[id] = position
	}
	if _, ok := r.byBareName[id.name]; ok {
		position = ambiguousName
	}
	r.byBareName[id.name] = position
}

// ambiguousName is the position of a bare name that relations of two schemas
// have.
const ambiguousName = -1

// generatedViewTable is the schema and the name a declaration writes in one
// string, as [schemamodel.QualifyTableName] writes them. With a fold, a name
// keeps the spelling its statement wrote, quotes included, which a selector is
// judged against; see [storedSpelling]. There a string that the function does
// not write, such as APP."orders", has the quotes of the statement alone, and
// they stay too.
func generatedViewTable(spelled string, fold identifier.Fold) schemamodel.Table {
	spelled = strings.TrimSpace(spelled)
	ref, ok := tableref.Parse(spelled)
	if ok && (fold == "" || schemamodel.QualifyTableName(ref.Schema, ref.Name) == spelled) {
		return schemamodel.Table{Schema: ref.Schema, Name: ref.Name}
	}
	if parts := sqlident.SplitQualified(spelled); ok && ref.Qualified {
		return schemamodel.Table{Schema: parts[0], Name: parts[1]}
	}
	return schemamodel.Table{Name: spelled}
}

// declares reports whether the description declares relation, in its own schema.
func (r generatedRelations) declares(relation schemamodel.Table) bool {
	_, ok := r.byIdentity[r.names.identity(relation)]
	return ok
}

// owner returns the relation a child belongs to: the table of its struct, the
// relation it names in full or in the default schema, and then the only relation
// of the bare name it writes. A child whose owner the description does not declare
// belongs to the relation it names, which the database may hold.
func (r generatedRelations) owner(structName, name string) generatedRelation {
	for _, position := range r.byStruct[structName] {
		if held := r.relations[position]; r.names.matches(held.table, name) {
			return held
		}
	}
	return r.named(name)
}

// named returns the relation name refers to, as [generatedRelations.owner]
// does for a child no struct ties to a table.
func (r generatedRelations) named(name string) generatedRelation {
	written := r.names.relation(name)
	if written.Name == "" {
		return generatedRelation{}
	}
	if position, ok := r.byIdentity[r.names.identity(written)]; ok {
		return r.relations[position]
	}
	if position, ok := r.byBareName[r.names.key(written.Name)]; ok && position != ambiguousName && written.Schema == "" {
		return r.relations[position]
	}
	return generatedRelation{table: written}
}

// relationExcluded reports whether an index, trigger or grant leaves with its
// relation. A file may declare a trigger on a table or view it does not
// declare. Only the read can say which kind of relation a selector names
// then. An excluded schema takes every child, even without a read.
func (s *exclusionState) relationExcluded(owner generatedRelation) bool {
	table := owner.table
	if owner.kind != undeclared {
		return s.tableExcluded(table.Schema, table.Name)
	}
	if s.schemaExcluded(table.Schema) {
		return true
	}
	if s.liveKeys.read == nil {
		return false
	}
	if s.fold != "" {
		table.Schema, table.Name = storedSpelling(table.Schema, s.fold), storedSpelling(table.Name, s.fold)
	}
	key := s.names.identity(table)
	for _, held := range s.liveKeys.read.relations {
		if key == s.names.identity(schemamodel.Table{Schema: held.schema, Name: held.name}) {
			return s.matches(held.kind, qualifiedNameCandidates(s.effectiveSchema(held.schema), held.name)...)
		}
	}
	return false
}
