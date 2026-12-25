package atlasfilter

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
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
	// effectiveSchema resolves the schema of a name written without one.
	effectiveSchema func(string) string
}

// generatedRelation is one declared relation.
type generatedRelation struct {
	// table is the relation as the selectors of its children address it.
	table schemamodel.Table
	// spelled is the relation's name as a child writes it in full.
	spelled string
	// view reports a view or a materialized view.
	view bool
}

// newGeneratedRelations collects the relations of db. fold is
// [exclusionState.fold].
func newGeneratedRelations(db *schemamodel.Database, fold identifier.Fold, effectiveSchema func(string) string) generatedRelations {
	out := generatedRelations{effectiveSchema: effectiveSchema}
	for _, table := range db.Tables {
		out.relations = append(out.relations, generatedRelation{table: table, spelled: table.QualifiedName()})
	}
	for _, view := range db.Views {
		out.relations = append(out.relations, newGeneratedView(view.Name, fold))
	}
	for _, view := range db.MaterializedViews {
		out.relations = append(out.relations, newGeneratedView(view.Name, fold))
	}
	return out
}

func newGeneratedView(spelled string, fold identifier.Fold) generatedRelation {
	return generatedRelation{table: generatedViewTable(spelled, fold), spelled: strings.TrimSpace(spelled), view: true}
}

// generatedViewTable is the schema and the name a declared view writes in one
// string. With a fold, a name keeps the spelling its statement wrote, quotes
// included, which a selector is judged against; see [storedSpelling].
func generatedViewTable(spelled string, fold identifier.Fold) schemamodel.Table {
	spelled = strings.TrimSpace(spelled)
	schema, name := splitQualified(spelled)
	if ref, ok := tableref.Parse(spelled); ok && fold == "" {
		name = ref.Name
	}
	return schemamodel.Table{Schema: schema, Name: name}
}

// owner returns the relation a child belongs to: the table of its struct, the
// relation it names in full or in the default schema, and then any relation of
// the bare name it writes. A child whose owner the description does not declare
// belongs to the relation it names, which no selector took out.
func (r generatedRelations) owner(structName, name string) generatedRelation {
	name = strings.TrimSpace(name)
	ref, parsed := tableref.Parse(name)
	matchers := []func(generatedRelation) bool{
		func(held generatedRelation) bool {
			return !held.view && held.table.StructName == structName && tableMatchesName(held.table, name)
		},
		func(held generatedRelation) bool {
			return name != "" && (held.spelled == name || parsed && held.table.Name == ref.Name &&
				r.effectiveSchema(held.table.Schema) == r.effectiveSchema(ref.Schema))
		},
		func(held generatedRelation) bool {
			return parsed && !ref.Qualified && held.table.Name == ref.Name
		},
	}
	for _, matches := range matchers {
		if i := slices.IndexFunc(r.relations, matches); i >= 0 {
			return r.relations[i]
		}
	}
	return newGeneratedView(name, "")
}
