package deporder

import (
	"slices"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
)

// TableGraph is the table graph a plan orders tables by: the one schema's
// declarations give ([schemamodel.TableGraphOf]), joined with the one schema
// carries. scope is how the target reads the table a foreign key names, which
// decides the keys a table has on itself.
//
// A plan cannot read the carried one alone. A declaration assembled in memory
// was never finalized and carries none, and an empty map looks the same as a
// table with no reference (stokaro/ptah#2471). Nor can it read the derived one
// alone: a caller can write an edge or a self-reference into the maps that no
// declaration states. A carried self-reference that a field does declare is that
// field's key, and scope alone says whether it is one: the map was filled with
// no target known, before a key without a name got the one it is created under.
func TableGraph(schema *schemamodel.Database, scope tablelookup.Scope) schemamodel.TableGraph {
	graph := schemamodel.TableGraphOf(schema)
	graph.SelfReferences = schemamodel.SelfReferencesOf(schema, func(table schemamodel.Table, reference string) string {
		return tablelookup.ResolveReference(schema.Tables, table, reference, scope)
	})
	// Every key a field declares, whichever table it references.
	fieldKeys := schemamodel.SelfReferencesOf(schema, func(table schemamodel.Table, _ string) string { return table.QualifiedName() })
	for _, table := range schema.Tables {
		name := table.QualifiedName()
		dependencies := slices.Clone(schema.Dependencies[name])
		for _, derived := range graph.Dependencies[name] {
			if !slices.Contains(dependencies, derived) {
				dependencies = append(dependencies, derived)
			}
		}
		graph.Dependencies[name] = dependencies

		var written []schemamodel.SelfReferencingFK
		for _, carried := range schema.SelfReferencingForeignKeys[name] {
			if !slices.ContainsFunc(fieldKeys[name], func(key schemamodel.SelfReferencingFK) bool { return sameFieldKey(carried, key) }) {
				written = append(written, carried)
			}
		}
		if len(written) > 0 {
			graph.SelfReferences[name] = append(written, graph.SelfReferences[name]...)
		}
	}
	return graph
}

// sameFieldKey reports whether a and b are one key of one column: under one
// name, or with a name that one of them does not state.
func sameFieldKey(a, b schemamodel.SelfReferencingFK) bool {
	return a.FieldName == b.FieldName &&
		(a.ForeignKeyName == b.ForeignKeyName || a.ForeignKeyName == "" || b.ForeignKeyName == "")
}
