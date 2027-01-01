package deporder

import (
	"slices"

	"ptah.run/core/schemamodel"
)

// TableGraph is the table graph a plan orders tables by: the one schema's
// declarations give ([schemamodel.TableGraphOf]), joined with the one schema
// carries, whose entries come first.
//
// A plan cannot read the carried one alone. A declaration assembled in memory
// was never finalized and carries none, and an empty map looks the same as a
// table with no reference (stokaro/ptah#2471). Nor can it read the derived one
// alone: a caller can write an edge or a self-reference into the maps that no
// declaration states.
func TableGraph(schema *schemamodel.Database) schemamodel.TableGraph {
	graph := schemamodel.TableGraphOf(schema)
	for _, table := range schema.Tables {
		name := table.QualifiedName()
		dependencies := slices.Clone(schema.Dependencies[name])
		for _, derived := range graph.Dependencies[name] {
			if !slices.Contains(dependencies, derived) {
				dependencies = append(dependencies, derived)
			}
		}
		graph.Dependencies[name] = dependencies

		references := slices.Clone(schema.SelfReferencingForeignKeys[name])
		for _, derived := range graph.SelfReferences[name] {
			if !slices.ContainsFunc(references, derived.SameConstraint) {
				references = append(references, derived)
			}
		}
		if len(references) > 0 {
			graph.SelfReferences[name] = references
		}
	}
	return graph
}
