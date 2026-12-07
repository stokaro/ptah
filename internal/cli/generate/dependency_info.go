package generate

import (
	"fmt"
	"strings"

	"ptah.run/core/schemamodel"
)

// getDependencyInfo returns human-readable dependency information for debugging.
//
// This helper generates a formatted string that displays the complete dependency
// graph and table creation order. It's useful for debugging dependency issues,
// understanding the schema structure, and verifying that the topological sort
// has produced the expected results.
//
// The output includes:
//  1. Table Dependencies section: Shows each table and what it depends on
//  2. Table Creation Order section: Shows the final order for table creation
//
// Tables with no dependencies are clearly marked, making it easy to identify
// root tables in the dependency graph. This information is particularly valuable
// when troubleshooting circular dependencies or unexpected table ordering.
//
// Returns a formatted string containing dependency and ordering information.
//
// Example output:
//
//	Table Dependencies:
//	==================
//	users: (no dependencies)
//	categories: (no dependencies)
//	products: depends on [categories users]
//	orders: depends on [users products]
//
//	Table Creation Order:
//	====================
//	1. users
//	2. categories
//	3. products
//	4. orders
func getDependencyInfo(r *schemamodel.Database) string {
	var info strings.Builder
	info.WriteString("Table Dependencies:\n")
	info.WriteString("==================\n")

	// Dependencies is keyed by the qualified name, so a table declared in a
	// schema is looked up, and printed, as schema.table; a lookup by the bare
	// name finds nothing for it and reports a dependent table as a root.
	for _, table := range r.Tables {
		name := table.QualifiedName()
		deps := r.Dependencies[name]
		if len(deps) == 0 {
			fmt.Fprintf(&info, "%s: (no dependencies)\n", name)
		} else {
			fmt.Fprintf(&info, "%s: depends on %v\n", name, deps)
		}
	}

	info.WriteString("\nTable Creation Order:\n")
	info.WriteString("====================\n")
	for i, table := range r.Tables {
		fmt.Fprintf(&info, "%d. %s\n", i+1, table.QualifiedName())
	}

	return info.String()
}
