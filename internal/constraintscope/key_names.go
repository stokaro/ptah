package constraintscope

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
)

// SharesKeyNames reports whether a constraint of the given type, on any table of a
// schema, holds its name against a primary key of that schema the plan renames in
// place, on a target that renames keys. On Oracle every constraint of a schema does.
// On PostgreSQL and YugabyteDB a key holds its name through its index, and so does a
// UNIQUE or an exclusion constraint, while a CHECK and a foreign key share names
// within their table alone. CockroachDB keeps every name within its table. SQL
// Server, whose tables, views and routines share the names as well, states
// [descriptor.Comparison.SharedObjectNamespace] and answers false here.
func SharesKeyNames(described descriptor.Dialect, constraintType string) bool {
	if !described.Comparison.PrimaryKeyRenames || described.Comparison.SharedObjectNamespace.Constraints {
		return false
	}
	if described.CheckNames.Scope == descriptor.CheckNameScopeSchema {
		return true
	}
	kind := strings.ToUpper(strings.TrimSpace(constraintType))
	return described.Identifiers.IndexNamespace == string(identifier.IndexNamespaceSchema) && kind != "CHECK" && kind != "FOREIGN KEY"
}
