package constraintscope

import "ptah.run/core/platform/identifier"

// ReferencesColumns reports whether a foreign key may depend on the key,
// regardless of column order. A file comparison has no catalog collation.
// Recreate the foreign key for a case-only difference there. Use the
// server's own comparison when it is available. The comparison and planner
// must agree or the plan can add the foreign key before dropping the old key.
func ReferencesColumns(key, reference []string, semantics identifier.Semantics) bool {
	if len(key) != len(reference) {
		return false
	}
	if semantics.ColumnNames == identifier.ComparisonCatalogUnknown {
		semantics.ColumnNames = identifier.ComparisonUnicodeInsensitive
	}
	counts := make(map[string]int, len(key))
	for _, column := range key {
		counts[semantics.ColumnIdentityKey(column)]++
	}
	for _, column := range reference {
		name := semantics.ColumnIdentityKey(column)
		if counts[name] == 0 {
			return false
		}
		counts[name]--
	}
	return true
}
