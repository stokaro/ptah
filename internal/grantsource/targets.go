// Package grantsource checks the targets written by schema source formats.
package grantsource

import "ptah.run/core/schemamodel"

// ConflictingTargets returns the first two target attributes for which present
// reports true. Both names are empty when at most one target is written.
func ConflictingTargets(present func(string) bool) (first, second string) {
	attributes := []string{"on_table", "on_schema", "on_sequence", "on_database", "on_function", "on_procedure"}
	for _, kind := range schemamodel.GrantObjectKinds() {
		attributes = append(attributes, kind.Attribute)
	}
	for _, attribute := range attributes {
		if !present(attribute) {
			continue
		}
		if first != "" {
			return first, attribute
		}
		first = attribute
	}
	return "", ""
}
