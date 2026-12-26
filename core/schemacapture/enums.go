package schemacapture

import (
	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
)

// EnumsFor returns independent enum declarations in first-reference order.
// Each enum occurs at most once. A field names an enum or an array of one, in
// any spelling of its name, quoted or qualified by its schema. Unmatched field
// types contribute nothing; no matched enum returns nil. The inputs remain
// unchanged.
func EnumsFor(fields []schemamodel.Field, enums []schemamodel.Enum) []schemamodel.Enum {
	var needed []schemamodel.Enum
	declared := declaredenum.Of(enums)
	seen := make(map[*schemamodel.Enum]bool, len(fields))
	for _, field := range fields {
		enum := declared.Named(field)
		if enum == nil || seen[enum] {
			continue
		}
		seen[enum] = true
		needed = append(needed, enum.Clone())
	}
	return needed
}
