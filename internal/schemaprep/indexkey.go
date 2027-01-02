package schemaprep

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// IndexKey returns the parts a declared index is built from, in order: its
// structured parts, or each field as a column part when it declares none. A
// part keeps whether it names a column or holds an expression, which a target
// that quotes a column name and writes an expression as it is needs to know.
func IndexKey(index schemamodel.Index) []schemamodel.IndexPart {
	if len(index.Parts) > 0 {
		return index.Parts
	}
	parts := make([]schemamodel.IndexPart, len(index.Fields))
	for position, field := range index.Fields {
		parts[position] = schemamodel.IndexPart{Name: field}
	}
	return parts
}

// ReportedIndexKey returns the parts of an index a server reports, in order: its
// structured parts, or each column as a part of its own where the read reported
// columns alone. It is the counterpart of [IndexKey], so a comparison pairs the
// two keys position by position.
func ReportedIndexKey(index catalog.Index) []catalog.IndexPart {
	if len(index.Parts) > 0 {
		return index.Parts
	}
	parts := make([]catalog.IndexPart, len(index.Columns))
	for position, column := range index.Columns {
		parts[position] = catalog.IndexPart{Name: column}
	}
	return parts
}

// SameColumnNames compares two column lists in order, under the target's
// column-name comparison.
func SameColumnNames(semantics identifier.Semantics, left, right []string) bool {
	return slices.EqualFunc(left, right, func(a, b string) bool {
		return semantics.ColumnIdentityKey(a) == semantics.ColumnIdentityKey(b)
	})
}

// WithoutRepeats is values with the first of each, in order.
func WithoutRepeats(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

// IndexKeyParts returns the key parts a declared index is built from, in
// order: each part of [IndexKey] as its expression, or its column when it has
// none. The renderer's lowering and a planner that rebuilds the index both read
// the key through it, so the index a plan adds is the index the declaration
// renders.
func IndexKeyParts(index schemamodel.Index) []string {
	var parts []string
	for _, part := range IndexKey(index) {
		if part.Expr != "" {
			parts = append(parts, part.Expr)
			continue
		}
		parts = append(parts, part.Name)
	}
	return parts
}
