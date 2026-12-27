package deporder

import (
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// ColumnsForAdd orders additions after other added columns their generation
// or default expression reads, preserving the order of independent columns.
func ColumnsForAdd(columns []schemamodel.Field, dialect string, semantics identifier.Semantics) []schemamodel.Field {
	return columnsByDependency(columns, dialect, semantics, false)
}

// ColumnsForDrop drops the generated and defaulted columns ahead of the
// removed columns their expressions read.
func ColumnsForDrop(columns []schemamodel.Field, dialect string, semantics identifier.Semantics) []schemamodel.Field {
	return columnsByDependency(columns, dialect, semantics, true)
}

func columnsByDependency(columns []schemamodel.Field, dialect string, semantics identifier.Semantics, dropping bool) []schemamodel.Field {
	if len(columns) < 2 {
		return columns
	}
	names := make([]string, 0, len(columns))
	fields := make(map[string]schemamodel.Field, len(columns))
	for _, column := range columns {
		key := semantics.ColumnIdentityKey(column.Name)
		names = append(names, key)
		fields[key] = column
	}
	dependencies := make(map[string][]string)
	for _, key := range names {
		field := fields[key]
		for _, expression := range []string{field.GeneratedExpression, field.DefaultExpr} {
			masks := sqlMasksForDialect(expression, dialect)
			for _, span := range dottedNameSpans(expression, masks) {
				if strings.HasPrefix(strings.TrimSpace(expression[span.end:]), "(") {
					continue // a function name
				}
				name := span.name[len(span.name)-1]
				if !masks.quoteOpen[span.start] {
					name = semantics.UnquotedFold.Apply(name)
				}
				column := semantics.ColumnIdentityKey(name)
				if _, present := fields[column]; present && column != key {
					dependencies[key] = append(dependencies[key], column)
				}
			}
		}
	}
	if len(dependencies) == 0 {
		return columns
	}
	order := StableTopologicalSort(names, dependencies)
	if dropping {
		order = StableReverseDependencySort(names, dependencies)
	}
	result := make([]schemamodel.Field, 0, len(columns))
	for _, name := range order {
		result = append(result, fields[name])
	}
	return result
}
