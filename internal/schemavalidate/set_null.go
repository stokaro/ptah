package schemavalidate

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// SetNullWarnings identifies actions the target accepts but cannot carry
// out while a required child row still refers to its parent.
func SetNullWarnings(db *schemamodel.Database, dialect string) []string {
	target, _ := platform.Lookup(dialect)
	if db == nil || !target.Comparison.ForeignKeyChecksSetNullAtWrite {
		return nil
	}
	var warnings []string
	fields := schemaprep.FieldsByStruct(schemaprep.FieldsWithEmbeddedMaterializations(db))
	constraints := schemaprep.ConstraintsByTable(db.Constraints)
	for _, table := range db.Tables {
		columns := make(map[string]bool)
		check := func(name, onDelete, onUpdate string, facets schemaext.Facets) {
			if columns[name] && (strings.EqualFold(onUpdate, "SET NULL") || strings.EqualFold(onDelete, "SET NULL") && setsColumn(facets, name)) {
				warnings = append(warnings, fmt.Sprintf("warning: %s: foreign key on %q.%q uses SET NULL on a NOT NULL column. The action fails when a referencing row exists.", dialect, table.QualifiedName(), name))
			}
		}
		for _, field := range fields[table.StructName] {
			columns[field.Name] = !field.Nullable
			if field.Foreign != "" {
				check(field.Name, field.OnDelete, field.OnUpdate, schemaext.Facets{})
			}
		}
		for _, key := range constraints(table) {
			if !schemaprep.IsForeignKeyConstraint(key) {
				continue
			}
			for _, column := range key.Columns {
				check(column, key.OnDelete, key.OnUpdate, key.Facets)
			}
		}
	}
	return warnings
}

func setsColumn(facets schemaext.Facets, name string) bool {
	values, err := facets.Values()
	if err != nil {
		return false
	}
	for _, value := range values {
		if selection, ok := value.(interface{ SetsOnDelete(string) bool }); ok {
			return selection.SetsOnDelete(name)
		}
	}
	return true
}
