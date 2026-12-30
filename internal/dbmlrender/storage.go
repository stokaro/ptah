package dbmlrender

import (
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaexportloss"
	"ptah.run/internal/schemaprep"
)

// omittedStorage reports properties missing from the tables DBML writes. Use
// the renderer's selection and ownership rules so an excluded table adds no
// warning, even when another table has the same column or index name.
func (b *builder) omittedStorage() []string {
	counts := make(map[string]int)
	for _, table := range b.selected() {
		schemaexportloss.CountTableStorage(counts, table)
		fields := b.fieldsOf(table)
		collated := b.collatedColumns(fields)
		for _, constraint := range b.constraintsOf(table, constraintUnique) {
			if hasCollation(constraint.Columns, collated) {
				counts[uniqueCollationLoss]++
			}
		}
		for _, field := range fields {
			b.countColumnLosses(counts, field)
		}
		for _, index := range b.indexes[table.QualifiedName()] {
			schemaexportloss.CountIndexStorage(counts, index)
			_, losses, _ := indexColumns(index, collated)
			for _, loss := range losses {
				counts[loss]++
			}
		}
	}
	return schemaexportloss.Descriptions(counts)
}

func (b *builder) countColumnLosses(counts map[string]int, field schemamodel.Field) {
	schemaexportloss.CountColumnIdentity(counts, field)
	if field.Collate != "" {
		counts["column collations"]++
		if field.Unique {
			counts[uniqueCollationLoss]++
		}
	}
	if field.GeneratedExpression != "" || field.GeneratedKind != "" {
		counts["generated column expressions and kinds"]++
	}
	if field.DefaultExpr != "" && !expressible(field.DefaultExpr) {
		counts["expression defaults DBML cannot quote"]++
	}
	if b.losesOwnType(field) {
		counts["the engine's own types under a portable name"]++
	}
}

// losesOwnType reports whether field has a type of the target's own under a
// name DBML reads as a portable one, such as ClickHouse's JSON, which comes
// back as a String. A type with arguments keeps its meaning, since no portable
// type of that name takes any.
func (b *builder) losesOwnType(field schemamodel.Field) bool {
	return field.TypeIsDeclaredText && !strings.Contains(field.Type, "(") && schemaprep.NamesOwnType(b.opts.Target, field.Type)
}
