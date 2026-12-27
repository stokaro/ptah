package clickhouse

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/internal/chindexkey"
	"ptah.run/internal/chkey"
)

// dropsAheadOfColumns orders the drop of a skipping index ahead of each column
// step that drops a column the index reads or changes its type. It returns
// those dependencies and the drops they move.
//
// The server checks every skipping index against the new column list and drops
// none with its column. Measured on 24.10 and 26.12, `DROP COLUMN x` on a table
// with an index over x answers code 47, "it breaks skip index", and 24.10
// refuses a type change of such a column with code 524.
//
// indexes are the steps of nodes, the common index operations, and columns the
// steps of the columns phase. An index the captured table does not hold is
// taken to read every column.
func dropsAheadOfColumns(
	builder objectidentity.Builder, tables []featureplan.Table, nodes []ast.Node, indexes, columns []featureplan.CommonStep,
) (dependencies []plangraph.Dependency, moved []plangraph.StepID) {
	for i, node := range nodes {
		drop, ok := node.(*ast.DropIndexNode)
		if !ok {
			continue
		}
		parent := tableID(builder, drop.Table)
		at := slices.IndexFunc(tables, func(table featureplan.Table) bool { return table.Subject.Key() == parent.Key() })
		if at < 0 {
			continue
		}
		reads := indexReads(builder, tables[at], drop)
		var following []plangraph.Dependency
		for _, column := range columns {
			if column.Parent.Key() != parent.Key() || column.ColumnMetadataOnly {
				continue
			}
			if slices.ContainsFunc(column.Effects, func(effect plangraph.Effect) bool {
				return (effect.Action == plangraph.Drop || effect.Action == plangraph.Alter) && effect.Subject.Kind == objectidentity.KindColumn && reads(effect.Subject)
			}) {
				following = append(following, plangraph.Dependency{Before: indexes[i].ID, After: column.ID})
			}
		}
		if len(following) > 0 {
			dependencies = append(dependencies, following...)
			moved = append(moved, indexes[i].ID)
		}
	}
	return dependencies, moved
}

// indexReads reports, for a column of table, whether the index drop removes
// reads it.
func indexReads(builder objectidentity.Builder, table featureplan.Table, drop *ast.DropIndexNode) func(objectidentity.ID) bool {
	at := slices.IndexFunc(table.Current.Indexes, func(index catalog.Index) bool {
		return builder.IndexParts(table.Subject.Schema.Source, table.Subject.Name.Source, index.Name).Key() ==
			builder.IndexParts(table.Subject.Schema.Source, table.Subject.Name.Source, drop.Name).Key()
	})
	if at < 0 {
		return func(objectidentity.ID) bool { return true }
	}
	names := make([]string, len(table.Current.Table.Columns))
	for i, column := range table.Current.Table.Columns {
		names[i] = column.Name
	}
	read := make(map[objectidentity.Key]bool)
	for name := range chkey.ReferencedColumns(chindexkey.Expression(chindexkey.Reported(table.Current.Indexes[at])), names) {
		read[builder.ColumnParts(table.Subject.Schema.Source, table.Subject.Name.Source, name).Key()] = true
	}
	return func(column objectidentity.ID) bool { return read[column.Key()] }
}
