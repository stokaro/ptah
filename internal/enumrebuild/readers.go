package enumrebuild

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/deporder"
	"ptah.run/internal/tableref"
)

// Target is the server a rebuild runs on.
type Target struct {
	Semantics    identifier.Semantics
	Capabilities capability.Capabilities
}

// ComparesColumn reports whether index has one of columns in an expression key
// or in its predicate. The text of such an index compares the column with a
// value of the old type, so the index has to leave before the conversion. One
// that has the column as a plain key follows the type of the column.
func ComparesColumn(index catalog.Index, columns []string) bool {
	return ReadsColumn(index.Condition, columns) ||
		slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool { return ReadsColumn(part.Expr, columns) })
}

// ReadsColumn reports whether expression reads one of columns.
func ReadsColumn(expression string, columns []string) bool {
	return expression != "" && slices.ContainsFunc(columns, func(column string) bool { return deporder.ReferencesIdentifier(expression, column) })
}

// converted are the columns of conversion diff leaves in the table.
func converted(diff *difftypes.SchemaDiff, conversion difftypes.TableDiff, semantics identifier.Semantics) []string {
	table := semantics.QualifiedTableIdentityKey(conversion.TableName)
	if slices.ContainsFunc(diff.TablesRemoved.Names(), func(name string) bool { return semantics.QualifiedTableIdentityKey(name) == table }) {
		return nil
	}
	var removed []string
	for _, tableDiff := range diff.TablesModified {
		if semantics.QualifiedTableIdentityKey(tableDiff.TableName) == table {
			removed = append(removed, tableDiff.ColumnsRemoved.Names()...)
		}
	}
	var columns []string
	for _, column := range conversion.ColumnsModified {
		if !slices.ContainsFunc(removed, func(name string) bool {
			return semantics.ColumnIdentityKey(name) == semantics.ColumnIdentityKey(column.ColumnName)
		}) {
			columns = append(columns, column.ColumnName)
		}
	}
	return columns
}

// heldKeys names the primary key and the indexes that hold a converted column
// on a server that converts no such column. An index that compares the column
// leaves before the conversion and stops nothing.
func heldKeys(conversion difftypes.TableDiff, columns []string, target Target) []string {
	holds := func(names []string) bool {
		return slices.ContainsFunc(names, func(name string) bool {
			return slices.ContainsFunc(columns, func(column string) bool {
				return target.Semantics.ColumnIdentityKey(column) == target.Semantics.ColumnIdentityKey(name)
			})
		})
	}
	var blockers []string
	for _, index := range conversion.Current.Indexes {
		switch {
		case !holds(index.Columns) && !holds(index.IncludeColumns):
		case index.IsPrimary:
			if !target.Capabilities.Has(capability.KeyColumnConversion) {
				blockers = append(blockers, "the primary key of table "+conversion.TableName)
			}
		case !target.Capabilities.Has(capability.IndexedColumnConversion) && !ComparesColumn(index, columns):
			blockers = append(blockers, fmt.Sprintf("index %s of table %s", tableref.Canonical("", index.Name), conversion.TableName))
		}
	}
	return blockers
}
