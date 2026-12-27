package renameprojection

import (
	"fmt"
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
)

// RefuseRoundedValues rejects a rename combined with a type conversion on
// the renamed object that needs a value check. Those checks target the name
// of the conversion but run before the file's first statement, when the
// forward destination does not exist. In a rollback, the conversions and
// their checks use the names already held before the inverse renames run.
func RefuseRoundedValues(diff *difftypes.SchemaDiff, names identifier.Semantics) error {
	if diff == nil || len(diff.Renames) == 0 || diff.RenamesAfterChanges {
		return nil
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if column.Rounding != nil && renameTouchesColumn(diff, names, table.TableName, column.ColumnName) {
				return fmt.Errorf("%w: renamed_from cannot be combined with a conversion that can change stored values in column %q of table %q; apply the rename and conversion in separate changes",
					ptaherr.ErrUnsupportedFeature, column.ColumnName, table.TableName)
			}
		}
	}
	return nil
}

func renameTouchesColumn(diff *difftypes.SchemaDiff, names identifier.Semantics, table, column string) bool {
	tableKey := names.QualifiedTableIdentityKey(table)
	columnKey := names.ColumnIdentityKey(column)
	return slices.ContainsFunc(diff.Renames, func(rename difftypes.DeclaredRename) bool {
		if rename.Table != "" {
			return names.QualifiedTableIdentityKey(rename.Table) == tableKey &&
				names.ColumnIdentityKey(rename.To) == columnKey
		}
		return names.QualifiedTableIdentityKey(rename.To) == tableKey
	})
}
