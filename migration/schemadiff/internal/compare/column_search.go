package compare

import (
	"ptah.run/core/difftypes"
)

// SearchColumnByName returns a copy of the first diff whose ColumnName is
// columnName, compared byte for byte, or nil when diffs holds none.
func SearchColumnByName(diffs []difftypes.ColumnDiff, columnName string) *difftypes.ColumnDiff {
	for _, diff := range diffs {
		if diff.ColumnName == columnName {
			return &diff
		}
	}
	return nil
}
