package columnchange

import (
	"fmt"

	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
)

// RefuseCounterOutside refuses a change of an identity column whose new bounds
// leave out every value its counter can stand at, such as a counter that turns from
// counting up to counting down. A server keeps the counter at such a change, and
// either refuses it or goes on outside the bounds, with values the rows hold.
// outside says whether the two sides of one column's change are apart.
func RefuseCounterOutside(dialect string, diff *difftypes.SchemaDiff, outside func(difftypes.ColumnDiff) bool) error {
	if diff == nil {
		return nil
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if _, changed := column.Changes["identity_options"]; !changed || !outside(column) {
				continue
			}
			return &ptaherr.CapabilityError{
				Dialect: dialect,
				Feature: "column modification",
				Err:     ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf(
					"the identity of %s.%s changes %s, and no value the counter of the column can stand at is within the new bounds: "+
						"a change of the options keeps the counter where it is; declare the direction and the bounds the column holds, "+
						"declare bounds that hold both the old and the new values, or restart the counter in a migration of its own",
					table.TableName, column.ColumnName, column.Changes["identity_options"],
				),
			}
		}
	}
	return nil
}
