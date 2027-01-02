package mysql

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/internal/autoincrement"
)

// changeIdentityOptions makes modify change the options of an identity column
// that stays one, where colDiff changes them. Oracle's MODIFY keeps each option
// it does not name, measured on Oracle Free 23.26, so the statement names the
// ones that change, which is what the comparison records, and not the list the
// column declares: that list leaves out an option going back to its default.
func changeIdentityOptions(modify *ast.ModifyColumnOperation, colDiff difftypes.ColumnDiff) {
	_, options, changed := difftypes.CutChange(colDiff.Changes["identity_options"])
	if !changed {
		return
	}
	column := *modify.Column
	column.IdentityStart, column.IdentityIncrement, column.IdentityOptions = "", "", options
	modify.Column = &column
	modify.Changed.Identity = true
	if modify.PreviousIdentity == "" {
		modify.PreviousIdentity = autoincrement.Generation(colDiff.Desired)
	}
}
