package mysql

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/oracleidentity"
	"ptah.run/internal/planner/columnchange"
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

// refuseIdentityCounterOutside refuses new bounds of an Oracle identity column
// that its counter is surely outside of; see
// [oracleidentity.Options.HoldsCounterOf].
func (p *Planner) refuseIdentityCounterOutside(diff *difftypes.SchemaDiff) error {
	if p.targetDialect() != platform.Oracle {
		return nil
	}
	return columnchange.RefuseCounterOutside(p.targetDialect(), diff, func(column difftypes.ColumnDiff) bool {
		held, _, _ := difftypes.CutChange(column.Changes["identity_options"])
		declared, err := oracleidentity.Parse(column.Desired.IdentityOptions, column.Desired.IdentityStart, column.Desired.IdentityIncrement)
		if err != nil {
			return false
		}
		holds, err := declared.HoldsCounterOf(held)
		return err == nil && !holds
	})
}
