package compare

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/sqlmode"
)

// sqlModeChange compares the sql_mode a declaration states for a routine or
// a trigger with the one the server holds, and describes the change where
// they run a body differently ([sqlmode.Same]). A declaration that states
// none, and a server that keeps none with the object, compare equal: the
// declaration then leaves the mode to the session that creates the object.
func sqlModeChange(declared, held *string) (string, bool) {
	if declared == nil || held == nil || sqlmode.Same(*declared, *held) {
		return "", false
	}
	return fmt.Sprintf("%s -> %s", describeSQLMode(*held), describeSQLMode(*declared)), true
}

// describeSQLMode spells a mode for a change message, with a word for the
// mode that names no mode.
func describeSQLMode(mode string) string {
	if held := sqlmode.Held(mode); held != "" {
		return held
	}
	return "(none)"
}

// keptSQLMode is the sql_mode a routine or a trigger created again for a
// change is created under: the declared one, or the one the server holds
// where the declaration states none. A declaration that states no mode
// leaves the held one alone, so the comparison ignores it, and the object
// created again for another change keeps it; created under the session's
// mode instead, it would run its body by other rules.
func keptSQLMode(declared, held *string) *string {
	if declared != nil || held == nil {
		return declared
	}
	return new(*held)
}

// withHeldRoutineState is the routine a change renders: the declaration as
// written, with what the server holds where the declaration states nothing.
// The sql_mode is [keptSQLMode]'s. A declaration that states no data access
// leaves the server's, as the comparison does, so a routine of the same
// kind and volatility created again for another change keeps a held CONTAINS
// SQL or MODIFIES SQL DATA rather than the access its volatility implies,
// where the target accepts it ([mysqlroutine.WrittenDataAccess]). Another
// volatility or kind changes the cells the data access can take, so the
// routine then takes the one its volatility implies.
func withHeldRoutineState(declared schemamodel.Function, held catalog.Function) schemamodel.Function {
	declared.SQLMode = keptSQLMode(declared.SQLMode, held.SQLMode)
	if strings.TrimSpace(declared.DataAccess) == "" &&
		strings.EqualFold(strings.TrimSpace(declared.Volatility), strings.TrimSpace(held.Volatility)) &&
		strings.EqualFold(strings.TrimSpace(declared.Kind), strings.TrimSpace(held.Kind)) {
		declared.DataAccess = mysqlroutine.KeptDataAccess(declared.Volatility, held.DataAccess)
	}
	return declared
}
