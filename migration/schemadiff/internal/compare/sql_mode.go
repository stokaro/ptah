package compare

import (
	"fmt"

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
