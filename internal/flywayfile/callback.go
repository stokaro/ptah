package flywayfile

import (
	"slices"
	"strings"
)

// migrateEvents are the events `flyway migrate` raises, as Flyway 13.15.0 names
// them. Validation and the first connection are part of that command.
var migrateEvents = []string{
	"beforeConnect", "afterConnect",
	"createSchema", "beforeCreateSchema",
	"beforeValidate", "afterValidate", "afterValidateError", "afterValidateOperationFinish",
	"beforeMigrate", "beforeEachMigrate", "beforeEachMigrateStatement", "beforeRepeatables",
	"afterEachMigrateStatement", "afterEachMigrateStatementError", "afterEachMigrate", "afterEachMigrateError",
	"afterVersioned", "afterMigrate", "afterMigrateApplied", "afterMigrateError", "afterMigrateOperationFinish",
}

// otherEvents are the events of the other Flyway commands.
var otherEvents = []string{
	"beforeBaseline", "afterBaseline", "afterBaselineError", "afterBaselineOperationFinish",
	"beforeClean", "afterClean", "afterCleanError", "afterCleanOperationFinish",
	"beforeInfo", "afterInfo", "afterInfoError", "afterInfoOperationFinish",
	"beforeRepair", "afterRepair", "afterRepairError", "afterRepairOperationFinish",
	"beforeUndo", "beforeEachUndo", "beforeEachUndoStatement",
	"afterEachUndoStatement", "afterEachUndoStatementError", "afterEachUndo", "afterEachUndoError",
	"afterUndo", "afterUndoError", "afterUndoOperationFinish",
	"afterReportGenerated",
}

// IsCallback reports whether base, a file name without its directory, names a SQL callback,
// such as beforeMigrate.sql or afterMigrate__refresh_views.sql. Flyway reads the
// extension in any case, and the event as it is spelled.
func IsCallback(base string) bool {
	return hasEvent(base, migrateEvents) || hasEvent(base, otherEvents)
}

// CallbackRunsOnMigrate reports whether base names a SQL callback that
// `flyway migrate` runs.
func CallbackRunsOnMigrate(base string) bool {
	return hasEvent(base, migrateEvents)
}

func hasEvent(base string, events []string) bool {
	const extension = ".sql"
	name := len(base) - len(extension)
	if name < 0 || !strings.EqualFold(base[name:], extension) {
		return false
	}
	event, _, _ := strings.Cut(base[:name], "__")
	return slices.Contains(events, event)
}
