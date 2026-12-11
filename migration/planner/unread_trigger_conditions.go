package planner

import (
	"fmt"
	"strconv"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
)

// refuseUnreadTriggerConditions refuses a diff that creates or replaces a
// trigger whose WHEN condition the read it came from could not report
// ([ptah.run/core/schemamodel.Trigger.WhenUnread]).
//
// The statement has to state a condition or none, and neither is known to be
// right: a trigger without WHEN fires on every row, and the condition the
// other side holds is not one the desired schema stated. A change of status
// alone is written as ALTER TRIGGER, which keeps the condition the server
// holds, so it is planned.
//
// It runs over every diff the planner is given, so a rollback is held to it
// too: its desired schema is the database before the change, and that is a
// read.
func refuseUnreadTriggerConditions(diff *difftypes.SchemaDiff) error {
	if diff == nil {
		return nil
	}
	for _, added := range diff.TriggersAdded {
		if added.Desired.WhenUnread {
			return unreadTriggerConditionError("create", added.TriggerName, added.TableName)
		}
	}
	for _, modified := range diff.TriggersModified {
		if modified.Desired.WhenUnread && !modified.StatusOnly() {
			return unreadTriggerConditionError("replace", modified.TriggerName, modified.TableName)
		}
	}
	return nil
}

// unreadTriggerConditionError says which trigger the plan cannot write, why,
// and what a run that can write it reads instead.
func unreadTriggerConditionError(verb, trigger, table string) error {
	return fmt.Errorf(
		"%w: cannot %s trigger %s on %s: the database read it comes from could not report its WHEN condition, "+
			"so the plan cannot tell whether the trigger fires on every row or on a condition; "+
			"read it from a server whose catalog reports trigger conditions (%s), or state it in a schema file",
		ptaherr.ErrInvalidSchemaDiff, verb, strconv.Quote(trigger), strconv.Quote(table), capability.CatalogTriggerDefinitions,
	)
}
