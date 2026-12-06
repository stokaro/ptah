package atlasfilter

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/triggerorder"
)

// keepDatabaseTriggers is [keep] for database triggers. A kept trigger that
// follows one the selection leaves out follows the nearest kept trigger before
// it instead, or none, so a plan never writes FOLLOWS with a trigger outside
// the compared scope; see [triggerorder.Scoped].
func keepDatabaseTriggers(triggers []catalog.Trigger, keepTrigger func(catalog.Trigger) bool) []catalog.Trigger {
	return triggerorder.Scoped(triggers, keep(triggers, keepTrigger), strings.ToLower,
		func(trigger catalog.Trigger) triggerorder.Link {
			return triggerorder.Link{
				Table: trigger.QualifiedTable(), Timing: trigger.Timing, Event: trigger.Event,
				Name: trigger.Name, Follows: trigger.Follows,
			}
		},
		func(trigger catalog.Trigger, follows string) catalog.Trigger {
			trigger.Follows = follows
			return trigger
		},
	)
}

// keepGeneratedTriggers is [keepDatabaseTriggers] for declared triggers.
func keepGeneratedTriggers(triggers []schemamodel.Trigger, keepTrigger func(schemamodel.Trigger) bool) []schemamodel.Trigger {
	return triggerorder.Scoped(triggers, keep(triggers, keepTrigger), strings.ToLower,
		func(trigger schemamodel.Trigger) triggerorder.Link {
			return triggerorder.Link{
				Table: trigger.Table, Timing: trigger.Timing, Event: trigger.Event,
				Name: trigger.Name, Follows: trigger.Follows,
			}
		},
		func(trigger schemamodel.Trigger, follows string) schemamodel.Trigger {
			trigger.Follows = follows
			return trigger
		},
	)
}
