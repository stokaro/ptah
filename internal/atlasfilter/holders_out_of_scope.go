package atlasfilter

import (
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
)

// keepHoldersInContext moves each feature object of read that holds its name
// in the object namespace of its schema ([schemaext.SchemaNameHolder]), and
// that filtered leaves out, into the planning context of filtered, on a
// dialect that keeps the constraints of a schema in that namespace. The plan
// changes nothing a selection hides, so such an object stays beside the
// constraints the plan names, and a constraint name Ptah derives has to pass
// over its name: measured on SQL Server 2025, ADD CONSTRAINT t_n_check fails
// with error 2714 beside a synonym t_n_check that --exclude t_n_check hides.
// The comparison never reads the planning context, so the object neither
// appears nor disappears in the diff. A filter that kept every holder, and a
// filtered state that is read itself, are left as they are.
func keepHoldersInContext(read, filtered *catalog.Database, dialect string) error {
	if read == nil || filtered == nil || read == filtered || !sharesConstraintNamespace(dialect) {
		return nil
	}
	kept := make(map[objectidentity.Key]bool)
	for _, ref := range filtered.FeatureObjects.Refs() {
		kept[ref.Key()] = true
	}
	for _, ref := range filtered.PlanningContextObjects.Refs() {
		kept[ref.Key()] = true
	}
	hidden := make(map[objectidentity.Key]bool)
	for _, ref := range schemaext.SchemaNames(read.FeatureObjects) {
		if !kept[ref.Key()] {
			hidden[ref.Key()] = true
		}
	}
	if len(hidden) == 0 {
		return nil
	}
	context, err := filtered.PlanningContextObjects.Merge(read.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return hidden[ref.Key()]
	}))
	if err != nil {
		return fmt.Errorf("keep the objects the selection hides beside the plan: %w", err)
	}
	filtered.PlanningContextObjects = context
	return nil
}

// sharesConstraintNamespace reports whether dialect keeps the constraints of
// a schema in the object namespace its tables and synonyms share; see
// [ptah.run/core/platform/descriptor.Comparison.SharedObjectNamespace].
func sharesConstraintNamespace(dialect string) bool {
	target, found := platform.Lookup(dialect)
	return found && target.Comparison.SharedObjectNamespace.Constraints
}
