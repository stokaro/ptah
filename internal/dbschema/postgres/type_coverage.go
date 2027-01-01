package postgres

import (
	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// recordTypeCoverage records what the read knows of the type owner's models.
// It enrolls domains, composite types and range types as described, since the
// read looks at every one: a common not-described
// record of either kind narrows that claim before the owner compares.
// composites names the composite types the read found and does not describe.
func recordTypeCoverage(database *catalog.Database, composites ...schemaext.SubjectCoverage) error {
	for _, kind := range pgtype.Kinds() {
		var limits []schemaext.SubjectCoverage
		if kind == pgtype.CompositeKind {
			limits = composites
		}
		known, err := pgtype.Coverage(kind, schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, limits)
		if err != nil {
			return err
		}
		if database.FeatureCoverage, err = database.FeatureCoverage.Combine(known); err != nil {
			return err
		}
	}
	return nil
}
