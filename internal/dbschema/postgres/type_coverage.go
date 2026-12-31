package postgres

import (
	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// recordTypeCoverage records what the read knows of the type owner's models.
// It enrolls domains and composite types as described: a common not-described
// record of either kind, which the read writes when it cannot reach them,
// narrows that claim before the owner compares. Range types take ranges, and
// composites names the composite types the read found and does not describe.
func recordTypeCoverage(database *catalog.Database, ranges schemaext.Knowledge, composites ...schemaext.SubjectCoverage) error {
	for _, kind := range pgtype.Kinds() {
		knowledge := schemaext.Knowledge{State: schemaext.Complete}
		var limits []schemaext.SubjectCoverage
		switch kind {
		case pgtype.RangeKind:
			knowledge = ranges
		case pgtype.CompositeKind:
			limits = composites
		}
		known, err := pgtype.Coverage(kind, schemaext.Observed, knowledge, limits)
		if err != nil {
			return err
		}
		if database.FeatureCoverage, err = database.FeatureCoverage.Combine(known); err != nil {
			return err
		}
	}
	return nil
}
