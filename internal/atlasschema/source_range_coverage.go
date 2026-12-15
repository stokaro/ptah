package atlasschema

import (
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// withSourceRangeLimits is read, a dev read of a materialized source, with
// the range types the source does not describe left undescribed, so a
// document made from the read keeps the source's account of them. The type
// owner reads no YAML and no DBML, so a document in either enrolls no range
// coverage and makes no claim about the range types a server holds. The dev
// read describes every range type the dev database holds, which is none the
// source made, and a document written from it as complete has its read-back
// drop every range type of the target. A source that limits some range types
// by name keeps those limits. A read that does not describe range types
// itself, such as a read of a target without them, is returned as it is.
func withSourceRangeLimits(read, source schemaext.Coverage) (schemaext.Coverage, error) {
	whole := objectidentity.ID{Kind: objectidentity.Kind(pgtype.RangeKind)}
	declared := source.SelectKinds([]schemaext.Kind{pgtype.RangeKind})
	knowledge := source.Lookup(pgtype.RangeKind, whole)
	if read.Lookup(pgtype.RangeKind, whole).State != schemaext.Complete ||
		(knowledge.State == schemaext.Complete && len(declared.SubjectRecords()) == 0) {
		return read, nil
	}
	if knowledge.State == schemaext.Uninspected && knowledge.Reason == "" {
		knowledge.Reason = "the source has no range type syntax"
	}
	limited, err := pgtype.Coverage(pgtype.RangeKind, schemaext.Observed, knowledge, declared.SubjectRecords())
	if err != nil {
		return schemaext.Coverage{}, err
	}
	var others []schemaext.Kind
	for _, record := range read.KindRecords() {
		others = append(others, record.Model.Kind)
	}
	others = slices.DeleteFunc(others, func(kind schemaext.Kind) bool { return kind == pgtype.RangeKind })
	return read.SelectKinds(others).Combine(limited)
}
