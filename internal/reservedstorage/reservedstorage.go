// Package reservedstorage takes out of a catalog read what it says of the
// names a provider reserved for its own operational storage: its revision
// table, its log, its tag and seed ledgers, and the object its lock holds.
//
// A provider declares each such name in [catalog.Database.ReservedNames], and
// records at it, in the read's feature coverage, that no object of its kinds
// can be there. Both are facts about that storage. No declaration manages it,
// and the comparison refuses a declaration that takes one of the names, so
// what the reservation says is not part of the schema a source describes or a
// plan changes. The built-in readers leave their own bookkeeping tables and
// the Oracle lock table out of the read altogether; this is the same rule for
// storage a provider owns, which the read has to carry so the comparison can
// refuse the names.
package reservedstorage

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// WithoutSubjects returns coverage without the subject records at a reserved
// name. Kind-wide records stay, as do subjects at any other name. Coverage is
// returned as it is when nothing is reserved or nothing is removed.
func WithoutSubjects(coverage schemaext.Coverage, reserved []catalog.ReservedName) (schemaext.Coverage, error) {
	if len(reserved) == 0 || coverage.IsZero() {
		return coverage, nil
	}
	names := make(map[objectidentity.Key]bool, len(reserved))
	for _, name := range reserved {
		names[name.Identity.Key()] = true
	}
	subjects := coverage.SubjectRecords()
	kept := slices.DeleteFunc(slices.Clone(subjects), func(subject schemaext.SubjectCoverage) bool { return names[subject.Subject.Key()] })
	if len(kept) == len(subjects) {
		return coverage, nil
	}
	return schemaext.NewCoverage(coverage.Representation(), coverage.KindRecords(), kept)
}

// Without returns a shallow copy of database with no reserved names and with
// its feature coverage taken through [WithoutSubjects]. The caller's database
// is not changed. A nil database returns nil.
//
// What it returns describes only what a source can declare and a plan can
// change. A saved plan's fingerprint is computed over it, because the apply
// that verifies the fingerprint creates the provider's lock object first:
// counted, the reservation that object adds makes the first apply on a
// database that never held the lock refuse its own plan as stale.
func Without(database *catalog.Database) (*catalog.Database, error) {
	if database == nil {
		return nil, nil
	}
	coverage, err := WithoutSubjects(database.FeatureCoverage, database.ReservedNames)
	if err != nil {
		return nil, err
	}
	result := *database
	result.ReservedNames = nil
	result.FeatureCoverage = coverage
	return &result, nil
}
