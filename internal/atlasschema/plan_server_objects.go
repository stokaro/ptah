package atlasschema

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// withoutUnplannedServerObjects returns database without the objects of the whole
// server whose kind no statement of a plan writes, and without what the read
// knows of those kinds: its coverage and its not-described records. The caller's
// database is not changed.
//
// Such an object is shared with every other database of the server, and the
// accounts that save and apply a plan may not both be allowed to list the kind.
// Counted in the fingerprint of a plan that adds a table, a ClickHouse named
// collection would refuse the plan as stale when somebody else creates one, and
// when an administrator applies what an account without SHOW NAMED COLLECTIONS
// saved.
//
// The plan depends on a kind it writes, whole: on what each object of it holds
// and on whether the read could list them.
func withoutUnplannedServerObjects(database *catalog.Database, statements []string, kinds []schemaext.ServerObjectKind) *catalog.Database {
	unplanned := make(map[schemaext.Kind]bool)
	notDescribed := make(map[coverage.Kind]bool)
	for _, kind := range kinds {
		if !namesStatement(statements, kind.Statements) {
			unplanned[kind.Model], notDescribed[kind.NotDescribed] = true, true
		}
	}
	if len(unplanned) == 0 {
		return database
	}
	result := *database
	result.NotDescribed.Objects = slices.DeleteFunc(slices.Clone(database.NotDescribed.Objects), func(record coverage.Object) bool { return notDescribed[record.Kind] })
	keep := func(ref objectidentity.ID) bool { return !unplanned[schemaext.Kind(ref.Kind)] }
	result.FeatureObjects, result.PlanningContextObjects = database.FeatureObjects.Select(keep), database.PlanningContextObjects.Select(keep)
	result.FeatureCoverage = withoutKinds(database.FeatureCoverage, unplanned)
	result.PlanningContextCoverage = withoutKinds(database.PlanningContextCoverage, unplanned)
	return &result
}

// withoutKinds is known without its records of kinds.
func withoutKinds(known schemaext.Coverage, kinds map[schemaext.Kind]bool) schemaext.Coverage {
	var kept []schemaext.Kind
	for _, record := range known.KindRecords() {
		if !kinds[record.Model.Kind] {
			kept = append(kept, record.Model.Kind)
		}
	}
	return known.SelectKinds(kept)
}

// namesStatement reports whether a statement holds one of words, in any case and
// with any space between them. A statement that holds them for another reason
// counts as well, and the plan then depends on more than it needs.
func namesStatement(statements, words []string) bool {
	return slices.ContainsFunc(statements, func(statement string) bool {
		written := " " + strings.Join(strings.Fields(strings.ToUpper(statement)), " ") + " "
		return slices.ContainsFunc(words, func(words string) bool { return strings.Contains(written, " "+words+" ") })
	})
}
