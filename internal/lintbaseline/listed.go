package lintbaseline

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/lintext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// ListedObjects are the kinds of object a read of schema on a server of
// dialect lists in full: those the dialect names in
// [ptah.run/core/platform/descriptor.Lint.ListedObjects], less the types where
// the read did not describe every domain, composite type and range type. A
// kind the dialect names that the linter does not know is left out, which
// keeps every drop of it judged as a drop of something there. An unknown
// dialect lists nothing.
func ListedObjects(schema *catalog.Database, dialect string) []lintext.BaselineObjectKind {
	described, _ := platform.Lookup(dialect)
	var listed []lintext.BaselineObjectKind
	for _, kind := range lintext.BaselineObjectKinds() {
		if !slices.Contains(described.Lint.ListedObjects, string(kind)) {
			continue
		}
		if kind == lintext.BaselineType && !typesDescribed(schema) {
			continue
		}
		listed = append(listed, kind)
	}
	return listed
}

// typesDescribed reports a read that described every user-defined type a DROP
// TYPE can name. The enums come from the core catalog, which every read
// describes. The type owner's models are read where a read that cannot reach
// them records it. The PostgreSQL reader does so on a server without
// pg_depend, which the user-type read joins. A domain or a composite type the
// read misses is a common not-described record, since Oracle's types read the
// same records. A range type it misses is on the owner's own coverage, since
// range is no common kind.
func typesDescribed(schema *catalog.Database) bool {
	for _, kind := range []coverage.Kind{coverage.Domain, coverage.Composite} {
		if !schema.NotDescribed.Describes(kind) {
			return false
		}
	}
	for _, kind := range pgtype.Kinds() {
		if schema.FeatureCoverage.Lookup(kind, objectidentity.ID{Kind: objectidentity.Kind(kind)}).State != schemaext.Complete {
			return false
		}
	}
	return true
}
