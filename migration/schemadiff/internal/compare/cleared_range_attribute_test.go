package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// clearedRangeSchemas builds one declared range and one catalog range for a
// comparison.
func clearedRangeSchemas(declared pgtype.DesiredRange, current pgtype.ObservedRange) (*schemamodel.Database, *catalog.Database) {
	current.Subtype = "int8"
	declared.Subtype = "int8"
	return &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "", "measurement"), Value: &declared})), FeatureCoverage: must.Must(pgtype.CompleteCoverage(schemaext.Desired))},
		&catalog.Database{FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "public", "measurement"), Value: &current})), FeatureCoverage: must.Must(pgtype.CompleteCoverage(schemaext.Observed))}
}

// rangeIsModified reports whether the comparison plans to change the range.
func rangeIsModified(c *qt.C, declared pgtype.DesiredRange, current pgtype.ObservedRange) bool {
	c.Helper()

	target, currentSchema := clearedRangeSchemas(declared, current)
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), target, currentSchema, "postgres", builtintest.Runtime()))
	return len(diff.FeatureChanges) > 0
}

// TestCompare_AnOmittedRangeAttributeIsNotARemoval is the adoption rule, and it
// is the reason the attribute cannot simply be compared.
//
// Somebody pointing Ptah at an existing database writes the range they know
// about. The catalog's SUBTYPE_DIFF is not theirs to lose, and for a range the
// plan is DROP TYPE plus CREATE TYPE: an error while the type is in use, and a
// silent rebuild without the function when it is not (stokaro/ptah#2223).
func TestCompare_AnOmittedRangeAttributeIsNotARemoval(t *testing.T) {
	c := qt.New(t)

	modified := rangeIsModified(c,
		pgtype.DesiredRange{},
		pgtype.ObservedRange{SubtypeDiff: "int8_subdiff", Canonical: "int8_canonical"})

	c.Assert(modified, qt.IsFalse)
}

// TestCompare_AClearedRangeAttributeIsARemoval distinguishes explicit clearing
// from an omitted attribute. Other catalog attributes remain unmanaged.
func TestCompare_AClearedRangeAttributeIsARemoval(t *testing.T) {
	tests := []struct {
		name      string
		cleared   []string
		current   pgtype.ObservedRange
		wantPlan  bool
		wantEntry string
	}{
		{
			name:      "a cleared subtype_diff removes the one the catalog holds",
			cleared:   []string{"subtype_diff"},
			current:   pgtype.ObservedRange{SubtypeDiff: "int8_subdiff"},
			wantPlan:  true,
			wantEntry: "subtype_diff",
		},
		{
			name:     "a cleared canonical removes the one the catalog holds",
			cleared:  []string{"canonical"},
			current:  pgtype.ObservedRange{Canonical: "int8_canonical"},
			wantPlan: true,
		},
		{
			// The control that keeps this from planning on every run: a cleared
			// attribute the catalog also has none of is agreement, not a change.
			name:     "a cleared attribute the catalog does not hold is no change",
			cleared:  []string{"subtype_diff"},
			current:  pgtype.ObservedRange{},
			wantPlan: false,
		},
		{
			// The other control: clearing one attribute says nothing about the
			// others, so a catalog value beside it is still not planned away.
			name:     "clearing one attribute leaves its neighbor alone",
			cleared:  []string{"canonical"},
			current:  pgtype.ObservedRange{SubtypeDiff: "int8_subdiff"},
			wantPlan: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			modified := rangeIsModified(c,
				pgtype.DesiredRange{Cleared: test.cleared},
				test.current)

			c.Assert(modified, qt.Equals, test.wantPlan)
		})
	}
}
