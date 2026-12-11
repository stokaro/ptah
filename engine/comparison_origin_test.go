package engine_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
)

// TestFeatureComparison_GivesEachObjectComparisonTheOrigins pins that the
// origins of both sides reach an object comparison unchanged, so an owner can
// tell a value a document leaves to the server from one a read reports.
func TestFeatureComparison_GivesEachObjectComparisonTheOrigins(t *testing.T) {
	tests := []struct {
		name             string
		desired, current schemaext.Origin
	}{
		{name: "a document to a read", desired: schemaext.OriginRead, current: schemaext.OriginDocument},
		{name: "a read to a document", desired: schemaext.OriginDocument, current: schemaext.OriginRead},
		{name: "unstated", desired: schemaext.OriginUnknown, current: schemaext.OriginUnknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var desired, current schemaext.Origin
			runtime := mustRuntime(c, comparisonProvider(comparisonFunc(func(ctx context.Context, r schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
				desired, current = r.DesiredOrigin, r.CurrentOrigin
				return unchangedComparison(ctx, r)
			})))
			objects := comparisonRequest(c)
			request := schemaext.ComparisonRequest{Target: objects.Target, Owners: objects.Parents,
				Desired:       schemaext.FeatureState{Objects: objects.Desired.Objects},
				DesiredOrigin: test.desired, CurrentOrigin: test.current}

			result, err := runtime.CompareFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(desired, qt.Equals, test.desired)
			c.Assert(current, qt.Equals, test.current)
		})
	}
}
