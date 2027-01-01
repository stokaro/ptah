package engine_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// bytesOf is the memory call asks for. The test binary runs these tests one
// at a time, so nothing else allocates in between.
func bytesOf(call func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	call()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// objectsOnTables are count objects, each below a table of its own, and the
// tables as both sides hold them.
func objectsOnTables(count int) (schemaext.Objects, []schemaext.ParentState) {
	builder := objectidentity.NewBuilder(identifier.ForDialect("postgres"))
	objects := make([]schemaext.Object, count)
	parents := make([]schemaext.ParentState, count)
	for i := range count {
		table := builder.TableParts("", fmt.Sprintf("t%05d", i))
		ref := builder.SchemaScopedParts(objectidentity.Kind(conversionFirst), "", "held")
		ref.Parent = table.Name
		objects[i] = schemaext.Object{Ref: ref, Value: &conversionValue{ID: conversionFirst, Number: i}}
		parents[i] = schemaext.ParentState{Subject: table, Desired: true, Current: true}
	}
	return must.Must(schemaext.NewObjects(objects...)), parents
}

// TestCompareObjects_CostGrowsWithTheObjects compares a schema with itself,
// with one change for each object, for a number of objects and for eight
// times as many. Collecting every identity to look one up asks for sixty-four
// times the memory. The count of bytes does not depend on how busy the
// machine is, as a time does.
func TestCompareObjects_CostGrowsWithTheObjects(t *testing.T) {
	c := qt.New(t)
	host := mustRuntime(c, comparisonProvider(comparisonFunc(func(_ context.Context, r schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
		result := schemaext.ObjectComparisonResult{Complete: true, Desired: r.Desired}
		for _, ref := range r.Desired.Objects.Refs() {
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: ref, Value: &comparedChange{Number: 1}})
		}
		return result, nil
	})))
	asked := func(count int) uint64 {
		objects, parents := objectsOnTables(count)
		request := schemaext.ObjectComparisonRequest{Target: "custom", Desired: schemaext.ObjectState{Objects: objects},
			Current: schemaext.ObjectState{Objects: objects}, Parents: parents}
		return bytesOf(func() {
			result, err := host.CompareObjects(c.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, count)
		})
	}
	// The first comparison also fills what the runtime keeps per process.
	asked(1)

	short, long := asked(200), asked(1600)

	c.Assert(long < 20*short, qt.IsTrue, qt.Commentf("%d bytes for 200 objects, %d for 1600", short, long))
}

// TestNormalizeObjects_CostGrowsWithTheObjects is the same measurement of a
// normalization whose owner answers for every object.
func TestNormalizeObjects_CostGrowsWithTheObjects(t *testing.T) {
	c := qt.New(t)
	host := mustRuntime(c, normalizationProvider(normalizationFunc(func(_ context.Context, r schemaext.NormalizationRequest) (schemaext.NormalizationResult, error) {
		return schemaext.NormalizationResult{Complete: true, Desired: r.Desired}, nil
	})))
	asked := func(count int) uint64 {
		objects, _ := objectsOnTables(count)
		request := schemaext.NormalizationRequest{Target: "custom", Session: &probeSession{}, Desired: schemaext.ObjectState{Objects: objects}}
		return bytesOf(func() {
			result, err := host.NormalizeObjects(c.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Desired.Objects.Len(), qt.Equals, count)
		})
	}
	asked(1)

	short, long := asked(200), asked(1600)

	c.Assert(long < 20*short, qt.IsTrue, qt.Commentf("%d bytes for 200 objects, %d for 1600", short, long))
}
