package chreport_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chreport"
	"ptah.run/dialect/clickhouse/chschema"
)

// Each captured entity counts once in its representation.
func TestWorkloadEntityReporting_HappyPath(t *testing.T) {
	c := qt.New(t)
	entity := chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: "all"}}

	got, err := chreport.WorkloadEntityService{}.ReportValues(t.Context(), schemaext.ReportingRequest{Representation: schemaext.Observed,
		Values: []schemaext.Value{&chschema.ObservedWorkloadEntity{WorkloadEntity: entity}, &chschema.ObservedWorkloadEntity{WorkloadEntity: entity}}})

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []schemaext.ValueReport{
		{Kind: chschema.WorkloadEntityKind, Counts: []schemaext.MetricCount{{Name: "clickhouse_workload_entities", Value: 1}}},
		{Kind: chschema.WorkloadEntityKind, Counts: []schemaext.MetricCount{{Name: "clickhouse_workload_entities", Value: 1}}},
	})
	c.Assert(chreport.WorkloadEntityDefinitions()[0].DisplayName, qt.Equals, "ClickHouse resources and workloads")
}

// A value of the other representation, or one that names neither form, is
// refused rather than counted.
func TestWorkloadEntityReporting_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name           string
		representation schemaext.Representation
		value          schemaext.Value
	}{
		{name: "mismatched representation", representation: schemaext.Observed,
			value: &chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{}}}},
		{name: "no form", representation: schemaext.Desired, value: &chschema.DesiredWorkloadEntity{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := chreport.WorkloadEntityService{}.ReportValues(t.Context(),
				schemaext.ReportingRequest{Representation: test.representation, Values: []schemaext.Value{test.value}})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(got, qt.IsNil)
		})
	}
}
