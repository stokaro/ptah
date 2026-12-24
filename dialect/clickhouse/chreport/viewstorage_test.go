package chreport_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chreport"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
)

// A captured view counts under the metric of the place it keeps its rows in,
// and as 0 under the other, in either representation.
func TestViewStorageReportsCountTargetsAndEngines(t *testing.T) {
	target := chschema.ViewTarget{Table: "dst"}
	inner := &chschema.InnerStorage{Engine: "ReplicatedMergeTree", OrderBy: "k", PrimaryKey: "k"}
	for _, test := range []struct {
		name             string
		representation   schemaext.Representation
		value            schemaext.Value
		engines, targets int
	}{
		{"declared target", schemaext.Desired, &chschema.DesiredViewStorage{ViewTarget: target}, 0, 1},
		{"declared engine", schemaext.Desired, &chschema.DesiredViewStorage{Inner: inner}, 1, 0},
		{"observed target", schemaext.Observed, &chschema.ObservedViewStorage{ViewTarget: target}, 0, 1},
		{"observed engine", schemaext.Observed, &chschema.ObservedViewStorage{Inner: inner}, 1, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(engine.New(engine.Provider{
				ID: "example.org/view-storage-reports", Codecs: chschema.ViewStorageCodecs(),
				Reporting: []engine.Reporting{{
					Representation: test.representation, Definitions: chreport.ViewStorageDefinitions(), Service: chreport.ViewStorageService{},
				}},
			}))

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Representation: test.representation, Values: []schemaext.Value{test.value}})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Values, qt.DeepEquals, []schemaext.ValueReport{{Kind: chschema.ViewStorageKind, Counts: []schemaext.MetricCount{
				{Name: "clickhouse_materialized_view_engines", Value: test.engines},
				{Name: "clickhouse_materialized_view_targets", Value: test.targets},
			}}})
		})
	}
}

func TestViewStorageReports_FailurePath(t *testing.T) {
	valid := &chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}
	for _, test := range []struct {
		name    string
		invalid schemaext.Value
	}{
		{"an observation among declarations", &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{"a typed nil", (*chschema.DesiredViewStorage)(nil)},
		{"an inner table without an engine", &chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{OrderBy: "k"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report, err := (chreport.ViewStorageService{}).ReportValues(t.Context(), schemaext.ReportingRequest{
				Representation: schemaext.Desired, Values: []schemaext.Value{valid, test.invalid},
			})
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(report, qt.IsNil)
		})
	}
}
