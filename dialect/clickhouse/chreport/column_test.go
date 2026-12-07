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

// Each captured column storage value counts one column, in either
// representation, under labels a caller cannot change.
func TestColumnReportsCountColumnsWithStorage(t *testing.T) {
	for _, test := range []struct {
		name           string
		representation schemaext.Representation
		value          schemaext.Value
	}{
		{"declared codec", schemaext.Desired, &chschema.DesiredColumn{Codec: "ZSTD(3)"}},
		{"observed codec", schemaext.Observed, &chschema.ObservedColumn{Codec: "ZSTD(3)"}},
		{"observed TTL", schemaext.Observed, &chschema.ObservedColumn{TTL: "d + toIntervalDay(1)"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			definitions := chreport.ColumnDefinitions()
			runtime := must.Must(engine.New(engine.Provider{
				ID: "example.org/column-reports", Codecs: chschema.ColumnCodecs(),
				Reporting: []engine.Reporting{{Representation: test.representation, Definitions: definitions, Service: chreport.ColumnService{}}},
			}))
			definitions[0].Metrics[0].Name = "mutated"

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Representation: test.representation, Values: []schemaext.Value{test.value}})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Definitions, qt.DeepEquals, chreport.ColumnDefinitions())
			c.Assert(report.Definitions[0].DisplayName, qt.Equals, "ClickHouse column storage")
			c.Assert(report.Values, qt.DeepEquals, []schemaext.ValueReport{{Kind: chschema.ColumnKind, Counts: []schemaext.MetricCount{{Name: "clickhouse_column_storage", Value: 1}}}})
		})
	}
}

func TestColumnReports_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name           string
		representation schemaext.Representation
		valid, invalid schemaext.Value
	}{
		{"an observation among declarations", schemaext.Desired, &chschema.DesiredColumn{Codec: "ZSTD(3)"}, &chschema.ObservedColumn{Codec: "ZSTD(3)"}},
		{"a declaration among observations", schemaext.Observed, &chschema.ObservedColumn{Codec: "ZSTD(3)"}, &chschema.DesiredColumn{Codec: "ZSTD(3)"}},
		{"a typed nil", schemaext.Desired, &chschema.DesiredColumn{Codec: "ZSTD(3)"}, (*chschema.DesiredColumn)(nil)},
		{"no clause", schemaext.Observed, &chschema.ObservedColumn{Codec: "ZSTD(3)"}, &chschema.ObservedColumn{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(engine.New(engine.Provider{
				ID: "example.org/column-reports", Codecs: chschema.ColumnCodecs(),
				Reporting: []engine.Reporting{{Representation: test.representation, Definitions: chreport.ColumnDefinitions(), Service: chreport.ColumnService{}}},
			}))

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Representation: test.representation,
				Values: []schemaext.Value{test.valid, test.invalid}})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(report, qt.DeepEquals, schemaext.FeatureReport{})
		})
	}
}
