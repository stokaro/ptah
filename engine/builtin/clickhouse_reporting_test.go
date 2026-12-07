package builtin_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

// A ClickHouse column with a CODEC carries the column storage facet in both
// representations, and inspect and stats pass every feature value to the
// report batch. Without a reporting service for the facet the batch refuses
// the whole schema with "no reporting for", which stopped schema inspect
// --format hcl and --format sql on any table holding such a column.
func TestReportFeatures_ClickHouseColumnStorage(t *testing.T) {
	for _, test := range []struct {
		name           string
		representation schemaext.Representation
		value          schemaext.Value
	}{
		{"read", schemaext.Observed, &chschema.ObservedColumn{Codec: "ZSTD(3)"}},
		{"declaration", schemaext.Desired, &chschema.DesiredColumn{Codec: "ZSTD(3)"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Target: "clickhouse", Representation: test.representation,
				Values: []schemaext.Value{test.value}})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Values, qt.DeepEquals, []schemaext.ValueReport{
				{Kind: chschema.ColumnKind, Counts: []schemaext.MetricCount{{Name: "clickhouse_column_storage", Value: 1}}},
			})
		})
	}
}

// Every model the ClickHouse owner attaches to a read or a declaration has a
// reporting service in both representations, so a new facet that is read but
// not reported fails here rather than in a user's inspect.
func TestReportFeatures_ClickHouseReportsEveryModel(t *testing.T) {
	kinds := []schemaext.Kind{
		chschema.TableKind, chschema.IndexKind, chschema.RefreshKind,
		chschema.ViewStorageKind, chschema.RowPolicyKind, chschema.ColumnKind,
	}
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		t.Run(string(representation), func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Target: "clickhouse", Representation: representation})

			c.Assert(err, qt.IsNil)
			reported := make([]schemaext.Kind, 0, len(report.Definitions))
			for _, definition := range report.Definitions {
				reported = append(reported, definition.Kind)
			}
			for _, kind := range kinds {
				c.Assert(slices.Contains(reported, kind), qt.IsTrue, qt.Commentf("no reporting for %q", kind))
			}
		})
	}
}
