package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/engine/builtin"
)

// Every model the bundled owners register in a representation has a report in
// it. Inspect and stats hand every feature value and every facet to one report
// batch, and a kind with no report refuses the whole batch: a SQL Server
// schema-bound function, which every security policy needs, and a PostgreSQL
// STRICT function each stopped schema inspect in HCL and SQL with "no reporting
// for" (stokaro/ptah#7468). A new model that is read but not reported fails
// here rather than in a user's inspect.
func TestReportFeatures_ReportsEveryRegisteredModel(t *testing.T) {
	for _, representation := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		t.Run(string(representation), func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Representation: representation})

			c.Assert(err, qt.IsNil)
			reported := make(map[schemaext.Kind]bool, len(report.Definitions))
			for _, definition := range report.Definitions {
				reported[definition.Kind] = true
			}
			var unreported []schemaext.Kind
			for _, codec := range runtime.Codecs().Definitions() {
				if codec.Representation == representation && !reported[codec.Kind] {
					unreported = append(unreported, codec.Kind)
				}
			}
			c.Assert(unreported, qt.HasLen, 0)
		})
	}
}

// A routine's options facet and a function's properties facet are counted
// once each, in the representation the request names.
func TestReportFeatures_RoutineFacets_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name           string
		target         string
		representation schemaext.Representation
		value          schemaext.Value
		want           schemaext.ValueReport
	}{
		{
			name: "SQL Server read", target: "sqlserver", representation: schemaext.Observed,
			value: &mssqlschema.ObservedRoutineOptions{SchemaBinding: true},
			want:  schemaext.ValueReport{Kind: mssqlschema.RoutineOptionsKind, Counts: []schemaext.MetricCount{{Name: "mssql_routine_options", Value: 1}}},
		},
		{
			name: "SQL Server declaration", target: "sqlserver", representation: schemaext.Desired,
			value: &mssqlschema.DesiredRoutineOptions{Recompile: true},
			want:  schemaext.ValueReport{Kind: mssqlschema.RoutineOptionsKind, Counts: []schemaext.MetricCount{{Name: "mssql_routine_options", Value: 1}}},
		},
		{
			name: "PostgreSQL read", target: "postgres", representation: schemaext.Observed,
			value: &pgroutine.ObservedProperties{Strict: true},
			want:  schemaext.ValueReport{Kind: pgroutine.PropertiesKind, Counts: []schemaext.MetricCount{{Name: "postgres_function_properties", Value: 1}}},
		},
		{
			name: "PostgreSQL declaration", target: "postgres", representation: schemaext.Desired,
			value: &pgroutine.DesiredProperties{Leakproof: true},
			want:  schemaext.ValueReport{Kind: pgroutine.PropertiesKind, Counts: []schemaext.MetricCount{{Name: "postgres_function_properties", Value: 1}}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{
				Target: test.target, Representation: test.representation, Values: []schemaext.Value{test.value},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Values, qt.DeepEquals, []schemaext.ValueReport{test.want})
		})
	}
}

// A value of the other representation is refused, so a read is never
// counted as a declaration.
func TestReportFeatures_RoutineFacets_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name           string
		target         string
		representation schemaext.Representation
		value          schemaext.Value
	}{
		{"SQL Server read as a declaration", "sqlserver", schemaext.Desired, &mssqlschema.ObservedRoutineOptions{SchemaBinding: true}},
		{"SQL Server option set that states none", "sqlserver", schemaext.Observed, &mssqlschema.ObservedRoutineOptions{}},
		{"PostgreSQL read as a declaration", "postgres", schemaext.Desired, &pgroutine.ObservedProperties{Strict: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{
				Target: test.target, Representation: test.representation, Values: []schemaext.Value{test.value},
			})

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(report.Values, qt.IsNil)
		})
	}
}
