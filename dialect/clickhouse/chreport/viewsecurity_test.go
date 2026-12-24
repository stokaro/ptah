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

func TestViewSecurityReports_HappyPath(t *testing.T) {
	none := chschema.ViewSecurity{Mode: chschema.SecurityNone}
	for _, test := range []struct {
		representation schemaext.Representation
		value          schemaext.Value
	}{
		{schemaext.Desired, &chschema.DesiredViewSecurity{ViewSecurity: none}},
		{schemaext.Observed, &chschema.ObservedViewSecurity{ViewSecurity: none}},
	} {
		t.Run(string(test.representation), func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(engine.New(engine.Provider{
				ID: "example.org/view-security-reports", Codecs: chschema.ViewSecurityCodecs(),
				Reporting: []engine.Reporting{{Representation: test.representation, Definitions: chreport.ViewSecurityDefinitions(), Service: chreport.ViewSecurityService{}}},
			}))

			report, err := runtime.ReportFeatures(t.Context(), schemaext.ReportingRequest{Representation: test.representation, Values: []schemaext.Value{test.value}})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Definitions[0].DisplayName, qt.Equals, "ClickHouse view security")
			c.Assert(report.Values, qt.DeepEquals, []schemaext.ValueReport{{Kind: chschema.ViewSecurityKind, Counts: []schemaext.MetricCount{{Name: "clickhouse_views_with_sql_security", Value: 1}}}})
		})
	}
}

func TestViewSecurityReports_FailurePath(t *testing.T) {
	none := chschema.ViewSecurity{Mode: chschema.SecurityNone}
	for _, test := range []struct {
		name           string
		representation schemaext.Representation
		valid, invalid schemaext.Value
	}{
		{"an observation among declarations", schemaext.Desired, &chschema.DesiredViewSecurity{ViewSecurity: none}, &chschema.ObservedViewSecurity{ViewSecurity: none}},
		{"a clause without a mode", schemaext.Observed, &chschema.ObservedViewSecurity{ViewSecurity: none}, &chschema.ObservedViewSecurity{}},
		{"another model", schemaext.Desired, &chschema.DesiredViewSecurity{ViewSecurity: none}, &chschema.DesiredIndex{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report, err := (chreport.ViewSecurityService{}).ReportValues(t.Context(), schemaext.ReportingRequest{Representation: test.representation, Values: []schemaext.Value{test.valid, test.invalid}})
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(report, qt.IsNil)
		})
	}
}
