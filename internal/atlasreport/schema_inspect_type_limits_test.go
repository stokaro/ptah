package atlasreport_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// typeLimitLine matches a not-described line of a PostgreSQL user type kind.
var typeLimitLine = regexp.MustCompile(`(?m)^// ptah:not-described (?:domain|composite|range)\b`)

// TestSchemaInspect_ASQLiteReadWritesNoTypeLimit pins that inspecting a target
// without domains, composite types or range types writes no not-described line
// for them, on the native and the Atlas-compatible framing. Such a line would
// declare a gap in a family SQLite does not have, and the pinned binary's
// output carries none.
func TestSchemaInspect_ASQLiteReadWritesNoTypeLimit(t *testing.T) {
	for _, test := range []struct {
		name    string
		framing bool
	}{
		{name: "native"},
		{name: "compatibility", framing: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			format := must.Must(atlasreport.NormalizeSchemaInspectFormat("hcl"))

			output, err := atlasreport.RenderSchemaInspect(format, emptySQLiteInspectReport(c, test.framing))

			c.Assert(err, qt.IsNil)
			c.Assert(typeLimitLine.FindAllString(output.Text, -1), qt.HasLen, 0, qt.Commentf("output:\n%s", output.Text))
		})
	}
}

// TestSchemaInspect_APostgreSQLReadKeepsItsTypeLimits is the control the test
// above needs: a PostgreSQL read that could not reach its user types writes a
// line for each kind, so a writer that never wrote one would not pass both.
func TestSchemaInspect_APostgreSQLReadKeepsItsTypeLimits(t *testing.T) {
	c := qt.New(t)
	unread := coverage.Set{}
	for _, kind := range []coverage.Kind{coverage.Domain, coverage.Composite} {
		unread = unread.With(coverage.Object{Kind: kind, Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget})
	}
	ranges := must.Must(pgtype.Coverage(pgtype.RangeKind, schemaext.Desired,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "range type dependencies are unavailable"}, nil))
	report := newInspectReport(c,
		&schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "public"}}, NotDescribed: unread, FeatureCoverage: ranges},
		&catalog.Database{Schemas: []catalog.Schema{{Name: "public"}}},
		catalog.ServerInfo{Dialect: platform.Postgres, Schema: "public"},
		nil,
		atlasreport.SchemaInspectReportOptions{DescribeSchemas: true},
	)
	format := must.Must(atlasreport.NormalizeSchemaInspectFormat("hcl"))

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(typeLimitLine.FindAllString(output.Text, -1), qt.DeepEquals, []string{
		"// ptah:not-described composite", "// ptah:not-described domain", "// ptah:not-described range",
	}, qt.Commentf("output:\n%s", output.Text))
}

// sqlRangeInspectRuntime isolates SQL owner recognition in the split test.
type sqlRangeInspectRuntime struct {
	atlasreport.InspectRuntime
}

func (sqlRangeInspectRuntime) HCL() hclext.Set { return hclext.Set{} }

// rangeInspectReport holds the table items and range coverage from a runtime
// whose HCL readers do not recognize the SQL owner's header.
func rangeInspectReport(c *qt.C, knowledge schemaext.Knowledge) *atlasreport.SchemaInspectReport {
	c.Helper()
	ranges := must.Must(pgtype.Coverage(pgtype.RangeKind, schemaext.Desired, knowledge, nil))
	report, err := atlasreport.NewSchemaInspectReport(c.Context(),
		&schemamodel.Database{
			Tables:          []schemamodel.Table{{StructName: "items", Name: "items"}},
			Fields:          []schemamodel.Field{{StructName: "items", Name: "id", Type: "INTEGER", Primary: true}},
			FeatureCoverage: ranges,
		},
		&catalog.Database{Schemas: []catalog.Schema{{Name: "public"}}},
		catalog.ServerInfo{Dialect: platform.Postgres, Schema: "public"},
		nil,
		atlasreport.SchemaInspectReportOptions{},
		sqlRangeInspectRuntime{InspectRuntime: inspectRuntime(c)},
	)
	c.Assert(err, qt.IsNil)
	return report
}

// The SQL document of a read that does not describe range types carries the
// type owner's range line, as the HCL document does, and the SQL schema reader
// reads it back as a limit on its claim. Without the line the read-back claims
// every range type, and a plan from it drops each one the target holds.
func TestSchemaInspectSQLCarriesTheRangeLimit_HappyPath(t *testing.T) {
	c := qt.New(t)
	report := rangeInspectReport(c, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the source has no range type syntax"})

	sql, err := report.MarshalSQL()

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Matches, `(?s)-- ptah:not-described range\n\nCREATE TABLE "items" .*`)
	read, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), platform.Postgres, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	whole := objectidentity.ID{Kind: objectidentity.Kind(pgtype.RangeKind)}
	c.Assert(read.FeatureCoverage.Lookup(pgtype.RangeKind, whole).State, qt.Equals, schemaext.Uninspected)
}

func TestSchemaInspectSplitSQLCarriesTheRangeLimit_HappyPath(t *testing.T) {
	c := qt.New(t)
	report := rangeInspectReport(c, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the source has no range type syntax"})

	output, err := atlasreport.RenderSchemaInspect(`{{ sql . | split "type" | write "out" }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Files, qt.HasLen, 1)
	read, _, err := sqlschema.ReadWith(c.Context(), []byte(output.Files[0].Data), platform.Postgres, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	whole := objectidentity.ID{Kind: objectidentity.Kind(pgtype.RangeKind)}
	c.Assert(read.FeatureCoverage.Lookup(pgtype.RangeKind, whole).State, qt.Equals, schemaext.Uninspected)
}

func TestSchemaInspectSplitSQLCopiesANamedRangeLimitOnce_HappyPath(t *testing.T) {
	c := qt.New(t)
	report := rangeInspectReport(c, schemaext.Knowledge{State: schemaext.Complete})
	directive := `-- ptah:not-described range "public.floatrange"`
	document := directive + "\n-- Keep this comment\n\nCREATE TABLE items (id INT);\n"
	format := fmt.Sprintf(`{{ %q | split "type" | write "out" }}`, document)

	output, err := atlasreport.RenderSchemaInspect(format, report)

	c.Assert(err, qt.IsNil)
	c.Assert(output.Files, qt.HasLen, 1)
	data := output.Files[0].Data
	c.Assert(strings.Count(data, directive), qt.Equals, 1)
	c.Assert(data, qt.Contains, "-- Keep this comment")
	read, _, err := sqlschema.ReadWith(c.Context(), []byte(data), platform.Postgres, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	ref := pgtype.Ref(pgtype.RangeKind, "public", "floatrange")
	c.Assert(read.FeatureCoverage.Lookup(pgtype.RangeKind, ref).State, qt.Equals, schemaext.Uninspected)
}

// The control: a read that describes every range type writes no range line,
// and its read-back claims them all.
func TestSchemaInspectSQLWritesNoRangeLimitForACompleteRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	report := rangeInspectReport(c, schemaext.Knowledge{State: schemaext.Complete})

	sql, err := report.MarshalSQL()

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Matches, `CREATE TABLE "items" (?s).*`)
	read, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), platform.Postgres, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	whole := objectidentity.ID{Kind: objectidentity.Kind(pgtype.RangeKind)}
	c.Assert(read.FeatureCoverage.Lookup(pgtype.RangeKind, whole).State, qt.Equals, schemaext.Complete)
}
