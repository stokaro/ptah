package openlineage_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"ptah.run/internal/openlineage"
	"ptah.run/internal/schemalineage"
)

// The schemas in testdata are the ones https://openlineage.io/spec publishes, at
// the versions the events name. OpenLineage licenses them under Apache-2.0.
func publishedSchemas(c *qt.C) *jsonschema.Compiler {
	c.Helper()
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	for file, location := range map[string]string{
		"OpenLineage.json":               "https://openlineage.io/spec/2-0-2/OpenLineage.json",
		"ColumnLineageDatasetFacet.json": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
		"DatasetTypeDatasetFacet.json":   "https://openlineage.io/spec/facets/1-0-0/DatasetTypeDatasetFacet.json",
	} {
		data, err := os.ReadFile(filepath.Join("testdata", file))
		c.Assert(err, qt.IsNil)
		document, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
		c.Assert(err, qt.IsNil)
		c.Assert(compiler.AddResource(location, document), qt.IsNil)
	}
	return compiler
}

// validateEvents holds each line of output to the event schema, and each facet
// to the schema the facet itself names. It returns how many events there are.
func validateEvents(c *qt.C, output string) int {
	c.Helper()
	compiler := publishedSchemas(c)
	eventSchema, err := compiler.Compile("https://openlineage.io/spec/2-0-2/OpenLineage.json")
	c.Assert(err, qt.IsNil)
	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	for _, line := range lines {
		event, err := jsonschema.UnmarshalJSON(strings.NewReader(line))
		c.Assert(err, qt.IsNil)
		c.Assert(eventSchema.Validate(event), qt.IsNil)
		for _, output := range event.(map[string]any)["outputs"].([]any) {
			for _, facet := range output.(map[string]any)["facets"].(map[string]any) {
				facetSchema, err := compiler.Compile(facet.(map[string]any)["_schemaURL"].(string))
				c.Assert(err, qt.IsNil)
				c.Assert(facetSchema.Validate(facet), qt.IsNil)
			}
		}
	}
	return len(lines)
}

func sampleLineage() ([]openlineage.View, schemalineage.Result) {
	return []openlineage.View{{Name: "sales.totals", Materialized: true}, {Name: "contacts"}, {Name: "constant"}}, schemalineage.Result{
		Edges: []schemalineage.Edge{
			{FromTable: "users", FromColumn: "id", ToView: "contacts", ToColumn: "id"},
			{FromTable: "users", FromColumn: "first", ToView: "contacts", ToColumn: "name"},
			{FromTable: "users", FromColumn: "last", ToView: "contacts", ToColumn: "name"},
			{FromTable: `sales."odd.name"`, FromColumn: "amount", ToView: "sales.totals", ToColumn: "total", Materialized: true},
		},
		Reads: []schemalineage.ViewRead{{Table: "users", Column: "active", ByView: "contacts"}},
	}
}

func sampleOptions() openlineage.Options {
	return openlineage.Options{
		Namespace: "postgres://db.example:5432", EventTime: openlineage.DefaultEventTime, Database: "app", DefaultSchema: "public",
	}
}

func TestWrite_HappyPath(t *testing.T) {
	c := qt.New(t)
	views, lineage := sampleLineage()
	var output, again bytes.Buffer

	err := openlineage.Write(&output, views, lineage, sampleOptions())

	c.Assert(err, qt.IsNil)
	c.Assert(validateEvents(c, output.String()), qt.Equals, 3)
	lines := strings.Split(output.String(), "\n")
	var event struct {
		EventTime string
		Job       struct{ Namespace, Name string }
		Inputs    []struct{ Namespace, Name string }
		Outputs   []struct {
			Namespace, Name string
			Facets          struct {
				DatasetType   struct{ DatasetType, SubType string }
				ColumnLineage struct {
					Fields map[string]struct {
						InputFields []struct{ Name, Field string }
					}
					Dataset []struct {
						Name, Field     string
						Transformations []struct{ Type string }
					}
				}
			}
		}
	}
	// In name order the constant view comes first. It reads nothing, which an
	// event with no input says.
	c.Assert(json.Unmarshal([]byte(lines[0]), &event), qt.IsNil)
	c.Assert(event.Job.Name, qt.Equals, "app.public.constant")
	c.Assert(event.Inputs, qt.HasLen, 0)
	c.Assert(json.Unmarshal([]byte(lines[1]), &event), qt.IsNil)
	c.Assert(event.EventTime, qt.Equals, "1970-01-01T00:00:00Z")
	c.Assert(event.Outputs[0].Name, qt.Equals, "app.public.contacts")
	c.Assert(event.Outputs[0].Namespace, qt.Equals, "postgres://db.example:5432")
	c.Assert(event.Inputs, qt.DeepEquals, []struct{ Namespace, Name string }{{"postgres://db.example:5432", "app.public.users"}})
	fields := event.Outputs[0].Facets.ColumnLineage.Fields
	c.Assert(fields, qt.HasLen, 2)
	c.Assert(fields["name"].InputFields, qt.DeepEquals, []struct{ Name, Field string }{{"app.public.users", "first"}, {"app.public.users", "last"}})
	c.Assert(event.Outputs[0].Facets.ColumnLineage.Dataset, qt.HasLen, 1)
	c.Assert(event.Outputs[0].Facets.ColumnLineage.Dataset[0].Field, qt.Equals, "active")
	c.Assert(event.Outputs[0].Facets.ColumnLineage.Dataset[0].Transformations[0].Type, qt.Equals, "INDIRECT")
	c.Assert(lines[2], qt.Contains, `"app.sales.odd.name"`)
	c.Assert(lines[2], qt.Contains, `"subType":"MATERIALIZED"`)

	c.Assert(openlineage.Write(&again, views, lineage, sampleOptions()), qt.IsNil)
	c.Assert(again.String(), qt.Equals, output.String())
}

// The names follow https://openlineage.io/docs/spec/naming, which gives a
// server as scheme, host and port.
func TestNamespace_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, url, want string }{
		{"PostgreSQL", "postgres://app:hunter2@db.example:5433/app?sslmode=require", "postgres://db.example:5433"},
		{"the default port", "postgresql://app@db.example/app", "postgres://db.example:5432"},
		{"MySQL", "mysql://app:hunter2@db.example/app", "mysql://db.example:3306"},
		{"the driver's form", "mysql://app:hunter2@tcp(db.example:3307)/app", "mysql://db.example:3307"},
		{"SQL Server", "sqlserver://sa:hunter2@db.example:1434?database=app", "mssql://db.example:1434"},
		{"SQL Server without a port", "sqlserver://sa@db.example?database=app", "mssql://db.example:1433"},
		{"a named instance with its port", "sqlserver://sa@db.example:1500/reporting?database=app", "mssql://db.example:1500"},
		{"Oracle", "oracle://app:hunter2@db.example/FREEPDB1", "oracle://db.example:1521"},
		{"IPv6", "postgres://app@[2001:db8::1]/app", "postgres://[2001:db8::1]:5432"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := openlineage.Namespace(test.url)
			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestNamespace_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, url string }{
		{"a file", "sqlite://app.db"},
		{"a socket", "mysql+unix:///run/mysqld/mysqld.sock?database=app"},
		{"several servers", "postgres://app@a:5432,b:5432/app"},
		{"a named instance whose port the server gives", "sqlserver://sa@db.example/reporting?database=app"},
		{"no URL", "db.example"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := openlineage.Namespace(test.url)
			c.Assert(found, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// A schema file knows no database and no default schema, so a dataset keeps the
// name the file gives it.
func TestWrite_NamesAsDeclared(t *testing.T) {
	c := qt.New(t)
	views, lineage := sampleLineage()
	var output bytes.Buffer

	err := openlineage.Write(&output, views, lineage, openlineage.Options{
		Namespace: "warehouse", EventTime: time.Date(2026, time.January, 2, 15, 4, 5, 0, time.FixedZone("CET", 3600)),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(validateEvents(c, output.String()), qt.Equals, 3)
	c.Assert(output.String(), qt.Contains, `"eventTime":"2026-01-02T14:04:05Z"`)
	c.Assert(output.String(), qt.Contains, `"name":"users"`)
	c.Assert(output.String(), qt.Contains, `"name":"sales.totals"`)
}

func TestWrite_NoViews(t *testing.T) {
	c := qt.New(t)
	var output bytes.Buffer
	c.Assert(openlineage.Write(&output, nil, schemalineage.Result{}, sampleOptions()), qt.IsNil)
	c.Assert(output.String(), qt.Equals, "")
}
