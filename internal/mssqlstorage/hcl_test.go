package mssqlstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/mssqlstorage"
)

// documentedPartitions is the shape Atlas's public documentation of SQL
// Server partitioning gives the two blocks: a LEFT function with the range
// left out, a RIGHT one, and a scheme with one filegroup for each partition.
const documentedPartitions = `
partition_function "PF1" {
  input  = int
  values = ["100", "200", "300"]
}

partition_function "PF2" {
  input  = int
  range  = RIGHT
  values = ["100", "200", "300"]
}

partition_scheme "PS1" {
  partition  = partition_function.PF1
  filegroups = ["PRIMARY", "PRIMARY", "PRIMARY", "PRIMARY"]
}
`

func storageSet(c *qt.C) hclext.Set {
	c.Helper()
	set, err := hclext.NewSet(mssqlstorage.HCL())
	c.Assert(err, qt.IsNil)
	return set
}

func parse(c *qt.C, document string) (*schemamodel.Database, error) {
	c.Helper()
	return atlashcl.ParseWithOptions(c.Context(), []byte(document), "schema.hcl", atlashcl.Options{HCL: storageSet(c)})
}

// declaredValues is every declared object's value, in the order of the
// objects' identities.
func declaredValues(c *qt.C, db *schemamodel.Database) []schemaext.Value {
	c.Helper()
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	values := make([]schemaext.Value, 0, len(objects))
	for _, object := range objects {
		values = append(values, object.Value)
	}
	return values
}

func TestHCLDecode_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := parse(c, documentedPartitions)

	c.Assert(err, qt.IsNil)
	c.Assert(declaredValues(c, db), qt.ContentEquals, []schemaext.Value{
		&mssqlstorage.DesiredFunction{Name: "PF1", Input: "int", Values: []string{"100", "200", "300"}},
		&mssqlstorage.DesiredFunction{Name: "PF2", Input: "int", Range: "RIGHT", Values: []string{"100", "200", "300"}},
		&mssqlstorage.DesiredScheme{Name: "PS1", Function: "PF1", Filegroups: []string{"PRIMARY", "PRIMARY", "PRIMARY", "PRIMARY"}},
	})
	objects := must.Must(db.FeatureObjects.All())
	c.Assert(objects[0].Targets, qt.DeepEquals, []string{platform.SQLServer})
}

// A boundary value the format writes as a string becomes the SQL literal the
// statement carries: a number stays bare, a literal stays as written, and any
// other text is quoted.
func TestHCLDecodeBoundaryLiterals_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := parse(c, `
partition_function "by_day" {
  input  = date
  values = ["2024-01-01", "'2025-01-01'", "N'2026-01-01'", "-5", "1.5", "it's"]
}
`)

	c.Assert(err, qt.IsNil)
	c.Assert(declaredValues(c, db), qt.DeepEquals, []schemaext.Value{
		&mssqlstorage.DesiredFunction{Name: "by_day", Input: "date",
			Values: []string{"'2024-01-01'", "'2025-01-01'", "N'2026-01-01'", "-5", "1.5", "'it''s'"}},
	})
}

func TestHCLDecode_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     string
	}{
		{
			name: "a scheme names fewer filegroups than its function has partitions",
			document: `
partition_function "pf" {
  input  = int
  values = ["1", "2"]
}
partition_scheme "ps" {
  partition  = partition_function.pf
  filegroups = ["PRIMARY"]
}`,
			want: `(?s).*partition_scheme "ps" names 1 filegroups; its partition function "pf" has 3 partitions.*`,
		},
		{
			name:     "a function names a schema",
			document: `partition_function "dbo" "pf" { input = int }`,
			want:     `(?s).*partition_function "pf" names schema "dbo"; a SQL Server partition function belongs to the database.*`,
		},
		{
			name:     "a function has no input type",
			document: `partition_function "pf" { values = ["1"] }`,
			want:     `(?s).*partition_function "pf" requires input.*`,
		},
		{
			name:     "a function has a range SQL Server does not take",
			document: "partition_function \"pf\" {\n  input = int\n  range = MIDDLE\n}",
			want:     `(?s).*partition function "pf" has range "MIDDLE"; SQL Server takes LEFT or RIGHT.*`,
		},
		{
			name:     "a scheme has no partition reference",
			document: `partition_scheme "ps" { filegroups = ["PRIMARY"] }`,
			want:     `(?s).*partition_scheme "ps" requires partition.*`,
		},
		{
			name:     "a scheme names no filegroup",
			document: `partition_scheme "ps" { partition = partition_function.pf }`,
			want:     `(?s).*partition scheme "ps" maps its partitions to no filegroup.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := parse(c, test.document)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(db, qt.IsNil)
		})
	}
}

// The writer writes the blocks the reader reads, in the documented shape: the
// range only where it is RIGHT, the function as a reference, and a scheme the
// model keeps in its ALL TO form with one filegroup for each partition.
func TestHCLEncode_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
		mssqlstorage.DeclaredFunction(mssqlstorage.DesiredFunction{Name: "PF1", Input: "INT", Values: []string{"100", "200", "300"}}),
		mssqlstorage.DeclaredFunction(mssqlstorage.DesiredFunction{Name: "PF2", Input: "int", Range: "right", Values: []string{"'a'"}}),
		mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "PS1", Function: "PF1", Filegroups: []string{"PRIMARY"}}),
		mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "PS9", Function: "elsewhere", Filegroups: []string{"fg"}}),
	))}

	result, err := atlashclrender.RenderInspected(db, "dbo", atlashclrender.Options{HCL: storageSet(c), Dialect: platform.SQLServer})

	c.Assert(err, qt.IsNil)
	document := string(result.Data)
	c.Assert(document, qt.Contains, "partition_function \"PF1\" {\n  input = sql(\"int\")\n  values = [\"100\", \"200\", \"300\"]\n}")
	c.Assert(document, qt.Contains, "partition_function \"PF2\" {\n  input = sql(\"int\")\n  range = \"RIGHT\"\n  values = [\"'a'\"]\n}")
	c.Assert(document, qt.Contains,
		"partition_scheme \"PS1\" {\n  partition = partition_function.PF1\n  filegroups = [\"PRIMARY\", \"PRIMARY\", \"PRIMARY\", \"PRIMARY\"]\n}")
	c.Assert(document, qt.Contains, "partition_scheme \"PS9\" {\n  partition = partition_function.elsewhere\n  filegroups = [\"fg\"]\n}")
}

// Reading back what the writer wrote declares the objects it was handed, the
// expanded scheme and the canonical input type included.
func TestHCLRoundTrip_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
		mssqlstorage.DeclaredFunction(mssqlstorage.DesiredFunction{Name: "pf", Input: "datetime2", Range: "RIGHT", Values: []string{"'2024-01-01'", "N'x'"}}),
		mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg_a", "fg_b", "PRIMARY"}}),
	))}
	rendered := must.Must(atlashclrender.RenderInspected(db, "dbo", atlashclrender.Options{HCL: storageSet(c), Dialect: platform.SQLServer}))

	back, err := parse(c, string(rendered.Data))

	c.Assert(err, qt.IsNil)
	c.Assert(declaredValues(c, back), qt.ContentEquals, []schemaext.Value{
		&mssqlstorage.DesiredFunction{Name: "pf", Input: "datetime2(7)", Range: "RIGHT", Values: []string{"'2024-01-01'", "N'x'"}},
		&mssqlstorage.DesiredScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg_a", "fg_b", "PRIMARY"}},
	})
}

// A document claims every partition function and scheme of the database, so
// one without a block describes a database without one, and claims nothing
// about filegroups, which the format has no block for.
func TestHCLCoverage_HappyPath(t *testing.T) {
	c := qt.New(t)
	coverage, err := mssqlstorage.HCL().Coverage(hclext.CoverageRequest{})
	c.Assert(err, qt.IsNil)

	kinds := make([]schemaext.Kind, 0)
	for _, record := range coverage.KindRecords() {
		kinds = append(kinds, record.Model.Kind)
	}

	c.Assert(kinds, qt.ContentEquals, []schemaext.Kind{mssqlstorage.FunctionKind, mssqlstorage.SchemeKind})
	c.Assert(coverage.Lookup(mssqlstorage.FunctionKind, mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf")).State, qt.Equals, schemaext.Complete)
}
