package dbtest_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/dbtest"
)

// The step refers to the block, and the block is read with the file.
func TestParseAtlasTestCases_Dataset_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "items.csv"), []byte("id\n1\n"), 0o600), qt.IsNil)
	steps := func(kind dbtest.AtlasTestKind) []dbtest.Step {
		cases, err := dbtest.ParseAtlasTestCases([]byte(`
variable "rows" {
	default = 3
}
dataset "synthetic" "items" {
	seed = 7
	table "items" {
		rows = var.rows
		column "label" {
			value = random::bool() ? upper(row.name) : random::element(["a", "b", random::uuid(), random::string(4)])
		}
	}
}
dataset "csv" "items" {
	src     = "."
	include = ["item?"]
}
test "`+string(kind)+`" "case" {
	dataset {
		use = dataset.synthetic.items
	}
	dataset {
		use = dataset.csv.items
	}
}
`), "m.test.hcl", kind, dbtest.WithAtlasTestDir(dir))
		c.Assert(err, qt.IsNil)
		return cases[0].Steps
	}

	for _, kind := range []dbtest.AtlasTestKind{dbtest.AtlasTestKindMigrate, dbtest.AtlasTestKindSchema} {
		parsed := steps(kind)
		c.Assert(parsed, qt.HasLen, 2)
		c.Assert(parsed[0].Name, qt.Equals, "dataset synthetic.items")
		c.Assert(parsed[0].Dataset.Definition, qt.IsNotNil)
		c.Assert(parsed[1].Name, qt.Equals, "dataset csv.items")
		c.Assert(parsed[1].Dataset.Definition, qt.Not(qt.Equals), parsed[0].Dataset.Definition)
	}
}

// What Ptah's loader does not do is refused with the file that is read, before a
// database exists.
func TestParseAtlasTestCases_Dataset_FailurePath(t *testing.T) {
	table := func(body string) string {
		return "dataset \"synthetic\" \"d\" {\n table \"items\" {\n" + body + "\n }\n}"
	}
	value := func(expression string) string {
		return table("rows = 1\n column \"a\" {\n value = " + expression + "\n }")
	}
	tests := []struct{ name, blocks, step, want string }{
		{"a snapshot export", `dataset "rds_snapshot" "d" { src = "s3://bucket/export" }`, "", `m.test.hcl:1: unsupported dataset kind "rds_snapshot": want "csv" or "synthetic"`},
		{"one label", `dataset "csv" { src = "f" }`, "", `.*needs two labels, its kind and its name.*`},
		{"a dataset declared twice", table("rows = 1") + "\n" + table("rows = 1"), "", `.*dataset synthetic.d is declared twice`},
		{"a sampler", "dataset \"csv\" \"d\" {\n src = \"f\"\n sampler = sampler.head.small\n}", "", `.*Ptah does not apply .sampler. of an Atlas dataset.*manifest.*`},
		{"masks", "dataset \"csv\" \"d\" {\n src = \"f\"\n masks = [mask.pii]\n}", "", `.*Ptah does not apply .masks. of an Atlas dataset.*`},
		{"a top-level sampler", `sampler "head" "s" { rows = 1 }`, "", `.*unsupported block "sampler".*`},
		{"an object store", `dataset "csv" "d" { src = "s3://bucket/dir" }`, "", `.*src must be a local directory`},
		{"no source", `dataset "csv" "d" {}`, "", `.*requires src`},
		{"no directory to read from", `dataset "csv" "d" { src = "f" }`, "", `.*this reader was given no directory to read from.*`},
		{"no table", `dataset "synthetic" "d" {}`, "", `.*a synthetic dataset needs at least one .table. block`},
		{"a source on generated rows", "dataset \"synthetic\" \"d\" {\n src = \"f\"\n}", "", `.*.dataset. does not take \[src\].*`},
		{"a production size", table("rows = 1\n total = 100"), "", `.*does not scale it to .total. rows; remove the attribute, and set the limits for the rows you load`},
		{"no rows", table(""), "", `.*.table. requires rows`},
		{"a fraction of a row", table("rows = 1.5"), "", `.*rows must be a whole number`},
		{"too many rows", table("rows = 1000001"), "", `.*rows must be between 1 and 1000000`},
		{"a batch of nothing", "dataset \"synthetic\" \"d\" {\n batch = 0\n table \"t\" {\n rows = 1\n }\n}", "", `.*batch must be at least 1`},
		{"a column without a value", table("rows = 1\n column \"a\" {}"), "", `.*.column. requires value`},
		{"an unknown function", value("random::word()"), "", `(?s).*value: .*no function named "word" in namespace random::.*`},
		{"a wrong argument", value(`random::int("x", 2)`), "", `(?s).*value: .*number.*`},
		{"bounds the wrong way round", value(`random::int(2, 1)`), "", `(?s).*value: .*min must not be above max.*`},
		{"a time that is not one", value(`random::time("soon", "2026-01-01")`), "", `(?s).*value: .*want a date, a date and time, or an RFC 3339 time.*`},
		{"an empty list", value(`random::element([])`), "", `(?s).*value: .*the list is empty.*`},
		{"the whole row", value("row"), "", `.*value reads .row. as row.index or row.<column>`},
		{"a case's name", value("self.name"), "", `(?s).*value: .*self.*`},
		{"an unknown dataset", "", "dataset {\n use = dataset.csv.none\n}", `.*no .dataset "csv" "none". block is declared in this file`},
		{"a use that is not a reference", "", "dataset {\n use = \"csv\"\n}", `.*use must name a block of this file as dataset.<kind>.<name>`},
		{"no use", "", "dataset {}", `.*.dataset. requires use`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases, err := dbtest.ParseAtlasTestCases(
				[]byte(tt.blocks+"\ntest \"migrate\" \"case\" {\n log {\n message = \"m\"\n }\n"+tt.step+"\n}\n"),
				"m.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(cases, qt.IsNil)
		})
	}
}

// The src of a csv dataset is held to the rule of file(): it names a directory
// inside the one that holds the test file.
func TestParseAtlasTestCases_DatasetSource_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.MkdirAll(filepath.Join(dir, "data", "v1"), 0o700), qt.IsNil)
	for _, source := range []string{".", "data", "./data/v1", "data/../data/v1", "file://data", "FILE://data/v1"} {
		t.Run(source, func(t *testing.T) {
			c := qt.New(t)
			_, err := dbtest.ParseAtlasTestCases([]byte(csvDataset(source)), "m.test.hcl", dbtest.AtlasTestKindMigrate, dbtest.WithAtlasTestDir(dir))
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestParseAtlasTestCases_DatasetSource_FailurePath(t *testing.T) {
	c := qt.New(t)
	parent := c.TempDir()
	dir := filepath.Join(parent, "tests")
	for _, name := range []string{dir, filepath.Join(parent, "outside"), filepath.Join(dir, "data")} {
		c.Assert(os.MkdirAll(name, 0o700), qt.IsNil)
	}
	c.Assert(os.Symlink(filepath.Join("..", "outside"), filepath.Join(dir, "linked")), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "data.csv"), nil, 0o600), qt.IsNil)
	tests := []struct{ name, source, want string }{
		{"a parent", "../outside", `m.test.hcl:2: src: .*escapes from parent.*; a test file reads only inside the directory that holds it`},
		{"a parent behind a directory", "data/../../outside", `.*escapes from parent.*`},
		{"an absolute path", filepath.ToSlash(filepath.Join(parent, "outside")), `.*escapes from parent.*`},
		{"an absolute path inside the directory", filepath.ToSlash(filepath.Join(dir, "data")), `.*escapes from parent.*`},
		{"a file URL with an absolute path", "file:///outside", `.*escapes from parent.*`},
		{"a link that leaves the directory", "linked", `.*escapes from parent.*`},
		{"a file", "data.csv", `m.test.hcl:2: src: .*data.csv.*; a test file reads only inside the directory that holds it`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases, err := dbtest.ParseAtlasTestCases([]byte(csvDataset(tt.source)), "m.test.hcl", dbtest.AtlasTestKindMigrate, dbtest.WithAtlasTestDir(dir))
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(cases, qt.IsNil)
		})
	}
}

// runWithoutFixtures runs a file whose csv dataset reads a directory that is not
// there, against a server that is not there either.
func runWithoutFixtures(c *qt.C, skip bool) error {
	c.Helper()
	cases, err := dbtest.ParseAtlasTestCases([]byte(`dataset "csv" "d" {
 src = "gone"
}
test "migrate" "loads it" {
 skip = `+strconv.FormatBool(skip)+`
 dataset {
  use = dataset.csv.d
 }
}
test "migrate" "does not" {
 exec {
  sql = "SELECT 1"
 }
}
`), "m.test.hcl", dbtest.AtlasTestKindMigrate, dbtest.WithAtlasTestDir(c.TempDir()))
	c.Assert(err, qt.IsNil)
	_, err = dbtest.RunMigrationTest(c.Context(), dbtest.Options{
		Runtime: selectedRuntime(c), Cases: cases, DBURL: "postgres://localhost:1/app?sslmode=disable",
	})
	return err
}

// A directory that is not there stops the run of a case that loads it, before the
// first case. A case that is skipped needs none.
func TestRunMigrationTest_AMissingDatasetDirectory_FailurePath(t *testing.T) {
	c := qt.New(t)
	err := runWithoutFixtures(c, false)
	c.Assert(err, qt.ErrorIs, dbtest.ErrDatasetRefused)
	c.Assert(err, qt.ErrorMatches, `.*test case "loads it", step 1: dataset.csv.d \(m.test.hcl\): m.test.hcl:2: src: .*gone.*; `+
		`a test file reads only inside the directory that holds it`)
}

func TestRunMigrationTest_AMissingDatasetDirectoryNobodyNeeds(t *testing.T) {
	c := qt.New(t)
	err := runWithoutFixtures(c, true)
	c.Assert(err, qt.Not(qt.ErrorIs), dbtest.ErrDatasetRefused)
	c.Assert(err, qt.ErrorMatches, "(?s)connect to test database: .*")
}

// csvDataset is a test file with a csv dataset that reads source.
func csvDataset(source string) string {
	return "dataset \"csv\" \"d\" {\n src = " + strconv.Quote(source) + "\n}\ntest \"migrate\" \"case\" {\n log {\n message = \"m\"\n }\n}\n"
}

// A dataset loads into PostgreSQL. Another test database refuses the run before
// the first case.
func TestRunMigrationTest_AtlasDatasetNeedsPostgreSQL_FailurePath(t *testing.T) {
	c := qt.New(t)
	cases, err := dbtest.ParseAtlasTestCases([]byte(`
dataset "synthetic" "items" {
	table "items" {
		rows = 1
	}
}
test "migrate" "case" {
	dataset {
		use = dataset.synthetic.items
	}
}
`), "m.test.hcl", dbtest.AtlasTestKindMigrate)
	c.Assert(err, qt.IsNil)

	report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), Cases: cases})

	c.Assert(err, qt.ErrorIs, dbtest.ErrDatasetRefused)
	c.Assert(report, qt.IsNil)
}

func TestParseAtlasTestCases_DatasetInAPlanCase_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := dbtest.ParseAtlasTestCases([]byte("test \"plan\" \"case\" {\n dataset {\n use = dataset.csv.d\n }\n}\n"),
		"m.test.hcl", dbtest.AtlasTestKindPlan)
	c.Assert(err, qt.ErrorMatches, `.*step "dataset" belongs to a .test "schema". or .test "migrate". case, not .test "plan".`)
}
