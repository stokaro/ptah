package generate_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
)

// groupedTupleSchema is an HCL document whose ClickHouse table holds the
// column c with the default given. An HCL document never meets the SQL
// parser, which refuses a tuple in a group of its own in a SQL file.
func groupedTupleSchema(c *qt.C, defaultExpr string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.hcl")
	content := `schema "app" {
}

table "events" {
  schema = schema.app
  column "id" {
    type = sql("UInt64")
  }
  column "c" {
    type = sql("Tuple(UInt8, UInt8)")
    default = sql("` + defaultExpr + `")
  }
  primary_key {
    columns = [column.id]
  }
}
`
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// A tuple and a call that holds the tuple render as written.
func TestGenerateCommand_GroupedTupleDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name, defaultExpr, want string
	}{
		{name: "a tuple", defaultExpr: "(1, 2)", want: "`c` Tuple(UInt8, UInt8) DEFAULT (1, 2)"},
		{name: "a call that holds the tuple", defaultExpr: "tuple((1, 2))", want: "`c` Tuple(UInt8, UInt8) DEFAULT tuple((1, 2))"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			stdout, stderr, err := renderFixture(c, "--schema-file", groupedTupleSchema(c, row.defaultExpr), "--dialect", "clickhouse")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, row.want)
		})
	}
}

// A default that writes a tuple in a group of its own is refused before any
// statement is written, in the words a plan refuses it with: ClickHouse 24.10
// stores ((1, 2)) as tuple((1, 2)) and 26.3 and 26.11 store (1, 2).
func TestGenerateCommand_GroupedTupleDefault_FailurePath(t *testing.T) {
	c := qt.New(t)

	stdout, _, err := renderFixture(c, "--schema-file", groupedTupleSchema(c, "((1, 2))"), "--dialect", "clickhouse")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta("error rendering clickhouse schema: invalid feature value: column events.c DEFAULT ((1, 2)) "+
		"writes the tuple (1, 2) in a group of its own: write (1, 2) for the tuple, or tuple((1, 2)) for a tuple that holds it; ")+
		"ClickHouse 24\\.10 reads .*")
	c.Assert(stdout, qt.Equals, "")
}
