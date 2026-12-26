package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

// A column type written with Atlas's sql() escape hatch reduces to its SQL text
// -- issue #1106 -- but the reduction must not erase the fact that the hatch was
// used, because writing the type back bare is not a spelling Atlas accepts.
//
// Measured on the pinned Atlas community binary v1.3.0:
//
//	type = sql("USER_DEFINED")  -> plans CREATE TABLE `t` (`c` USER_DEFINED NULL), exit 0
//	type = USER_DEFINED         -> Error: Unknown column.type; There is no type
//	                               named "USER_DEFINED", exit 1
//
// So Type carries the SQL and TypeRawSQL carries the spelling obligation.
//
// With TypeRawSQL removed from the parser, the first row below fails on
// TypeRawSQL being false while Type stays correct -- the exact split that made
// issue #1138 look like a rendering bug rather than a parsing one.
func TestParseMarksSQLRawExpressionColumnTypes(t *testing.T) {
	tests := []struct {
		name       string
		hcl        string
		wantType   string
		wantRawSQL bool
	}{
		{
			name: "sql call around a type the dialect does not model",
			hcl: `
table "t" {
  column "c" { type = sql("USER_DEFINED") }
}
`,
			wantType:   "USER_DEFINED",
			wantRawSQL: true,
		},
		{
			// The argument's case is carried through untouched. The community
			// binary preserves it too: sql("user_defined") plans
			// `c user_defined` and inspects back as sql("user_defined").
			name: "sql call keeps the argument's case",
			hcl: `
table "t" {
  column "c" { type = sql("user_defined") }
}
`,
			wantType:   "user_defined",
			wantRawSQL: true,
		},
		{
			name: "sql call around a type the dialect does model",
			hcl: `
table "t" {
  column "c" { type = sql("varchar(10)") }
}
`,
			wantType:   "varchar(10)",
			wantRawSQL: true,
		},
		{
			// Negative control: the ordinary spelling must not acquire the
			// marker, or every rendered type becomes a sql() call.
			name: "bare type keyword",
			hcl: `
table "t" {
  column "c" { type = text }
}
`,
			wantType:   "text",
			wantRawSQL: false,
		},
		{
			// Negative control: a parameterized type is a call expression to
			// HCL, so a marker keyed on "is a function call" rather than on the
			// function's NAME would fire here.
			name: "parameterized type keyword",
			hcl: `
table "t" {
  column "c" { type = varchar(10) }
}
`,
			wantType:   "varchar(10)",
			wantRawSQL: false,
		},
		{
			// Negative control: a quoted type is already a string, so nothing
			// is reduced and nothing is marked.
			name: "quoted type",
			hcl: `
table "t" {
  column "c" { type = "USER_DEFINED" }
}
`,
			wantType:   "USER_DEFINED",
			wantRawSQL: false,
		},
		{
			// Negative control: an enum reference is resolved to the enum name,
			// which is not the sql() argument and must not be written back
			// through the hatch.
			name: "enum reference",
			hcl: `
enum "status" {
  values = ["a"]
}
table "t" {
  column "c" { type = enum.status }
}
`,
			wantType:   "status",
			wantRawSQL: false,
		},
		{
			// PostgreSQL reads "money" without a schema as its own type, so the
			// reference takes the schema the enum's block states.
			name: "reference to an enum named as a built-in type",
			hcl: `
table "t" {
  column "c" { type = enum.money }
}
enum "money" {
  schema = schema.app
  values = ["a"]
}
`,
			wantType:   "app.money",
			wantRawSQL: false,
		},
		{
			name: "qualified enum reference selects its schema",
			hcl: `
enum "app" "money" { values = ["a"] }
table "t" {
  column "c" { type = enum.app.money }
}
`,
			wantType:   "app.money",
			wantRawSQL: false,
		},
		{
			// `unsigned = true` edits the type after the call is reduced, so
			// the sql() argument no longer spells what the column holds and
			// writing it back would drop the "unsigned".
			name: "unsigned rewrites the type and drops the marker",
			hcl: `
table "t" {
  column "c" {
    type     = sql("bigint")
    unsigned = true
  }
}
`,
			wantType:   "bigint unsigned",
			wantRawSQL: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.Parse(t.Context(), []byte(test.hcl), "schema.hcl")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields, qt.HasLen, 1)
			c.Assert(db.Fields[0].Type, qt.Equals, test.wantType)
			c.Assert(db.Fields[0].TypeRawSQL, qt.Equals, test.wantRawSQL)
		})
	}
}

// TestParse_EnumNamedAsABuiltInType pins how a column names an enum that is
// called as a built-in type of PostgreSQL. That server reads the bare name as
// its own type, so the reference takes the enum's schema there. An engine that
// writes the values into the column finds the enum by the name alone.
func TestParse_EnumNamedAsABuiltInType(t *testing.T) {
	const document = `
schema "app" {}
enum "interval" {
  schema = schema.app
  values = ["month", "year"]
}
table "plans" {
  schema = schema.app
  column "billing" { type = enum.interval }
}
`
	tests := []struct {
		dialect, want string
	}{
		{dialect: platform.Postgres, want: `app."interval"`},
		{dialect: platform.CockroachDB, want: `app."interval"`},
		{dialect: platform.YugabyteDB, want: `app."interval"`},
		{dialect: platform.MySQL, want: "interval"},
		{dialect: platform.MariaDB, want: "interval"},
		{dialect: platform.SQLite, want: "interval"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			database, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: test.dialect})

			c.Assert(err, qt.IsNil)
			c.Assert(database.Fields, qt.HasLen, 1)
			c.Assert(database.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

func TestParse_AmbiguousBuiltInEnumReference_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlashcl.SchemaScopedEnumsEnvVar, "1")
	const source = `
enum "app" "money" { values = ["a"] }
enum "sales" "money" { values = ["b"] }
table "t" {
  column "c" { type = enum.money }
}
`

	db, err := atlashcl.Parse(t.Context(), []byte(source), "schema.hcl")

	c.Assert(err, qt.ErrorMatches, `.*enum\.money names an enum in both "app" and "sales", specify the schema`)
	c.Assert(db, qt.IsNil)
}

// TestParse_EnumNamedLikeABuiltInAcrossFiles reads a schema label, an enum,
// and a table from separate files of one document.
func TestParse_EnumNamedLikeABuiltInAcrossFiles(t *testing.T) {
	c := qt.New(t)
	const table = `table "accounts" {
  schema = schema.tenant
  column "level" { type = enum.money }
  column "balance" { type = money }
  column "raw" { type = sql("\"money\"") }
}
`
	const types = `enum "money" {
  schema = schema.tenant
  values = ["low", "high"]
}
`
	opts := atlashcl.Options{HCL: hclext.None(), Dialect: "postgres"}
	enums, err := atlashcl.ReadSchemaNames(t.Context(), []byte(types), "types.hcl", opts)
	c.Assert(err, qt.IsNil)
	schemas, err := atlashcl.ReadSchemaNames(t.Context(), []byte(`schema "tenant" { name = "app" }`), "schema.hcl", opts)
	c.Assert(err, qt.IsNil)
	var names atlashcl.SchemaNames
	c.Assert(names.Merge(enums), qt.IsNil)
	c.Assert(names.Merge(schemas), qt.IsNil)
	opts.SchemaNames = names

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(table), "accounts.hcl", opts)

	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 3)
	c.Assert(db.Fields[0].Type, qt.Equals, "app.money")
	c.Assert(db.Fields[1].Type, qt.Equals, "money")
	c.Assert(db.Fields[2].Type, qt.Equals, `"money"`)
}
