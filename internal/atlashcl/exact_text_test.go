package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

// The two spellings of one letter. They look the same and are different names
// to a database. They are written as escapes because an editor may write one
// as the other.
const (
	composed   = "\u00e9"
	decomposed = "e\u0301"
)

// exactDocument holds a letter in every place a document can hold text, as
// @. In the bare identifiers and in the heredocs the letter stands for itself.
const exactDocument = `variable "suffix" {
  type    = string
  default = "s@"
}
variable "columns" {
  type    = list(string)
  default = ["d@", "e@"]
}
locals {
  local@ = "l@"
}
schema "app@" {
  comment = "schema @"
}
enum "mood@" {
  schema = schema.app@
  values = ["sad@", "glad@"]
}
table "users@" {
  schema  = schema["app@"]
  comment = "table @ ${var.suffix} ${local.local@}"
  column "id@" {
    type = int
  }
  column "mood" {
    type    = enum.app@.mood@
    default = "sad@"
  }
  column "note@" {
    type    = text
    null    = true
    default = sql("'@'::text")
    comment = <<-TEXT
      first @
        second @
    TEXT
  }
  dynamic "column" {
    for_each = var.columns
    labels   = [column.value]
    content {
      type    = text
      comment = "column ${column.value} @"
    }
  }
  primary_key "key@" {
    columns = [column.id@]
  }
  index "index@" {
    columns = [column["note@"]]
    where   = "note@ <> '@'"
    comment = "index @"
  }
  index "expression@" {
    on {
      expr = "lower(note@)"
    }
  }
  check "check@" {
    expr = "note@ <> '@'"
  }
}
table "posts" {
  schema = schema.app@
  column "user@" {
    type = int
  }
  foreign_key "fk@" {
    columns     = [column.user@]
    ref_columns = [table.app@.users@.column.id@]
  }
}
view "view@" {
  schema = schema.app@
  as     = <<-SQL
    SELECT '@' AS a,
      note@
    FROM app@.users@
  SQL
}
function "function@" {
  schema = schema.app@
  lang   = SQL
  return_table = {
    a@   = integer
    "b@" = text
  }
  set = {
    search_path = "app@"
  }
  as = <<SQL
SELECT '@'
SQL
}
sequence "sequence@" {
  schema = schema.app@
  start  = 5
}
domain "domain@" {
  schema = schema.app@
  type   = text
  check  = "VALUE <> '@'"
}
role "role@" {
}
permission {
  to         = role.role@
  for        = table.app@.users@
  privileges = [SELECT]
  columns    = ["note@"]
}
policy "policy@" {
  on    = table.app@.users@
  using = "note@ = '@'"
}
trigger "trigger@" {
  on = table.app@.users@
  before {
    insert = true
  }
  for = ROW
  as  = "BEGIN RETURN NEW; END; -- @"
}
`

// TestParse_KeepsTheCharactersOfADocument reads one document with each
// spelling of the letter. The spelling is the only difference between the two
// schemas, in every name, expression and body. Reading what the second one
// renders as gives it again, so a file written from a database and applied to
// it plans nothing.
func TestParse_KeepsTheCharactersOfADocument(t *testing.T) {
	c := qt.New(t)
	expected := parseNamed(c, strings.ReplaceAll(exactDocument, "@", composed))
	c.Assert(expected, qt.Not(qt.Contains), decomposed)

	exact := parseNamed(c, strings.ReplaceAll(exactDocument, "@", decomposed))

	c.Assert(exact, qt.Equals, strings.ReplaceAll(expected, composed, decomposed))
	c.Assert(parseNamed(c, exact), qt.Equals, exact)
}

// TestParse_KeepsText_HappyPath reads one comment per way to write a letter
// that Unicode NFC would replace.
func TestParse_KeepsText_HappyPath(t *testing.T) {
	const evaluated = `variable "tail" {
  type    = string
  default = "none"
}
schema "app" {
  comment = %
}
`
	tests := []struct {
		name  string
		value string
		vars  []string
		want  string
	}{
		{name: "a letter and an accent", value: `"cafe` + "\u0301" + `"`, want: "cafe\u0301"},
		{name: "an escaped accent", value: `"cafe\u0301"`, want: "cafe\u0301"},
		{name: "a long escape", value: `"cafe\U00000301"`, want: "cafe\u0301"},
		{name: "a letter that stands for another", value: "\"\u212b\u2126\"", want: "\u212b\u2126"},
		{name: "accents in another order", value: "\"a\u0301\u0323\"", want: "a\u0301\u0323"},
		{name: "separate Hangul letters", value: "\"\u1112\u1161\u11ab\"", want: "\u1112\u1161\u11ab"},
		{name: "the character that marks an escape", value: "\"a\ufdd0b\ufdd0000041\"", want: "a\ufdd0b\ufdd0000041"},
		{name: "quotes, a backslash and a template sign", value: "\"e\u0301 \\\"x\\\" \\\\ $${y}\"", want: "e\u0301 \"x\" \\ ${y}"},
		{name: "a backslash in a heredoc", value: "<<T\ne\u0301 \\n\nT", want: "e\u0301 \\n\n"},
		{name: "an indented heredoc", value: "<<-T\n    e\u0301\n\n      \u212b\n  T", want: "e\u0301\n\n  \u212b\n"},
		{name: "a template that takes out space", value: "\"e\u0301 ${~ var.tail ~} \u212b\"", vars: []string{"tail=\u212b"}, want: "e\u0301\u212b\u212b"},
		{name: "an accent after a value", value: "\"${var.tail}\u0301\"", vars: []string{"tail=e"}, want: "e\u0301"},
		{name: "a value of --var", value: "var.tail", vars: []string{"tail=e\u0301"}, want: "e\u0301"},
		{name: "a condition", value: "var.tail == \"e\u0301\" ? \"e\u0301\" : \"no\"", vars: []string{"tail=e\u0301"}, want: "e\u0301"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(c.Context(),
				[]byte(strings.Replace(evaluated, "%", test.value, 1)), "schema.hcl",
				atlashcl.Options{Dialect: "postgres", HCL: builtintest.Runtime().HCL(), Vars: test.vars})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas, qt.HasLen, 1)
			c.Assert(db.Schemas[0].Comment, qt.Equals, test.want)
		})
	}
}

// A variable keeps its text on every way a value reaches it: flag text, plain
// text, a value of a data source, and a value of the project environment. An
// accent at its start does not join the letter the template writes before it.
func TestParse_VariablesKeepTheirText(t *testing.T) {
	const value = "\u0301x\ufdd0"
	document := []byte(`variable "v" {
  type = string
}
schema "app" {
  comment = "e${var.v}"
}
`)
	tests := []struct {
		name string
		opts atlashcl.Options
	}{
		{name: "flag text", opts: atlashcl.Options{Vars: []string{"v=" + value}}},
		{name: "plain text", opts: atlashcl.Options{VarTexts: map[string]string{"v": value}}},
		{name: "a data source", opts: atlashcl.Options{VarValues: map[string]cty.Value{"v": cty.StringVal(value)}}},
		{name: "the environment", opts: atlashcl.Options{ProjectVars: map[string]cty.Value{"v": cty.StringVal(value)}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := test.opts
			opts.Dialect, opts.HCL = "postgres", builtintest.Runtime().HCL()

			db, err := atlashcl.ParseWithOptions(c.Context(), document, "schema.hcl", opts)

			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas[0].Comment, qt.Equals, "e"+value)
		})
	}
}

// TestParse_FunctionsReadText_HappyPath gives functions a text that Unicode
// NFC would change. One that moves the text keeps its characters. One that
// counts, cuts or encodes them reads the text, and returns it in NFC.
func TestParse_FunctionsReadText_HappyPath(t *testing.T) {
	const document = `variable "name" {
  type = string
}
schema "app" {
  comment = "${%}"
}
`
	tests := []struct {
		call string
		want string
	}{
		{call: `length(split("", var.name))`, want: "4"},
		{call: `substr(var.name, 0, 4)`, want: "caf\u00e9"},
		{call: `urlescape(var.name)`, want: "caf%C3%A9"},
		{call: `join("-", [var.name, "e` + "\u0301" + `"])`, want: "cafe\u0301-e\u0301"},
		{call: `format("%s_items", var.name)`, want: "cafe\u0301_items"},
		{call: `yamlencode({ (var.name) = var.name })`, want: "\"cafe\u0301\": \"cafe\u0301\"\n"},
		{call: `upper(var.name)`, want: "CAFE\u0301"},
		{call: `join("", toset([var.name, var.name]))`, want: "cafe\u0301"},
		{call: `join("", keys({ (var.name) = 1 }))`, want: "cafe\u0301"},
		{call: `merge({ (var.name) = "a" }, { (var.name) = "b" })[var.name]`, want: "b"},
		{call: `try(var.missing, var.name)`, want: "cafe\u0301"},
		{call: `print(var.name)`, want: "cafe\u0301"},
	}
	for _, test := range tests {
		t.Run(test.call, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(c.Context(),
				[]byte(strings.Replace(document, "%", test.call, 1)), "schema.hcl",
				atlashcl.Options{Dialect: "postgres", HCL: builtintest.Runtime().HCL(), Vars: []string{"name=cafe\u0301"}})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas, qt.HasLen, 1)
			c.Assert(db.Schemas[0].Comment, qt.Equals, test.want)
		})
	}
}
