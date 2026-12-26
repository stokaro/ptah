package atlashcl_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// parseNamed reads source for PostgreSQL with the values vars give its
// variables.
func parseNamed(c *qt.C, source string, vars ...string) string {
	c.Helper()
	owners := builtintest.Runtime().HCL()
	db, err := atlashcl.ParseWithOptions(c.Context(), []byte(source), "schema.hcl", atlashcl.Options{
		Dialect: "postgres", HCL: owners, Vars: vars,
	})
	c.Assert(err, qt.IsNil, qt.Commentf("%s", source))
	rendered, err := atlashclrender.Render(db, atlashclrender.Options{Dialect: "postgres", HCL: owners})
	c.Assert(err, qt.IsNil)
	return string(rendered.Data)
}

// TestParse_SchemaNameAttribute_HappyPath reads one document twice for each
// place a schema block's label can stand: labeled `tenant` with the name `acme`,
// and labeled `acme` with no name. The two declare one schema, so the
// document written back is the same. A place that keeps the label puts the
// object, or the reference to it, in a schema called tenant, and an apply
// then drops the object of the real one.
func TestParse_SchemaNameAttribute_HappyPath(t *testing.T) {
	const users = `table "users" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
  column "org" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`
	tests := []struct {
		name string
		body string
	}{
		{name: "a table's schema attribute", body: users},
		{name: "a table's schema attribute by index", body: `table "users" {
  schema = schema["%[1]s"]
  column "id" {
    type = int
  }
}
`},
		{name: "a table's schema label", body: `table "%[1]s" "users" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
}
`},
		{name: "a table's qualifier", body: `table "users" {
  schema    = schema.%[1]s
  qualifier = "%[1]s"
  column "id" {
    type = int
  }
}
`},
		{name: "a foreign key", body: users + `table "posts" {
  schema = schema.%[1]s
  column "user_id" {
    type = int
  }
  foreign_key "fk" {
    columns     = [column.user_id]
    ref_columns = [table.%[1]s.users.column.id]
  }
}
`},
		{name: "an enum and the column of its type", body: `enum "mood" {
  schema = schema.%[1]s
  values = ["ok"]
}
table "users" {
  schema = schema.%[1]s
  column "mood" {
    type = enum.%[1]s.mood
  }
}
`},
		{name: "an enum's schema label", body: `enum "%[1]s" "mood" {
  values = ["ok"]
}
`},
		{name: "a view and what it depends on", body: users + `view "%[1]s" "names" {
  as         = "SELECT id FROM users"
  depends_on = [table.%[1]s.users]
}
`},
		{name: "a function and the trigger that runs it", body: users + `function "%[1]s" "touch" {
  lang   = "plpgsql"
  return = "trigger"
  as     = "BEGIN RETURN NEW; END"
}
trigger "touched" {
  on = table.%[1]s.users
  before {
    update = true
  }
  foreach = "ROW"
  execute {
    function = function.%[1]s.touch
  }
}
`},
		{name: "a sequence and the column that owns it", body: users + `sequence "ids" {
  schema   = schema.%[1]s
  owned_by = table.%[1]s.users.column.id
}
`},
		{name: "a domain, a composite and a range", body: `domain "email" {
  schema = schema.%[1]s
  type   = text
}
composite "pair" {
  schema = schema.%[1]s
  field "a" {
    type = domain.%[1]s.email
  }
}
range "%[1]s" "span" {
  subtype = int4
}
`},
		{name: "the targets of grants", body: users + `role "app" {}
sequence "ids" {
  schema = schema.%[1]s
}
permission {
  for        = schema.%[1]s
  to         = role.app
  privileges = [USAGE]
}
permission {
  for        = table.%[1]s.users
  to         = role.app
  privileges = [SELECT]
}
permission {
  for        = sequence.%[1]s.ids
  to         = role.app
  privileges = [USAGE]
}
`},
		{name: "a policy's table", body: users + `policy "own" {
  on    = table.%[1]s.users
  for   = ALL
  to    = ["PUBLIC"]
  using = "true"
}
`},
		{name: "a publication's tables", body: users + `publication "changes" {
  tables = [table.%[1]s.users]
}
`},
		{name: "a default privilege", body: `role "owner" {}
role "app" {}
default_privilege {
  for_role    = role.owner
  schema      = schema.%[1]s
  object_type = "TABLES"
  to          = role.app
  privileges  = ["SELECT"]
}
`},
		{name: "an extension", body: `extension "pgcrypto" {
  schema = schema.%[1]s
}
`},
		{name: "managed rows", body: users + `data {
  table = table.%[1]s.users
  keys  = ["id"]
  file  = "users.yaml"
}
`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			named := parseNamed(c, "variable \"tenant\" {\n  type = string\n}\nschema \"tenant\" {\n  name = var.tenant\n}\n"+
				fmt.Sprintf(test.body, "tenant"), "tenant=acme")

			c.Assert(named, qt.Contains, "acme")
			c.Assert(named, qt.Equals, parseNamed(c, "schema \"acme\" {}\n"+fmt.Sprintf(test.body, "acme")))
		})
	}
}

// TestParse_SchemaNameAttribute_StringNamesTheSchemaItself pins the spelling
// that is no reference: a string names a schema, not the label of a block.
func TestParse_SchemaNameAttribute_StringNamesTheSchemaItself(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(c.Context(), []byte(`schema "a" {
  name = "b"
}
schema "b" {
  name = "c"
}
table "by_reference" {
  schema = schema.b
  column "id" {
    type = int
  }
}
table "by_name" {
  schema = "b"
  column "id" {
    type = int
  }
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	placed := make(map[string]string)
	for _, table := range db.Tables {
		placed[table.Name] = table.Schema
	}
	c.Assert(placed, qt.DeepEquals, map[string]string{"by_reference": "c", "by_name": "b"})
}

// TestParse_SchemaNameAttribute_GeneratedBlocks reads the names of the schema
// blocks a dynamic block generates.
func TestParse_SchemaNameAttribute_GeneratedBlocks(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(c.Context(), []byte(`dynamic "schema" {
  for_each = ["one", "two"]
  labels   = [schema.value]
  content {
    name = "tenant_${schema.value}"
  }
}
table "users" {
  schema = schema.two
  column "id" {
    type = int
  }
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.HasLen, 2)
	c.Assert(db.Tables[0].Schema, qt.Equals, "tenant_two")
}

// TestParse_SchemaNameAttribute_FailurePath refuses a name that names nothing
// and a label that stands for two schemas: read past either, the objects of
// the block would be placed where the document does not say.
func TestParse_SchemaNameAttribute_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		wantErr string
	}{
		{name: "a number", source: "schema \"tenant\" {\n  name = 42\n}\n",
			wantErr: `.*schema attribute "name" must be a string.*`},
		{name: "null", source: "schema \"tenant\" {\n  name = null\n}\n",
			wantErr: `.*schema attribute "name" must be a string.*`},
		{name: "an empty string", source: "schema \"tenant\" {\n  name = \"\"\n}\n",
			wantErr: `.*schema "tenant" has an empty name.*`},
		{name: "one label, two names", source: "schema \"tenant\" {\n  name = \"a\"\n}\nschema \"tenant\" {\n  name = \"b\"\n}\n",
			wantErr: `.*schema blocks labeled "tenant" declare two names: "a" at schema.hcl:1 and "b" at schema.hcl:4`},
		{name: "a label of another schema than the attribute", source: `schema "tenant" {
  name = "acme"
}
schema "other" {}
table "other" "users" {
  schema = schema.tenant
}
`, wantErr: `.*table "users" schema label conflicts with schema attribute "acme".*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(c.Context(), []byte(test.source), "schema.hcl")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}
