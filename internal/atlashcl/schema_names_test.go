package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

// tenantDocument is the shape Atlas documents for running one file against
// several schemas: the label `tenant` is the handle, and `name` the schema
// (stokaro/ptah#7649). Every object refers to the schema, and to the table, by
// the label.
const tenantDocument = `variable "tenant" {
  type = string
}
schema "tenant" {
  name = var.tenant
}
enum "mood" {
  schema = schema.tenant
  values = ["a", "b"]
}
table "tenant" "users" {
  schema = schema.tenant
  column "id" { type = int }
  column "m" { type = enum.tenant.mood }
  primary_key { columns = [column.id] }
}
table "pets" {
  schema = schema.tenant
  column "owner" { type = int }
  foreign_key "fk_owner" {
    columns     = [column.owner]
    ref_columns = [table.tenant.users.column.id]
  }
}
sequence "s" {
  schema   = schema.tenant
  owned_by = table.tenant.users.column.id
}
view "v" {
  schema     = schema.tenant
  as         = "SELECT 1"
  depends_on = [table.tenant.users]
}
function "f" {
  schema = schema.tenant
  lang   = PLpgSQL
  return = trigger
  as     = "BEGIN RETURN NEW; END;"
}
trigger "t" {
  on = table.tenant.users
  after { insert = true }
  execute { function = function.tenant.f }
}
role "reader" {}
permission {
  to         = role.reader
  for        = schema.tenant
  privileges = ["USAGE"]
}
permission {
  to         = role.reader
  for        = table.tenant.users
  privileges = ["SELECT"]
}
data {
  table = table.tenant.users
  keys  = ["id"]
  file  = "users.json"
}
`

func TestSchemaBlockNameResolvesEveryReference_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(tenantDocument), "schema.hcl", atlashcl.Options{
		HCL:       builtintest.Runtime().HCL(),
		VarValues: map[string]string{"tenant": "acme"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.HasLen, 1)
	c.Check(db.Schemas[0].Name, qt.Equals, "acme")
	c.Check(tableNames(db), qt.ContentEquals, []string{"acme.users", "acme.pets"})
	c.Assert(db.Enums, qt.HasLen, 1)
	c.Check(db.Enums[0].Schema, qt.Equals, "acme")
	c.Check(fieldNamed(db, "m").Type, qt.Equals, "acme.mood")
	c.Check(fieldNamed(db, "owner").Foreign, qt.Equals, "acme.users(id)")
	c.Assert(db.Sequences, qt.HasLen, 1)
	c.Check(db.Sequences[0].Schema, qt.Equals, "acme")
	c.Check(db.Sequences[0].OwnedBy, qt.Equals, "acme.users.id")
	c.Assert(db.Views, qt.HasLen, 1)
	c.Check(db.Views[0].Name, qt.Equals, "acme.v")
	c.Check(db.Views[0].DependsOn, qt.DeepEquals, []string{"acme.users"})
	c.Assert(db.Functions, qt.HasLen, 1)
	c.Check(db.Functions[0].Name, qt.Equals, "acme.f")
	c.Assert(db.Triggers, qt.HasLen, 1)
	c.Check(db.Triggers[0].Table, qt.Equals, "acme.users")
	c.Check(db.Triggers[0].ExecuteFunction, qt.Equals, "acme.f")
	c.Assert(db.Grants, qt.HasLen, 2)
	c.Check(db.Grants[0].OnSchema, qt.Equals, "acme")
	c.Check(db.Grants[1].OnTable, qt.Equals, "acme.users")
	c.Assert(db.ManagedData, qt.HasLen, 1)
	c.Check(db.ManagedData[0].Schema, qt.Equals, "acme")
	c.Check(db.ManagedData[0].Table, qt.Equals, "users")
}

// TestSchemaBlockNameSpellings_HappyPath covers the ways a document can write
// the name and the references to it.
func TestSchemaBlockNameSpellings_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		source string
	}{
		{name: "a literal name", source: `schema "tenant" { name = "acme" }
table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`},
		{name: "a local", source: `locals { t = "acme" }
schema "tenant" { name = local.t }
table "users" {
  schema = schema["tenant"]
  column "id" { type = int }
}
`},
		{name: "a template", source: `variable "n" {
  type    = string
  default = "me"
}
schema "tenant" { name = "ac${var.n}" }
table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`},
		{name: "a block the file declares after the table", source: `table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
schema "tenant" { name = "acme" }
`},
		{name: "a generated schema block", source: `dynamic "schema" {
  for_each = ["acme"]
  labels   = ["tenant"]
  content {
    name = schema.value
  }
}
table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`},
		{name: "a two-label table qualified by the label", source: `schema "tenant" { name = "acme" }
table "tenant" "users" {
  column "id" { type = int }
}
`},
		{name: "a two-label table qualified by the name", source: `schema "tenant" { name = "acme" }
table "acme" "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`},
		{name: "a qualifier attribute naming the label", source: `schema "tenant" { name = "acme" }
table "users" {
  schema    = schema.tenant
  qualifier = "tenant"
  column "id" { type = int }
}
`},
		{name: "a schema written as a string", source: `schema "tenant" { name = "acme" }
table "users" {
  schema = "acme"
  column "id" { type = int }
}
`},
		{name: "a schema written as a variable", source: `variable "t" {
  type    = string
  default = "acme"
}
schema "tenant" { name = var.t }
table "users" {
  schema = var.t
  column "id" { type = int }
}
`},
		{name: "a schema written as a template", source: `variable "t" {
  type    = string
  default = "acme"
}
table "users" {
  schema = "${var.t}"
  column "id" { type = int }
}
`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), []byte(test.source), "schema.hcl")

			c.Assert(err, qt.IsNil)
			c.Check(tableNames(db), qt.DeepEquals, []string{"acme.users"})
		})
	}
}

// TestSchemaBlockNameInATypeReference_HappyPath holds the schema of a type
// reference to the name its block gives, quoted where a bare one would not
// parse or would name another schema.
func TestSchemaBlockNameInATypeReference_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		tenant string
		want   string
	}{
		{name: "a bare name", tenant: "acme_2", want: "acme_2.mood"},
		{name: "a hyphen", tenant: "acme-1", want: `"acme-1".mood`},
		{name: "upper case", tenant: "Acme", want: `"Acme".mood`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(tenantDocument), "schema.hcl", atlashcl.Options{
				HCL:       builtintest.Runtime().HCL(),
				VarValues: map[string]string{"tenant": test.tenant},
			})

			c.Assert(err, qt.IsNil)
			c.Check(fieldNamed(db, "m").Type, qt.Equals, test.want)
		})
	}
}

// TestSchemaBlockNameInAnOwnerBlock_HappyPath covers the schema references an
// owner's block reads itself.
func TestSchemaBlockNameInAnOwnerBlock_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "tenant" { name = "acme" }
domain "d" {
  schema = schema.tenant
  type   = int
}
`), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	refs := db.FeatureObjects.Refs()
	c.Assert(refs, qt.HasLen, 1)
	c.Check(refs[0].Schema.Authored(), qt.Equals, "acme")
}

// TestSchemaBlockNameFromAnotherDocument_HappyPath covers a load of several
// documents, where a reference names a block another one declares.
func TestSchemaBlockNameFromAnotherDocument_HappyPath(t *testing.T) {
	c := qt.New(t)
	declared := atlashcl.DeclaredSchemaNames([]byte(`variable "t" { type = string }
schema "tenant" { name = var.t }
`), "schema.hcl", atlashcl.Options{VarValues: map[string]string{"t": "acme"}})

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`), "tables.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), SchemaNames: declared})

	c.Assert(declared, qt.DeepEquals, atlashcl.SchemaNames{"tenant": {"acme"}})
	c.Assert(err, qt.IsNil)
	c.Check(tableNames(db), qt.DeepEquals, []string{"acme.users"})
}

// A block the document declares itself decides over the other documents'.
func TestSchemaBlockNameOwnDocumentWins_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "tenant" { name = "acme" }
table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`), "a.hcl", atlashcl.Options{
		HCL:         builtintest.Runtime().HCL(),
		SchemaNames: atlashcl.SchemaNames{"tenant": {"beta"}},
	})

	c.Assert(err, qt.IsNil)
	c.Check(tableNames(db), qt.DeepEquals, []string{"acme.users"})
}

func TestSchemaBlockName_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		options atlashcl.Options
		wantErr string
	}{
		{
			name:    "a number",
			source:  `schema "tenant" { name = 1 }`,
			wantErr: `parse HCL schema at schema\.hcl:1,19-23: schema "tenant" attribute "name" must be a non-empty string`,
		},
		{
			name:    "an empty string",
			source:  `schema "tenant" { name = "" }`,
			wantErr: `parse HCL schema at schema\.hcl:1,19-23: schema "tenant" attribute "name" must be a non-empty string`,
		},
		{
			name:    "a missing variable value",
			source:  "variable \"t\" { type = string }\nschema \"tenant\" { name = var.t }",
			wantErr: `.*missing value for required variable "t"`,
		},
		{
			name:    "two blocks of one label naming two schemas",
			source:  "schema \"tenant\" { name = \"acme\" }\nschema \"tenant\" { name = \"beta\" }",
			wantErr: `parse HCL schema at schema\.hcl:2,1-7: schema "tenant" names "beta" here and "acme" in an earlier block of the same label`,
		},
		{
			name: "a string repeating the label of a renamed block",
			source: `schema "tenant" { name = "acme" }
table "users" {
  schema = "tenant"
}`,
			wantErr: `parse HCL schema at schema\.hcl:2,1-6: schema "tenant" is the label of a schema block named "acme"; write schema = schema\.tenant to refer to it`,
		},
		{
			name: "a two-label table that contradicts its schema attribute",
			source: `schema "tenant" { name = "acme" }
schema "other" {}
table "tenant" "users" {
  schema = schema.other
}`,
			wantErr: `parse HCL schema at schema\.hcl:3,1-6: table "users" schema label conflicts with schema attribute "other"`,
		},
		{
			name: "a label the other documents name two ways",
			source: `table "users" {
  schema = schema.tenant
}`,
			options: atlashcl.Options{SchemaNames: atlashcl.SchemaNames{"tenant": {"acme", "beta"}}},
			wantErr: `parse HCL schema schema\.hcl: schema\.tenant is ambiguous: the schema files of this load name it "acme" and "beta"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			options := test.options
			options.HCL = builtintest.Runtime().HCL()

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(test.source), "schema.hcl", options)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

func tableNames(db *schemamodel.Database) []string {
	names := make([]string, 0, len(db.Tables))
	for _, table := range db.Tables {
		names = append(names, table.QualifiedName())
	}
	return names
}

func fieldNamed(db *schemamodel.Database, name string) schemamodel.Field {
	for _, field := range db.Fields {
		if field.Name == name {
			return field
		}
	}
	return schemamodel.Field{}
}

// runSchemaDocument declares one of each object a schema qualifies, and the
// references a plan writes (stokaro/ptah#8411).
const runSchemaDocument = `schema "public" {
  comment = "standard public schema"
}
enum "mood" {
  schema = schema.public
  values = ["a", "b"]
}
domain "posint" {
  schema = schema.public
  type   = int
}
table "users" {
  schema = schema.public
  column "id" { type = int }
  column "m" { type = enum.public.mood }
  primary_key { columns = [column.id] }
}
table "pets" {
  column "owner" { type = int }
  schema = schema.public
  foreign_key "fk_owner" {
    columns     = [column.owner]
    ref_columns = [table.public.users.column.id]
  }
}
sequence "s" {
  schema   = schema.public
  owned_by = table.public.users.column.id
}
view "v" {
  schema     = schema.public
  as         = "SELECT 1"
  depends_on = [table.public.users]
}
function "f" {
  schema = schema.public
  lang   = PLpgSQL
  return = trigger
  as     = "BEGIN RETURN NEW; END;"
}
trigger "t" {
  on = table.public.users
  after { insert = true }
  execute { function = function.public.f }
}
role "reader" {}
permission {
  to         = role.reader
  for        = schema.public
  privileges = ["USAGE"]
}
permission {
  to         = role.reader
  for        = table.public.users
  privileges = ["SELECT"]
}
`

func TestRunSchemaNamesObjectsWithoutIt_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(runSchemaDocument), "schema.hcl", atlashcl.Options{
		HCL:       builtintest.Runtime().HCL(),
		Dialect:   "postgres",
		RunSchema: "public",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.HasLen, 1)
	c.Check(db.Schemas[0].Name, qt.Equals, "public")
	c.Check(tableNames(db), qt.ContentEquals, []string{"users", "pets"})
	c.Assert(db.Enums, qt.HasLen, 1)
	c.Check(db.Enums[0].Schema, qt.Equals, "")
	c.Check(fieldNamed(db, "m").Type, qt.Equals, "mood")
	c.Check(fieldNamed(db, "owner").Foreign, qt.Equals, "users(id)")
	refs := db.FeatureObjects.Refs()
	c.Assert(refs, qt.HasLen, 1)
	c.Check(refs[0].Schema.Authored(), qt.Equals, "")
	c.Assert(db.Sequences, qt.HasLen, 1)
	c.Check(db.Sequences[0].Schema, qt.Equals, "")
	c.Check(db.Sequences[0].OwnedBy, qt.Equals, "users.id")
	c.Assert(db.Views, qt.HasLen, 1)
	c.Check(db.Views[0].Name, qt.Equals, "v")
	c.Check(db.Views[0].DependsOn, qt.DeepEquals, []string{"users"})
	c.Assert(db.Functions, qt.HasLen, 1)
	c.Check(db.Functions[0].Name, qt.Equals, "f")
	c.Assert(db.Triggers, qt.HasLen, 1)
	c.Check(db.Triggers[0].Table, qt.Equals, "users")
	c.Check(db.Triggers[0].ExecuteFunction, qt.Equals, "f")
	c.Assert(db.Grants, qt.HasLen, 2)
	c.Check(db.Grants[0].OnSchema, qt.Equals, "public")
	c.Check(db.Grants[1].OnTable, qt.Equals, "users")
}

// A document's schema named otherwise is read as the run's one, and another
// schema keeps its name.
func TestRunSchemaName_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "app" {}
schema "audit" {}
table "users" {
  schema = schema.app
  column "id" { type = int }
}
table "log" {
  schema = schema.audit
  column "id" { type = int }
}
role "reader" {}
permission {
  to         = role.reader
  for        = schema.app
  privileges = ["SELECT"]
}
`), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), RunSchema: "dev", RunSchemaName: "app"})

	c.Assert(err, qt.IsNil)
	c.Check(tableNames(db), qt.ContentEquals, []string{"users", "audit.log"})
	c.Assert(db.Schemas, qt.HasLen, 2)
	c.Check(db.Schemas[0].Name, qt.Equals, "dev")
	c.Assert(db.Grants, qt.HasLen, 1)
	c.Check(db.Grants[0].OnSchema, qt.Equals, "dev")
}

// A setting a block of its own gives a table follows the table out of the
// run's schema, and attaches to it.
func TestRunSchemaTableSetting_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "public" {}
table "metrics" {
  schema = schema.public
  column "at" { type = timestamptz }
}
hypertable "metrics" {
  schema = schema.public
  column = "at"
}
`), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: "timescaledb", RunSchema: "public"})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Check(db.Tables[0].Schema, qt.Equals, "")
	c.Check(db.Tables[0].Facets.Len(), qt.Equals, 1)
}
