package schemafile_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

const (
	namedSchemaFile = `variable "tenant" {
  type    = string
  default = "none"
}
schema "tenant" {
  name = var.tenant
}
`
	usersOfTenantFile = `table "users" {
  schema = schema.tenant
  column "id" {
    type = int
  }
}
`
)

func namedSchemaOptions(vars ...string) schemafile.Options {
	return schemafile.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres", Vars: vars}
}

// TestLoadSources_SchemaNamedInAnotherFile_HappyPath reads a table whose
// `schema` names a block of another file. Each file is parsed on its own, and a
// table that keeps the label would be created in a schema called tenant. The
// file that names the schema sorts after the table's, so no reading order
// makes the name known by luck.
func TestLoadSources_SchemaNamedInAnotherFile_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		opts       schemafile.Options
		sources    func(dir string) []schemafile.Source
		wantSchema string
	}{
		{
			name: "a schema directory",
			opts: namedSchemaOptions("tenant=acme"),
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{{URL: dir}}
			},
			wantSchema: "acme",
		},
		{
			name: "two files of one load",
			opts: namedSchemaOptions("tenant=acme"),
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{{URL: filepath.Join(dir, "a_users.hcl")}, {URL: filepath.Join(dir, "b_schema.hcl")}}
			},
			wantSchema: "acme",
		},
		{
			name: "a directory with its own variables",
			opts: namedSchemaOptions("tenant=acme"),
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{{URL: dir, VarsScoped: true, VarValues: map[string]string{"tenant": "scoped"}}}
			},
			wantSchema: "scoped",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaFiles(c, map[string]string{"a_users.hcl": usersOfTenantFile, "b_schema.hcl": namedSchemaFile})

			db, err := schemafile.LoadSources(c.Context(), test.sources(dir), test.opts)

			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].Schema, qt.Equals, test.wantSchema)
			c.Assert(db.Schemas, qt.HasLen, 1)
			c.Assert(db.Schemas[0].Name, qt.Equals, test.wantSchema)
		})
	}
}

// TestLoadPath_SchemaNamedInAnotherFile covers the entry point of a run with
// one source.
func TestLoadPath_SchemaNamedInAnotherFile(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaFiles(c, map[string]string{"a_users.hcl": usersOfTenantFile, "b_schema.hcl": namedSchemaFile})

	db, err := schemafile.LoadPath(c.Context(), dir, namedSchemaOptions("tenant=acme"))

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables[0].Schema, qt.Equals, "acme")
}

// TestLoadPath_SchemaNamedInAnotherFile_FailurePath refuses a directory whose
// files give one label two names, since a reference to it could mean either,
// and keeps the message of a file that does not read.
func TestLoadPath_SchemaNamedInAnotherFile_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		files   map[string]string
		wantErr string
	}{
		{
			name: "one label, two names",
			files: map[string]string{
				"a.hcl": "schema \"tenant\" {\n  name = \"one\"\n}\n",
				"b.hcl": "schema \"tenant\" {\n  name = \"two\"\n}\n",
			},
			wantErr: `schema blocks labeled "tenant" declare two names: "one" at .*a\.hcl:1 and "two" at .*b\.hcl:1`,
		},
		{
			name: "a name that does not read",
			files: map[string]string{
				"a.hcl": usersOfTenantFile,
				"b.hcl": "schema \"tenant\" {\n  name = var.missing\n}\n",
			},
			wantErr: `.*b\.hcl:2,10-13: unknown variable "var"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaFiles(c, test.files)

			db, err := schemafile.LoadPath(c.Context(), dir, namedSchemaOptions())

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

// TestLoadPath_NamedSchemaAndAURL compares the name of the one schema block,
// not its label, with the schema the URL is limited to.
func TestLoadPath_NamedSchemaAndAURL(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaFiles(c, map[string]string{"schema.hcl": namedSchemaFile})
	opts := namedSchemaOptions("tenant=acme")
	opts.SchemaScope, opts.SchemaScopeFlag = "acme", "url"

	db, err := schemafile.LoadPath(c.Context(), filepath.Join(dir, "schema.hcl"), opts)

	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas[0].Name, qt.Equals, "acme")
}
