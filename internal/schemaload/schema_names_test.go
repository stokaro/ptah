package schemaload_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

// writeTenantProject writes a table whose schema a second file names from a
// variable, and an atlas.hcl whose env reads both through one data source. The
// variable has a default, so a load that loses the value reads another schema
// instead of refusing.
func writeTenantProject(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	for name, text := range map[string]string{
		"a_users.hcl":  "table \"users\" {\n  schema = schema.tenant\n  column \"id\" {\n    type = int\n  }\n}\n",
		"b_schema.hcl": "variable \"tenant\" {\n  type    = string\n  default = \"fallback\"\n}\nschema \"tenant\" {\n  name = var.tenant\n}\n",
		"atlas.hcl": `data "hcl_schema" "app" {
  paths = ["a_users.hcl", "b_schema.hcl"]
  vars = {
    tenant = "acme"
  }
}
env "dev" {
  src = data.hcl_schema.app.url
}
`,
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
	return dir
}

// TestLoad_SchemaNamedInAnotherFile keeps each file's own database, so each
// file is loaded alone, and the table still belongs to the schema the other
// file names.
func TestLoad_SchemaNamedInAnotherFile(t *testing.T) {
	tests := []struct {
		name string
		opts func(dir string) schemaload.Options
	}{
		{
			name: "two files on the command line",
			opts: func(dir string) schemaload.Options {
				return schemaload.Options{
					SchemaFiles: []string{filepath.Join(dir, "a_users.hcl"), filepath.Join(dir, "b_schema.hcl")},
					Vars:        []string{"tenant=acme"},
				}
			},
		},
		{
			name: "the files and the variables of a data source",
			opts: func(dir string) schemaload.Options {
				return schemaload.Options{SchemaFiles: []string{"env://src"}, EnvSelectorFlag: "env"}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeTenantProject(c)
			config, err := projectconfig.Load(projectconfig.LoadOptions{AtlasPath: filepath.Join(dir, "atlas.hcl"), EnvName: "dev"})
			c.Assert(err, qt.IsNil)
			opts := test.opts(dir)
			opts.Owners = builtintest.Runtime()
			opts.ProjectEnv = atlassource.ProjectEnv{Loaded: true, Config: config, BaseDir: dir}

			db, err := schemaload.Load(opts)

			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].QualifiedName(), qt.Equals, "acme.users")
		})
	}
}

func TestLoad_HCLSchemaVariableScope(t *testing.T) {
	const projectVars = `vars = { tbl_comment = "from project" }`
	const fallback = `default = "file default"`
	for _, tc := range []struct {
		name, defaultValue, scope, expected string
		vars                                []string
	}{
		{"project overrides default", fallback, projectVars, "from project", nil},
		{"project supplies required variable", "", projectVars, "from project", nil},
		{"project excludes run variables", fallback, projectVars, "from project", []string{"tbl_comment=leaked"}},
		{"empty project scope excludes run variables", fallback, "", "file default", []string{"tbl_comment=leaked"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			schema := `variable "tbl_comment" {
  type = string
  ` + tc.defaultValue + `
}
schema "public" {}
table "t" {
  schema = schema.public
  comment = var.tbl_comment
  column "id" { type = int }
}
`
			project := `data "hcl_schema" "app" {
  path = "s.hcl"
  ` + tc.scope + `
}
env "local" { src = data.hcl_schema.app.url }
`
			c.Assert(os.WriteFile(filepath.Join(dir, "s.hcl"), []byte(schema), 0o600), qt.IsNil)
			configPath := filepath.Join(dir, "atlas.hcl")
			c.Assert(os.WriteFile(configPath, []byte(project), 0o600), qt.IsNil)
			config, err := projectconfig.Load(projectconfig.LoadOptions{AtlasPath: configPath, EnvName: "local"})
			c.Assert(err, qt.IsNil)
			db, err := schemaload.Load(schemaload.Options{
				SchemaFiles: []string{"env://src"}, EnvSelectorFlag: "env", Dialect: "postgres", Vars: tc.vars,
				Owners: builtintest.Runtime(), ProjectEnv: atlassource.ProjectEnv{Loaded: true, Config: config, BaseDir: dir},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].Comment, qt.Equals, tc.expected)
		})
	}
}
