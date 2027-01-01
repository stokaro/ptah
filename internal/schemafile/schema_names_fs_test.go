package schemafile_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/zclconf/go-cty/cty"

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

// ydbNamedSchemaOptions reads the files the way a load does whose SQL
// documents the engine's own grammar reads together.
func ydbNamedSchemaOptions(vars ...string) schemafile.Options {
	runtime := builtintest.Runtime()
	return schemafile.Options{HCL: runtime.HCL(), SQL: runtime.SQL(), Dialect: "ydb", Vars: vars}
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
				return []schemafile.Source{{URL: dir, VarsScoped: true, VarValues: map[string]cty.Value{"tenant": cty.StringVal("scoped")}}}
			},
			wantSchema: "scoped",
		},
		{
			name: "two files of one data source",
			opts: namedSchemaOptions(),
			sources: func(dir string) []schemafile.Source {
				values := map[string]cty.Value{"tenant": cty.StringVal("scoped")}
				return []schemafile.Source{
					{URL: filepath.Join(dir, "a_users.hcl"), VarsScoped: true, VarValues: values},
					{URL: filepath.Join(dir, "b_schema.hcl"), VarsScoped: true, VarValues: values},
				}
			},
			wantSchema: "scoped",
		},
		{
			name: "a file beside a data source that names the schema",
			opts: namedSchemaOptions("tenant=acme"),
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{
					{URL: filepath.Join(dir, "a_users.hcl")},
					{URL: filepath.Join(dir, "b_schema.hcl"), VarsScoped: true, VarValues: map[string]cty.Value{"tenant": cty.StringVal("scoped")}},
				}
			},
			wantSchema: "scoped",
		},
		{
			name: "two files on an engine that reads its SQL files as one load",
			opts: ydbNamedSchemaOptions("tenant=acme"),
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{{URL: filepath.Join(dir, "a_users.hcl")}, {URL: filepath.Join(dir, "b_schema.hcl")}}
			},
			wantSchema: "acme",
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

// tenantFile declares a schema block labeled tenant, and a table of its own in
// it, whose name ends in the schema's.
func tenantFile(schema string) string {
	return `schema "tenant" {
  name = "` + schema + `"
}
table "of_` + schema + `" {
  schema = schema.tenant
  column "id" {
    type = int
  }
}
`
}

// loadOneByOne loads each source on its own after they shared their names, as
// a command does that keeps a database of each, and returns the qualified
// tables of all.
func loadOneByOne(c *qt.C, sources []schemafile.Source, opts schemafile.Options) []string {
	c.Helper()
	named, err := schemafile.ShareSchemaNames(c.Context(), sources, opts)
	c.Assert(err, qt.IsNil)
	var tables []string
	for _, source := range named {
		db, err := schemafile.LoadSource(c.Context(), source, opts)
		c.Assert(err, qt.IsNil)
		for _, table := range db.Tables {
			tables = append(tables, table.QualifiedName())
		}
	}
	return tables
}

// TestShareSchemaNames_HappyPath loads the sources one at a time. A label means
// what the source's own document says, and what the others say where it says
// nothing.
func TestShareSchemaNames_HappyPath(t *testing.T) {
	files := map[string]string{
		"a_users.hcl": usersOfTenantFile, "b_schema.hcl": namedSchemaFile,
		"one.hcl": tenantFile("one"), "two.hcl": tenantFile("two"),
		"plain.hcl": "table \"logs\" {\n  schema = schema.app\n  column \"id\" {\n    type = int\n  }\n}\n",
	}
	tests := []struct {
		name    string
		sources func(dir string) []schemafile.Source
		want    []string
	}{
		{
			name: "a table before the file that names its schema",
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{{Path: filepath.Join(dir, "a_users.hcl")}, {Path: filepath.Join(dir, "b_schema.hcl")}}
			},
			want: []string{"acme.users"},
		},
		{
			name: "documents that give one label two names",
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{
					{Path: filepath.Join(dir, "one.hcl"), OwnDocument: true}, {Path: filepath.Join(dir, "two.hcl"), OwnDocument: true},
				}
			},
			want: []string{"one.of_one", "two.of_two"},
		},
		{
			name: "a table that uses neither of the two names",
			sources: func(dir string) []schemafile.Source {
				return []schemafile.Source{
					{Path: filepath.Join(dir, "one.hcl"), OwnDocument: true}, {Path: filepath.Join(dir, "two.hcl"), OwnDocument: true},
					{Path: filepath.Join(dir, "plain.hcl"), OwnDocument: true},
				}
			},
			want: []string{"one.of_one", "two.of_two", "app.logs"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaFiles(c, files)

			tables := loadOneByOne(c, test.sources(dir), namedSchemaOptions("tenant=acme"))

			c.Assert(tables, qt.DeepEquals, test.want)
		})
	}
}

// TestShareSchemaNames_FailurePath refuses a reference to a label two other
// documents give two names. Either name could be the one that holds the
// table's rows.
func TestShareSchemaNames_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaFiles(c, map[string]string{
		"a_users.hcl": usersOfTenantFile, "one.hcl": tenantFile("one"), "two.hcl": tenantFile("two"),
	})
	named, err := schemafile.ShareSchemaNames(c.Context(), []schemafile.Source{
		{Path: filepath.Join(dir, "a_users.hcl"), OwnDocument: true},
		{Path: filepath.Join(dir, "one.hcl"), OwnDocument: true},
		{Path: filepath.Join(dir, "two.hcl"), OwnDocument: true},
	}, namedSchemaOptions())
	c.Assert(err, qt.IsNil)

	db, err := schemafile.LoadSource(c.Context(), named[0], namedSchemaOptions())

	c.Assert(err, qt.ErrorMatches,
		`parse HCL schema .*a_users\.hcl: schema\.tenant could mean two schemas: "one" at .*one\.hcl:1 and "two" at .*two\.hcl:1; `+
			`declare the schema block in this file`)
	c.Assert(db, qt.IsNil)
}

func TestLoadSourcesSharedVariablesAndLocals(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaFiles(c, map[string]string{
		"a_table.hcl": `table "t" {
 schema = schema.s
 column "x" {
 type = text
 default = local.a
 }
}`,
		"b_schema.hcl": `schema "s" { name = var.tenant }
locals { a = try(local.z, "fallback") }`,
		"c_vars.hcl": `variable "tenant" { type = string }
locals { z = upper(var.tenant) }`,
	})
	db, err := schemafile.LoadPath(c.Context(), dir, namedSchemaOptions("tenant=west"))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables[0].Schema, qt.Equals, "west")
	c.Assert(db.Fields[0].Default, qt.Equals, "WEST")
	var paths []schemafile.Source
	for _, file := range []string{"a_table.hcl", "b_schema.hcl", "c_vars.hcl"} {
		paths = append(paths, schemafile.Source{Path: filepath.Join(dir, file), VarsScoped: true, VarValues: map[string]cty.Value{"tenant": cty.StringVal("east")}})
	}
	scoped, err := schemafile.LoadSources(c.Context(), paths, namedSchemaOptions("tenant=west"))
	c.Assert(err, qt.IsNil)
	c.Assert(scoped.Tables[0].Schema, qt.Equals, "east")
	c.Assert(scoped.Fields[0].Default, qt.Equals, "EAST")
}
