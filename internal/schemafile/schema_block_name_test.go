package schemafile_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemafile"
)

// A schema block's `name` answers a reference in another document of the same
// load too: a schema directory and several sources are read one file at a time
// (stokaro/ptah#7649).
const (
	tenantSchemaHCL = `variable "tenant" { type = string }
schema "tenant" { name = var.tenant }
`
	tenantTableHCL = `table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`
)

func TestSchemaBlockNameAcrossFiles_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		// sources are the files or directory the load reads, relative to the
		// directory holding the two files.
		sources []string
		vars    []string
	}{
		{name: "a schema directory", sources: []string{"."}, vars: []string{"tenant=acme"}},
		{name: "the table's file first", sources: []string{"tables.hcl", "z_schema.hcl"}, vars: []string{"tenant=acme"}},
		{name: "the schema's file first", sources: []string{"z_schema.hcl", "tables.hcl"}, vars: []string{"tenant=acme"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeTenantFiles(c, t.TempDir())
			sources := make([]schemafile.Source, 0, len(test.sources))
			for _, source := range test.sources {
				sources = append(sources, schemafile.Source{URL: filepath.Join(dir, source)})
			}

			db, err := schemafile.LoadSources(t.Context(), sources, schemafile.Options{HCL: hclext.None(), Vars: test.vars})

			c.Assert(err, qt.IsNil)
			c.Check(qualifiedTableNames(db), qt.DeepEquals, []string{"acme.users"})
		})
	}
}

// Each data source carries its own variables, and a file that declares the
// label it uses takes its own.
func TestSchemaBlockNamePerSourceVariables_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "tenant.hcl")
	c.Assert(os.WriteFile(file, []byte(tenantSchemaHCL+tenantTableHCL), 0o600), qt.IsNil)

	db, err := schemafile.LoadSources(t.Context(), []schemafile.Source{
		{URL: file, VarsScoped: true, VarValues: map[string]string{"tenant": "acme"}},
		{URL: file, VarsScoped: true, VarValues: map[string]string{"tenant": "beta"}},
	}, schemafile.Options{HCL: hclext.None()})

	c.Assert(err, qt.IsNil)
	c.Check(qualifiedTableNames(db), qt.DeepEquals, []string{"acme.users", "beta.users"})
}

func TestSchemaBlockNameAcrossFiles_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := writeTenantFiles(c, t.TempDir())
	other := filepath.Join(dir, "a_other.hcl")
	c.Assert(os.WriteFile(other, []byte(`schema "tenant" { name = "beta" }`+"\n"), 0o600), qt.IsNil)

	db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{HCL: hclext.None(), Vars: []string{"tenant=acme"}})

	c.Assert(err, qt.ErrorMatches, `.*schema\.tenant is ambiguous: the schema files of this load name it "beta" and "acme"`)
	c.Assert(db, qt.IsNil)
}

// writeTenantFiles writes the table and the schema block it refers to in two
// files, the table's name sorting first.
func writeTenantFiles(c *qt.C, dir string) string {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, "tables.hcl"), []byte(tenantTableHCL), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "z_schema.hcl"), []byte(tenantSchemaHCL), 0o600), qt.IsNil)
	return dir
}

func qualifiedTableNames(db *schemamodel.Database) []string {
	names := make([]string, 0, len(db.Tables))
	for _, table := range db.Tables {
		names = append(names, table.QualifiedName())
	}
	return names
}

// A load limited to one schema reads the HCL objects in it without the
// schema's name, and an engine whose schemas are databases reads the
// document's only schema as that one (stokaro/ptah#8411).
func TestUnqualifiedRunSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		scope   string
		schema  string
		options schemafile.Options
		want    []string
	}{
		{name: "the schema the URL names", dialect: "postgres", scope: "public", schema: "public", want: []string{"users"}},
		{name: "a database named otherwise", dialect: "mariadb", scope: "dev", schema: "app", want: []string{"users"}},
		{name: "the one namespace named otherwise", dialect: "sqlite", scope: "main", schema: "app", want: []string{"users"}},
		{
			name: "a --schema run keeps the document's names", dialect: "mariadb", scope: "dev", schema: "app",
			options: schemafile.Options{RequestedSchemas: []string{"app"}}, want: []string{"app.users"},
		},
		{name: "a run limited to nothing", dialect: "postgres", scope: "", schema: "public", want: []string{"public.users"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			file := filepath.Join(t.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(file, []byte(`schema "`+test.schema+`" {}
table "users" {
  schema = schema.`+test.schema+`
  column "id" { type = int }
}
`), 0o600), qt.IsNil)
			options := test.options
			options.HCL = hclext.None()
			options.Dialect = test.dialect
			options.SchemaScope = test.scope
			options.UnqualifiedRunSchema = true

			db, err := schemafile.LoadSources(t.Context(), []schemafile.Source{{URL: file}}, options)

			c.Assert(err, qt.IsNil)
			c.Check(qualifiedTableNames(db), qt.DeepEquals, test.want)
		})
	}
}
