package projectconfig_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasregistry"
)

func TestParseAtlas_ResolvesComputedDataSourceIndex(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	atlasPath := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(atlasPath, []byte(`locals {
  source = "selected"
}
data "hcl_schema" "selected" {
  path = "schema.hcl"
}
env "local" {
  src = data.hcl_schema[local.source].url
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.LoadAtlasFile(atlasPath, "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.SchemaSources, qt.DeepEquals, []string{"file://schema.hcl"})
}

func TestParseAtlas_LazilyAcceptsRecognizedUnreferencedDataSources(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`
data "hcl_schema" "unused_hcl" {
  path = "missing.hcl"
}
data "external_schema" "unused_external_schema" {
  program = ["/missing/schema-loader"]
}
data "sql" "unused_sql" {
  url   = "sqlite:///missing/unused.db"
  query = "SELECT missing"
}
data "external" "unused_external" {
  program = ["/missing/program"]
}
data "runtimevar" "unused_runtimevar" {
  url = "file:///missing/secret"
}
data "template_dir" "unused_template" {
  path = "/missing/templates"
  vars = {}
}
data "remote_dir" "unused_remote" {
  name = "missing-cloud-directory"
}
data "blob_dir" "unused_bucket" {
  url = "file://not-a-bucket"
}
data "remote_schema" "unused_remote_schema" {
  name = "missing-cloud-schema"
}
data "aws_rds_token" "unused_aws" {
  endpoint = "missing.invalid:5432"
  username = "nobody"
}
data "gcp_cloudsql_token" "unused_gcp" {}
data "azure_db_token" "unused_azure" {
  tenant_id = "00000000-0000-0000-0000-000000000000"
}

env "local" {
  url = "sqlite://selected.db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://selected.db")
}

func TestParseAtlas_ValidatesUnreferencedHCLSchemaVarsWithoutResolvingPath(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`
locals {
  tenant = "acme"
}
data "hcl_schema" "unused" {
  path = "missing.hcl"
  vars = {
    tenant = local.tenant
  }
}
env "local" {
  url = "sqlite://selected.db"
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://selected.db")
}

func TestParseAtlas_RefusesMalformedUnreferencedHCLSchemaVars(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`
data "hcl_schema" "unused" {
  path = "missing.hcl"
  vars = ["not", "a", "map"]
}
env "local" {
  url = "sqlite://selected.db"
}
`)

	// Atlas checks an hcl_schema variable no selected env reads; so does
	// ptah-compat. Native ptah does not evaluate it at all.
	_, err := projectconfig.ParseAtlasWithOptions(raw, "atlas.hcl", projectconfig.AtlasLoadOptions{
		Context: projectconfig.AtlasCompatible(t.Context()),
		EnvName: "local",
	})

	c.Assert(err, qt.ErrorMatches, `atlas.hcl "vars" at atlas.hcl:4 must be a map of values`)
}

func TestParseAtlas_DoesNotResolveDataUsedOnlyByUnselectedEnvironment(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`
data "external" "unused" {
  program = ["/missing/program"]
}
env "selected" {
  url = "sqlite://selected.db"
}
env "other" {
  url = data.external.unused
}
`)

	cfg, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "selected")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://selected.db")
}

// referencedRemoteDataSource evaluates a project that references one remote
// data source by name.
func referencedRemoteDataSource(c *qt.C, sourceType string) error {
	c.Helper()
	raw := fmt.Appendf(nil, `
data %q "selected" {
  name = "cloud-object"
}
env "local" {
  url = data.%s.selected.url
}
`, sourceType, sourceType)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")
	return err
}

// TestParseAtlas_ReferencedRemoteSourcesResolveWhenRead pins where the
// namespace question is asked for the two registry data sources: when the
// directory or the schema is read, not when the project file is. Both are
// evaluated before the env whose repo block decides where they live, and a
// project file is read by every verb (stokaro/ptah#1210).
func TestParseAtlas_ReferencedRemoteSourcesResolveWhenRead(t *testing.T) {
	for _, sourceType := range []string{"remote_dir", "remote_schema"} {
		t.Run(sourceType, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlasregistry.NamespaceEnvVar, "")

			err := referencedRemoteDataSource(c, sourceType)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestParseAtlas_RemoteDirNeedsARegistryWhenRead is the refusal the deferral
// above moves: reading the directory with no storage configured names the
// variable, and never falls back to a hosted service.
func TestParseAtlas_RemoteDirNeedsARegistryWhenRead(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "")
	cfg, err := projectconfig.ParseAtlas([]byte(`
data "remote_dir" "selected" {
  name = "cloud-object"
}
env "local" {
  url = "sqlite://app.db"
  migration {
    dir = data.remote_dir.selected.url
  }
}
`), "atlas.hcl", "local")
	c.Assert(err, qt.IsNil)
	fsys, ok := cfg.MigrationDirectoryFS(cfg.StringValue(projectconfig.StringMigrationDir).Value)
	c.Assert(ok, qt.IsTrue)

	_, err = fs.ReadDir(fsys, ".")

	c.Assert(err, qt.ErrorMatches, `atlas:// references require an OCI backing registry.*`)
}

func TestParseAtlas_ReportsDataSourceDependencyCycleBeforeExecution(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`
data "external" "first" {
  program = [data.external.second]
}
data "external" "second" {
  program = [data.external.first]
}
env "local" {
  url = data.external.first
}
`)

	_, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "local")

	c.Assert(err, qt.ErrorMatches, `atlas\.hcl evaluation cycle involving data\.external\.first`)
}

func TestComputedEnvKeysSelectOnlyTheirDependencies(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(`
locals {
  dev_url = "sqlite://dev.db"
  unused_url = local.unused_url
}
env {
  name = atlas.env
  url = try(local["${atlas.env}_url"], "sqlite://fallback.db")
}
`), "atlas.hcl", "dev")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://dev.db")
}

func TestComputedDataSourcePerEnvInstance(t *testing.T) {
	c := qt.New(t)
	configs, err := projectconfig.ParseAtlasCollectionWithOptions([]byte(`
data "hcl_schema" "a" { path = "a.hcl" }
data "hcl_schema" "b" { path = "b.hcl" }
env "local" {
  for_each = toset(["a", "b"])
  url = "sqlite://${each.value}.db"
  src = data.hcl_schema[each.value].url
}
`), "atlas.hcl", projectconfig.AtlasLoadOptions{EnvName: "local"})
	c.Assert(err, qt.IsNil)
	c.Assert(configs, qt.HasLen, 2)
	c.Assert(configs[0].SchemaSources, qt.DeepEquals, []string{"file://a.hcl"})
	c.Assert(configs[1].SchemaSources, qt.DeepEquals, []string{"file://b.hcl"})
}

// The attributes of a data block are checked where it is declared, so a mistake
// is refused the same way in a block no env reads and in one the env reads.
func TestParseAtlas_ChecksTheNamesOfADeclaredDataSource_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		typ     string
		body    string
		wantErr string
	}{
		{"hcl_schema name", "hcl_schema", `path = "s.hcl"` + "\n" + `bogus = 1`, `.*construct "bogus" at atlas.hcl:3`},
		{"hcl_schema both paths", "hcl_schema", `path = "s.hcl"` + "\n" + `paths = ["s.hcl"]`, `.*construct "paths" at atlas.hcl:3`},
		{"hcl_schema no path", "hcl_schema", ``, `.*"x" requires path or paths at atlas.hcl:1`},
		{"hcl_schema block", "hcl_schema", `bogus {}`, `.*construct "bogus" at atlas.hcl:2`},
		{"external_schema name", "external_schema", `program = ["true"]` + "\n" + `bogus = 1`, `.*construct "bogus" at atlas.hcl:3`},
		{"external_schema no program", "external_schema", ``, `.*"x" requires a non-empty program list at atlas.hcl:1`},
		{"external_schema block", "external_schema", `bogus {}`, `.*construct "bogus" at atlas.hcl:2`},
		{"sql name", "sql", `url = "u"` + "\n" + `bogus = 1`, `.*construct "bogus" at atlas.hcl:3`},
		{"sql no query", "sql", `url = "u"`, `.*"x" requires query at atlas.hcl:1`},
		{"external name", "external", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"external no program", "external", ``, `.*"x" requires program at atlas.hcl:1`},
		{"runtimevar name", "runtimevar", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"runtimevar no url", "runtimevar", ``, `.*"x" requires url at atlas.hcl:1`},
		{"template_dir name", "template_dir", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"template_dir no path", "template_dir", ``, `.*"x" requires path at atlas.hcl:1`},
		{"aws_rds_token name", "aws_rds_token", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"aws_rds_token no username", "aws_rds_token", `endpoint = "e"`, `.*"x" requires username at atlas.hcl:1`},
		{"azure_db_token name", "azure_db_token", `tenant = "t"`, `.*construct "tenant" at atlas.hcl:2`},
		{"databricks_lakebase_token name", "databricks_lakebase_token", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"databricks_lakebase_token no endpoint", "databricks_lakebase_token", ``, `.*"x" requires endpoint at atlas.hcl:1`},
		{"blob_dir name", "blob_dir", `path = "x"`, `.*construct "path" at atlas.hcl:2`},
		{"blob_dir no url", "blob_dir", ``, `.*"x" requires url at atlas.hcl:1`},
		{"remote_dir name", "remote_dir", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"remote_dir no name", "remote_dir", ``, `.*"x" requires name at atlas.hcl:1`},
		{"remote_schema name", "remote_schema", `bogus = 1`, `.*construct "bogus" at atlas.hcl:2`},
		{"remote_schema no name", "remote_schema", ``, `.*"x" requires name at atlas.hcl:1`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			block := "data \"" + test.typ + "\" \"x\" {\n" + test.body + "\n}\n"
			unread := block + "env \"local\" {\n  url = \"sqlite://a.db\"\n}\n"
			read := block + "env \"local\" {\n  url = \"sqlite://a.db\"\n  dev = data." + test.typ + ".x\n}\n"

			_, unreadErr := projectconfig.ParseAtlas([]byte(unread), "atlas.hcl", "local")
			_, readErr := projectconfig.ParseAtlas([]byte(read), "atlas.hcl", "local")

			c.Assert(unreadErr, qt.ErrorMatches, test.wantErr)
			c.Assert(readErr, qt.ErrorMatches, test.wantErr)
		})
	}
}
