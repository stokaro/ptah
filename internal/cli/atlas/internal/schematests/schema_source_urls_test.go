package schematests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/ociregistrytest"
	"ptah.run/migration/migrationfile"
)

func writeAtlasFormatMigrations(t *testing.T, ddl string) string {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_init.sql"), []byte(ddl), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	return dir
}

func TestSchemaApplyDatabaseURLSource(t *testing.T) {
	c := qt.New(t)
	sourcePath := atlastest.SeedSQLiteDB(c, "CREATE TABLE mirrored_users (id INTEGER PRIMARY KEY)")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--url", "sqlite://" + targetPath,
		"--to", "sqlite://" + sourcePath,
		"--auto-approve",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, "Schema apply completed successfully.")
	c.Assert(atlastest.SqliteHasTable(t, targetPath, "mirrored_users"), qt.IsTrue)
}

func TestSchemaApplyMigrationDirSource(t *testing.T) {
	c := qt.New(t)
	migrationsDir := writeAtlasFormatMigrations(t, "CREATE TABLE replayed_users (id INTEGER PRIMARY KEY);\n")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	devPath := filepath.Join(t.TempDir(), "dev.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--url", "sqlite://" + targetPath,
		"--to", "file://" + migrationsDir,
		"--dev-url", "sqlite://" + devPath,
		"--auto-approve",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(atlastest.SqliteHasTable(t, targetPath, "replayed_users"), qt.IsTrue)
}

func TestSchemaApplyMigrationDirSourceRequiresDevURLBeforeTarget(t *testing.T) {
	c := qt.New(t)
	migrationsDir := writeAtlasFormatMigrations(t, "CREATE TABLE replayed_users (id INTEGER PRIMARY KEY);\n")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--url", "sqlite://" + targetPath,
		"--to", "file://" + migrationsDir,
		"--auto-approve",
	})

	err := cmd.Execute()

	// The pinned binary's sentence for a migration directory with no dev
	// database, measured on 2026-09-26 (stokaro/ptah#3680).
	c.Assert(err, qt.ErrorMatches,
		`--dev-url cannot be empty\. See: https://atlasgo\.io/atlas-schema/sql#dev-database`)
	// The failure happened before the target database was contacted: the
	// SQLite target file was never created.
	_, statErr := os.Stat(targetPath)
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestSchemaApplyUnsupportedSchemeFailsBeforeTarget(t *testing.T) {
	c := qt.New(t)
	targetPath := filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--url", "sqlite://" + targetPath,
		"--to", "atlas://remote/app",
		"--auto-approve",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `--to "atlas://remote/app": atlas:// registry URLs name a hosted namespace; set PTAH_ATLAS_REGISTRY.*`)
	_, statErr := os.Stat(targetPath)
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestSchemaApplyMixedSourceKindsFailBeforeTarget(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(""), 0o600), qt.IsNil)
	targetPath := filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--url", "sqlite://" + targetPath,
		"--to", "file://" + schemaPath,
		"--to", "sqlite://other.db",
		"--auto-approve",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches,
		`--to mixes desired-state source kinds: "file://.*" is a local schema file, but "sqlite://other\.db" is a database URL; use one source kind per flag`)
	_, statErr := os.Stat(targetPath)
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestSchemaDiffDatabaseURLFromSource(t *testing.T) {
	c := qt.New(t)
	sourcePath := atlastest.SeedSQLiteDB(c, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
	dir := t.TempDir()
	to := filepath.Join(dir, "to.sql")
	c.Assert(os.WriteFile(to, []byte(`
CREATE TABLE users (
  id INTEGER PRIMARY KEY
);
CREATE TABLE audit_logs (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	var stderr bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"schema", "diff",
		"--from", "sqlite://" + sourcePath,
		"--to", "file://" + to,
		"--dev-url", atlastest.FreshDevURL(c),
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(stderr.String(), qt.Equals, "")
	c.Assert(out.String(), qt.Contains, "audit_logs")
	c.Assert(out.String(), qt.Not(qt.Contains), "CREATE TABLE users")
}

func TestSchemaDiffMigrationDirFromSource(t *testing.T) {
	c := qt.New(t)
	migrationsDir := writeAtlasFormatMigrations(t, "CREATE TABLE replayed_users (id INTEGER PRIMARY KEY);\n")
	dir := t.TempDir()
	to := filepath.Join(dir, "to.sql")
	c.Assert(os.WriteFile(to, []byte(""), 0o600), qt.IsNil)
	devPath := filepath.Join(t.TempDir(), "dev.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "diff",
		"--from", "file://" + migrationsDir,
		"--to", "file://" + to,
		"--dev-url", "sqlite://" + devPath,
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, "DROP TABLE")
	c.Assert(out.String(), qt.Contains, "replayed_users")
}

func TestSchemaDiffEnvSrcSourceResolvesVarsAndRelativePaths(t *testing.T) {
	c := qt.New(t)
	baseDir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(baseDir, "atlas.hcl"), []byte(`variable "schema_file" {}

env "dev" {
  src = "file://${var.schema_file}"
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(baseDir, "desired.sql"), []byte(`
CREATE TABLE env_users (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	from := filepath.Join(t.TempDir(), "from.sql")
	c.Assert(os.WriteFile(from, []byte(""), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "diff",
		"--config", "file://" + filepath.Join(baseDir, "atlas.hcl"),
		"--env", "dev",
		"--var", "schema_file=desired.sql",
		"--from", "file://" + from,
		"--to", "env://src",
		"--dev-url", "sqlite://dev?mode=memory",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, "env_users")
}

func TestSchemaApplyEnvSrcSource(t *testing.T) {
	atlastest.AllowSchemaApplyWithoutDevURL(t)
	c := qt.New(t)
	baseDir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(baseDir, "atlas.hcl"), []byte(`env "dev" {
  src = "file://desired.sql"
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(baseDir, "desired.sql"), []byte(`
CREATE TABLE env_users (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	targetPath := filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--config", "file://" + filepath.Join(baseDir, "atlas.hcl"),
		"--env", "dev",
		"--url", "sqlite://" + targetPath,
		"--to", "env://src",
		"--auto-approve",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(atlastest.SqliteHasTable(t, targetPath, "env_users"), qt.IsTrue)
}

func TestSchemaDiffEnvSrcWithoutConfigFails(t *testing.T) {
	c := qt.New(t)
	from := filepath.Join(t.TempDir(), "from.sql")
	c.Assert(os.WriteFile(from, []byte(""), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "diff",
		"--from", "file://" + from,
		"--to", "env://src",
		"--dev-url", "sqlite://dev?mode=memory",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches,
		`--to "env://src": env:// desired-state references require an evaluated atlas.hcl project configuration; pass --config and --env to select one`)
}

func TestHCLProjectEntNamesLoader(t *testing.T) {
	c := qt.New(t)
	_, err := atlastest.RunCompatOutput("schema", "apply", "--url", "sqlite://dev?mode=memory", "--to", "ent://ent/schema", "--dry-run")
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "examples/orm-loaders/ent")
}

func TestHCLProjectPushWarnsAboutIgnoredNames(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	registry := ociregistrytest.Start(c, "x/app")
	t.Setenv("PTAH_ATLAS_REGISTRY", registry.Host()+"/x")
	t.Setenv("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", "1")
	c.Assert(os.WriteFile("s.hcl", []byte(`schema "main" {}
table "t" {
 schema = schema.main
 frobnicate = true
 column "id" { type = int }
}`), 0o600), qt.IsNil)
	out, err := atlastest.RunCompatOutput("schema", "push", "app:v1", "--url", "file://s.hcl", "--dev-url", "sqlite://dev?mode=memory")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	_, written := registry.Written("v1")
	c.Assert(written, qt.IsTrue)
	c.Assert(out, qt.Contains, `schema file attribute "frobnicate"`)
	c.Assert(out, qt.Contains, "is ignored for Atlas compatibility")
}

func TestHCLProjectDirectorySources(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("schema", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("schema/main.hcl", []byte(`schema "main" {}
table "users" {
  schema = schema.main
  column "name" {
    type = text
    default = local.d
  }
}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema/vars.hcl", []byte(`variable "x" { type = string }
locals { d = try(var.x, "missing") }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "source" {
  paths = fileset("schema/*.hcl")
  vars = {x = "tenant"}
}
env "files" {
  src = data.hcl_schema.source.url
  dev = "sqlite://dev?mode=memory"
  url = "sqlite://db?mode=memory"
}
env "dir" {
  src = "file://schema"
  dev = "sqlite://dev?mode=memory"
  url = "sqlite://db?mode=memory"
}`), 0o600), qt.IsNil)
	files, err := atlastest.RunCompatOutput("schema", "apply", "--env", "files", "--dry-run")
	c.Assert(err, qt.IsNil)
	dir, err := atlastest.RunCompatOutput("schema", "apply", "--env", "dir", "--dry-run", "--var", "x=tenant")
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.Contains, "DEFAULT 'tenant'")
	c.Assert(files, qt.Equals, dir)
}

func TestHCLProjectEscapedSource(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("p%20q", 0o700), qt.IsNil)
	c.Assert(os.Mkdir("p q", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("p q/schema.sql", []byte(`CREATE TABLE wrong_table (id int);`), 0o600), qt.IsNil)
	t.Chdir("p%20q")
	c.Assert(os.WriteFile("schema.sql", []byte(`CREATE TABLE right_table (id int);`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "x" {
  src = "file://schema.sql"
  dev = "sqlite://dev?mode=memory"
  url = "sqlite://app?mode=memory"
}`), 0o600), qt.IsNil)
	for _, extra := range [][]string{nil, {"--to", "env://src"}} {
		args := []string{"schema", "apply", "--env", "x", "--dry-run"}
		out, err := atlastest.RunCompatOutput(append(args, extra...)...)
		c.Assert(err, qt.IsNil)
		c.Assert(out, qt.Contains, "right_table")
		c.Assert(out, qt.Not(qt.Contains), "wrong_table")
	}
}
