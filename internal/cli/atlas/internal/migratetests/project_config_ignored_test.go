package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
)

func TestCompatDirectCommandReportsIgnoredAtlasConstructs(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  url     = "sqlite://`+filepath.ToSlash(filepath.Join(dir, "inspect.db"))+`"
  project = "ignored"
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"schema", "inspect", "--env", "local"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(
		stderr.String(),
		qt.Equals,
		"warning: atlas.hcl attribute \"project\" at atlas.hcl:3 is ignored for Atlas compatibility and has no effect\n",
	)
	c.Assert(stdout.String(), qt.Not(qt.Contains), "warning: atlas.hcl")
}

func TestCompatAdapterCommandReportsIgnoredAtlasConstructs(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  project = "ignored"
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"migrate", "hash", "--env", "local"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(
		stderr.String(),
		qt.Equals,
		"warning: atlas.hcl attribute \"project\" at atlas.hcl:2 is ignored for Atlas compatibility and has no effect\n",
	)
	c.Assert(stdout.String(), qt.Not(qt.Contains), "warning: atlas.hcl")
}

func TestCompatConvertedIntegrityCommandReportsIgnoredAtlasConstructs(t *testing.T) {
	c := qt.New(t)
	configPath, migrationsDir := writeIntegrityProject(c, "goose")
	c.Assert(os.WriteFile(configPath, []byte(`env "local" {
  project = "ignored"
  migration {
    dir    = "file://migrations"
    format = goose
  }
}
`), 0o600), qt.IsNil)

	stdout, stderr, err := runCompatExit(
		"migrate", "hash", "--config", "file://"+configPath, "--env", "local",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(
		stderr,
		qt.Equals,
		"warning: atlas.hcl attribute \"project\" at "+configPath+":2 is ignored for Atlas compatibility and has no effect\n",
	)
	c.Assert(sumEntryNames(c, migrationsDir), qt.DeepEquals, sqlSuffixCoveredSet)
}

func TestCompatConvertedMigrateNewReportsIgnoredAtlasConstructs(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  project = "ignored"
  migration {
    dir    = "file://migrations"
    format = goose
  }
}
`), 0o600), qt.IsNil)

	stdout, stderr, err := runCompatExit("migrate", "new", "add_users", "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(
		stderr,
		qt.Equals,
		"warning: atlas.hcl attribute \"project\" at atlas.hcl:2 is ignored for Atlas compatibility and has no effect\n",
	)
	created, err := filepath.Glob(filepath.Join("migrations", "*_add_users.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(created, qt.HasLen, 1)
}

// A run reports the ignored names of a project file together: one line with
// how many, where Execute alone writes one line each.
func TestCompatRunReportsIgnoredAtlasConstructsTogether(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  url     = "sqlite://`+filepath.ToSlash(filepath.Join(dir, "inspect.db"))+`"
  project = "ignored"
  migration {
    owner = "ignored"
  }
}
`), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)

	code := root.RunContext(t.Context(), cmd, "schema", "inspect", "--env", "local")

	c.Assert(code, qt.Equals, 0, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stderr.String(), qt.Equals,
		"warning: 2 atlas.hcl settings are ignored for Atlas compatibility and have no effect; PTAH_LOG_LEVEL=debug lists them\n")
}

// A name that turns on a kind of object Ptah does not manage is named in the
// summary, since a count alone reads as if the objects were managed. A kind
// Ptah manages is only counted.
func TestCompatRunNamesTheObjectKindsItDoesNotManage(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(filepath.Join(dir, "inspect.db"))+`"
  schema {
    mode "clickhouse" {
      wasm_modules      = true
      workloads         = true
      settings_profiles = true
    }
  }
}
`), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)

	code := root.RunContext(t.Context(), cmd, "schema", "inspect", "--env", "local")

	c.Assert(code, qt.Equals, 0, qt.Commentf("stderr:\n%s", stderr.String()))
	c.Assert(stderr.String(), qt.Equals, "warning: 2 atlas.hcl settings are ignored for Atlas compatibility and have no effect; "+
		"Ptah does not manage the objects that wasm_modules would turn on; PTAH_LOG_LEVEL=debug lists them\n")
}
