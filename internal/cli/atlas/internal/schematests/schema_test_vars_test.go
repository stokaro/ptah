package schematests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
)

func TestCompatCommand_SchemaTestForwardsExplicitHCLVariable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaFile := writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "explicit")

	out, err := runCompatSchemaTestWithArgs(
		"schema", "test", testsDir,
		"--url", "file://"+schemaFile,
		"--var", "tenant=explicit",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

func TestCompatCommand_SchemaTestExplicitSourceKeepsRunVariable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	schemaFile := writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "explicit")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "app" {
  paths = ["schema.hcl"]
  vars = {
    tenant = "project-scope"
  }
}

env "local" {
  src = data.hcl_schema.app.url
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)

	out, err := runCompatSchemaTestWithArgs(
		"schema", "test", testsDir,
		"--env", "local",
		"--url", "file://"+schemaFile,
		"--var", "tenant=explicit",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

func TestCompatCommand_SchemaTestUsesDataSourceHCLVariables(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "scoped,inc")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "app" {
  paths = ["schema.hcl"]
  vars = {
    tenant = "scoped,inc"
  }
}

env "local" {
  src = data.hcl_schema.app.url
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)

	out, err := runCompatSchemaTestWithArgs(
		"schema", "test", testsDir,
		"--env", "local",
		"--var", "tenant=must-not-leak",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

// schema test passes the variables of a data source on as --var flags, which
// spell a list as one flag for each element.
func TestCompatCommand_SchemaTestReadsAListVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	writeCompatSchemaTestListVariableProject(c, `["scoped,inc", "other"]`)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "scoped,inc")

	out, err := runCompatSchemaTestWithArgs("schema", "test", testsDir, "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

func TestCompatCommand_SchemaTestReadsAListVariable_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "an empty list", value: `[]`},
		{name: "a map", value: `{ first = "a" }`},
		{name: "a nested list", value: `[["a"]]`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			t.Chdir(dir)
			writeCompatSchemaTestListVariableProject(c, test.value)
			testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "scoped,inc")

			_, err := runCompatSchemaTestWithArgs("schema", "test", testsDir, "--env", "local")

			c.Assert(err, qt.ErrorMatches, `atlas.hcl schema variable "tenants": schema test passes variables as --var flags, `+
				`which have no form for an empty list, a map or a nested list`)
		})
	}
}

func writeCompatSchemaTestListVariableProject(c *qt.C, value string) {
	c.Helper()
	c.Assert(os.WriteFile("schema.hcl", []byte(`variable "tenants" {
  type = list(string)
}
schema "main" {
}
table "users" {
  schema = schema.main
  column "tenant" {
    type    = text
    default = var.tenants[0]
  }
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "app" {
  paths = ["schema.hcl"]
  vars = {
    tenants = `+value+`
  }
}
env "local" {
  src = data.hcl_schema.app.url
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)
}

func TestCompatCommand_SchemaTestEmptyDataSourceScopeRejectsRunVariable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "fallback")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "app" {
  paths = ["schema.hcl"]
}

env "local" {
  src = data.hcl_schema.app.url
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)

	out, err := runCompatSchemaTestWithArgs(
		"schema", "test", testsDir,
		"--env", "local",
		"--var", "tenant=must-not-leak",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

// TestCompatCommand_SchemaTestEmptyDataSourceScopeRejectsEnvironmentVariable is
// the same refusal reached through the environment rather than the command
// line, because `--var` is not the only way a run-wide value arrives:
// refreshAtlasProjectFlagEnvironment lifts PTAH_VAR into the flag before the
// verb runs. A scope that closes against the flag and not against the variable
// that filled it would be no scope at all, and the leak would be invisible --
// the run still passes, against a schema nobody asked for.
func TestCompatCommand_SchemaTestEmptyDataSourceScopeRejectsEnvironmentVariable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PTAH_VAR", "tenant=must-not-leak")
	writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "fallback")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`data "hcl_schema" "app" {
  paths = ["schema.hcl"]
}

env "local" {
  src = data.hcl_schema.app.url
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)

	out, err := runCompatSchemaTestWithArgs("schema", "test", testsDir, "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

// TestCompatCommand_SchemaTestForwardsEnvironmentVariableWithoutAProjectFile is
// the control for the refusal above. PTAH_VAR still has to reach a run nobody
// scoped, and it reaches it because the compat surface lifts the variable into
// its own --var and forwards the value explicitly. A "fix" that stopped the
// leak by dropping the variable entirely would leave this red.
func TestCompatCommand_SchemaTestForwardsEnvironmentVariableWithoutAProjectFile(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Setenv("PTAH_VAR", "tenant=from-environment")
	schemaFile := writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "from-environment")

	out, err := runCompatSchemaTestWithArgs("schema", "test", testsDir, "--url", "file://"+schemaFile)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

func TestCompatCommand_SchemaTestLiteralProjectSourceUsesRunVariable(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	writeCompatSchemaTestHCLVariableFixture(c, dir)
	testsDir := writeCompatSchemaTestHCLVariableCase(c, dir, "literal")
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "local" {
  src = "file://schema.hcl"
  dev = "sqlite://dev.db"
}
`), 0o600), qt.IsNil)

	out, err := runCompatSchemaTestWithArgs(
		"schema", "test", testsDir,
		"--env", "local",
		"--var", "tenant=literal",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `PASS  case "HCL variable reaches desired schema"`)
}

func writeCompatSchemaTestHCLVariableFixture(c *qt.C, dir string) string {
	c.Helper()
	schemaFile := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(schemaFile, []byte(`variable "tenant" {
  type    = string
  default = "fallback"
}

schema "main" {
}

table "users" {
  schema = schema.main
  column "tenant" {
    type    = text
    default = var.tenant
  }
}
`), 0o600), qt.IsNil)
	return schemaFile
}

func writeCompatSchemaTestHCLVariableCase(c *qt.C, dir, expected string) string {
	c.Helper()
	testsDir := filepath.Join(dir, "tests")
	c.Assert(os.MkdirAll(testsDir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(testsDir, "variables.yaml"), []byte(`cases:
  - name: HCL variable reaches desired schema
    steps:
      - exec: INSERT INTO users DEFAULT VALUES
      - assert:
          query: SELECT tenant FROM users
          scalar: `+expected+`
`), 0o600), qt.IsNil)
	return testsDir
}

func runCompatSchemaTestWithArgs(args ...string) (string, error) {
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}
