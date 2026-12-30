package atlas_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/envbool/envbooltest"
)

// externalSchemaHelperModes maps a mode name to the behavior the re-executed
// test binary performs when it stands in for an atlas.hcl data.external_schema
// program.
var externalSchemaHelperModes = map[string]func(){
	"sql": func() {
		fmt.Fprint(os.Stdout, "CREATE TABLE ext_users (\n  id INTEGER PRIMARY KEY,\n  email TEXT NOT NULL\n);\n")
		os.Exit(0)
	},
	"fail": func() {
		fmt.Fprintln(os.Stderr, "external loader blew up")
		os.Exit(3)
	},
	"empty": func() {
		os.Exit(0)
	},
}

// TestExternalSchemaHelperProcess is not a real test; the tests below
// re-execute this binary with -test.run=TestExternalSchemaHelperProcess to act
// as the atlas.hcl-declared external schema program.
func TestExternalSchemaHelperProcess(t *testing.T) {
	runExternalSchemaHelperProcess()
}

func runExternalSchemaHelperProcess() {
	if os.Getenv("GO_WANT_ATLAS_EXTERNAL_HELPER") != "1" {
		return
	}
	emit, ok := externalSchemaHelperModes[os.Getenv("ATLAS_EXTERNAL_HELPER_MODE")]
	if !ok {
		fmt.Fprintln(os.Stderr, "unknown helper mode")
		os.Exit(1)
	}
	emit()
}

// writeExternalSchemaAtlasHCL writes an atlas.hcl declaring a
// data.external_schema source backed by this test binary and returns the
// config path.
func writeExternalSchemaAtlasHCL(t *testing.T, mode string) string {
	t.Helper()
	c := qt.New(t)
	baseDir := t.TempDir()
	configPath := filepath.Join(baseDir, "atlas.hcl")
	config := fmt.Sprintf(`data "external_schema" "app" {
  program = [%s, "-test.run=TestExternalSchemaHelperProcess"]
  env     = ["GO_WANT_ATLAS_EXTERNAL_HELPER=1", "ATLAS_EXTERNAL_HELPER_MODE=%s", "GORACE=atexit_sleep_ms=0"]
}

env "dev" {
  src = data.external_schema.app.url
}
`, strconv.Quote(os.Args[0]), mode)
	c.Assert(os.WriteFile(configPath, []byte(config), 0o600), qt.IsNil) // #nosec G703 -- controlled test-only path
	return configPath
}

func TestSchemaDiffExternalSchemaSource(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	atlastest.SeedSQLiteDBAt(t, targetPath, "CREATE TABLE existing (id INTEGER PRIMARY KEY)")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "CREATE TABLE")
	c.Assert(out, qt.Contains, "ext_users")
}

func TestSchemaDiffRejectsMalformedSQLiteVirtualDropToggleBeforeExternalSource(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP", "not-a-boolean")
	configPath := writeExternalSchemaAtlasHCL(t, "fail")
	targetPath := filepath.Join(t.TempDir(), "target.db")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.ErrorMatches,
		`invalid boolean value "not-a-boolean" for PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`,
		qt.Commentf("%s", out))
	c.Assert(out, qt.Not(qt.Contains), "external loader blew up")
}

// TestSchemaDiffRunsAnExternalSchemaAsAtlasDoes pins that ptah-compat runs an
// atlas.hcl data "external_schema" program without an opt-in of its own, as
// Atlas runs it: a project that switched from Atlas does not need to learn a
// Ptah variable to keep its config working.
func TestSchemaDiffRunsAnExternalSchemaAsAtlasDoes(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset("PTAH_ALLOW_EXTERNAL_SCHEMA")(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	atlastest.SeedSQLiteDBAt(t, targetPath, "CREATE TABLE existing (id INTEGER PRIMARY KEY)")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "ext_users")
}

// TestSchemaDiffStrictCompatRefusesAnExternalSchema keeps the strict profile
// where the community binary is: it refuses the data source, and no program
// runs.
func TestSchemaDiffStrictCompatRefusesAnExternalSchema(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	atlastest.SeedSQLiteDBAt(t, targetPath, "CREATE TABLE existing (id INTEGER PRIMARY KEY)")

	_, _, err := runCompatWithPolicy(atlascompatpolicy.StrictCE(),
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.ErrorMatches, `.*data\.external_schema is not supported by the community version of Atlas.*`)
}

func TestSchemaApplyExternalSchemaSourceDryRun(t *testing.T) {
	atlastest.AllowSchemaApplyWithoutDevURL(t)
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	targetPath := filepath.Join(t.TempDir(), "target.db")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "apply",
		"--url", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
		// --auto-approve is deliberately absent: the pair is refused, by both
		// binaries, and a dry run has nothing to approve (stokaro/ptah#1231
		// case 5).
		"--dry-run",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "CREATE TABLE")
	c.Assert(out, qt.Contains, "ext_users")
	c.Assert(atlastest.SqliteHasTable(t, targetPath, "ext_users"), qt.IsFalse)
}

func TestSchemaApplyRejectsMalformedSQLiteVirtualDropToggleBeforeExternalSource(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP", "not-a-boolean")
	configPath := writeExternalSchemaAtlasHCL(t, "fail")
	targetPath := filepath.Join(t.TempDir(), "target.db")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "apply",
		"--url", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.ErrorMatches,
		`invalid boolean value "not-a-boolean" for PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`,
		qt.Commentf("%s", out))
	c.Assert(out, qt.Not(qt.Contains), "external loader blew up")
}

func TestSchemaApplyExternalSchemaSourceApplies(t *testing.T) {
	atlastest.AllowSchemaApplyWithoutDevURL(t)
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	targetPath := filepath.Join(t.TempDir(), "target.db")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "apply",
		"--url", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
		"--auto-approve",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "Schema apply completed successfully.")
	c.Assert(atlastest.SqliteHasTable(t, targetPath, "ext_users"), qt.IsTrue)
}

func TestSchemaInspectExternalSchemaSource(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	devPath := filepath.Join(t.TempDir(), "dev.db")

	out, err := atlastest.RunCompatCommand(t,
		"schema", "inspect",
		"--url", "env://src",
		"--dev-url", "sqlite://"+devPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "ext_users")
}

func TestMigrateDiffExternalSchemaSource(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "sql")
	devPath := filepath.Join(t.TempDir(), "dev.db")
	migrationsDir := filepath.Join(t.TempDir(), "migrations")

	out, err := atlastest.RunCompatCommand(t,
		"migrate", "diff", "add_ext_users",
		"--config", "file://"+configPath,
		"--env", "dev",
		"--dev-url", "sqlite://"+devPath,
		"--dir", "file://"+migrationsDir,
		"--dry-run",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "CREATE TABLE")
	c.Assert(out, qt.Contains, "ext_users")
}

func TestSchemaPlanExternalSchemaSource(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	path := writeExternalSchemaAtlasHCL(t, "sql")
	config := "file://" + filepath.ToSlash(path)
	for _, explicit := range []bool{false, true} {
		args := []string{"schema", "plan", "--config", config, "--env", "dev", "--from", "sqlite://target.db", "--dev-url", "sqlite://dev.db"}
		if explicit {
			args = append(args, "--to", "env://src", "--dry-run")
		} else {
			args = append(args, "--name", "external", "--save")
		}
		out, err := atlastest.RunCompatCommand(t, args...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	}
	out, err := atlastest.RunCompatCommand(t, "schema", "apply", "--plan", "file://external.plan.hcl", "--config", config, "--env", "dev", "--url", "sqlite://target.db", "--dev-url", "sqlite://dev.db", "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	verifyPolicySQL(c, "SELECT count(*) FROM sqlite_master WHERE name='ext_users'", "1")
}

func TestSchemaTestExternalSchemaSource(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	path := writeExternalSchemaAtlasHCL(t, "sql")
	c.Assert(os.WriteFile("case.yaml", []byte("cases:\n  - name: external\n    steps:\n      - apply_schema: true\n      - exec: \"INSERT INTO ext_users VALUES(1,'ok')\"\n"), 0o600), qt.IsNil)
	out, err := atlastest.RunCompatCommand(t, "schema", "test", "--config", "file://"+filepath.ToSlash(path), "--env", "dev", ".")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
}
func TestSchemaDiffExternalSchemaProgramFailure(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "fail")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	atlastest.SeedSQLiteDBAt(t, targetPath, "CREATE TABLE existing (id INTEGER PRIMARY KEY)")

	_, err := atlastest.RunCompatCommand(t,
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "external loader blew up")
}

func TestSchemaDiffExternalSchemaEmptyOutput(t *testing.T) {
	c := qt.New(t)
	configPath := writeExternalSchemaAtlasHCL(t, "empty")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	atlastest.SeedSQLiteDBAt(t, targetPath, "CREATE TABLE existing (id INTEGER PRIMARY KEY)")

	_, err := atlastest.RunCompatCommand(t,
		"schema", "diff",
		"--from", "sqlite://"+targetPath,
		"--config", "file://"+configPath,
		"--env", "dev",
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "produced empty output")
}
