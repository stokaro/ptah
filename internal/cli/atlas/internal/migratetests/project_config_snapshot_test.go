package migratetests_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/testutils"
)

func TestCompatCommandMigrateDownUsesPtahSafetySnapshot(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	projectDir := filepath.Join(dir, "project")
	migrationsDir := filepath.Join(projectDir, "migrations")
	dbPath := filepath.Join(dir, "snapshot.db")
	writeMigrateDownFixture(c, migrationsDir, dbPath)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    migration:
      pre_down_hook: `+strconv.Quote(testutils.FailingHookCommand("snapshot-hook", 8))+`
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(projectDir, "project.hcl"), []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetIn(strings.NewReader("YES\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", filepath.Join(projectDir, "project.hcl"),
		"--env", "local",
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(
		err,
		qt.ErrorMatches,
		"(?s).*down pre-flight custom command hook failed: exit status 8.*snapshot-hook.*",
	)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 1)
}

func TestCompatCommandMigrateDownPreservesPtahPathBase(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	projectDir := filepath.Join(dir, "project")
	migrationsDir := filepath.Join(dir, "migrations")
	dbPath := filepath.Join(dir, "ptah-path.db")
	writeMigrateDownFixture(c, migrationsDir, dbPath)
	c.Assert(os.MkdirAll(projectDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    migration:
      dir: ./migrations
      pre_down_hook: `+strconv.Quote(testutils.FailingHookCommand("ptah-path-hook", 8))+`
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(projectDir, "project.hcl"), []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetIn(strings.NewReader("YES\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", filepath.Join(projectDir, "project.hcl"),
		"--env", "local",
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(
		err,
		qt.ErrorMatches,
		"(?s).*down pre-flight custom command hook failed: exit status 8.*ptah-path-hook.*",
	)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 1)
}

func TestCompatCommandMigrateDownEnvironmentOverridesSafetySnapshot(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	dbPath := filepath.Join(dir, "environment.db")
	writeMigrateDownFixture(c, migrationsDir, dbPath)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    migration:
      pre_down_hook: `+strconv.Quote(testutils.FailingHookCommand("snapshot-hook", 8))+`
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_PRE_DOWN_HOOK", testutils.FailingHookCommand("environment-hook", 9))

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetIn(strings.NewReader("YES\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", "project.hcl",
		"--env", "local",
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(
		err,
		qt.ErrorMatches,
		"(?s).*down pre-flight custom command hook failed: exit status 9.*environment-hook.*",
	)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 1)
}

func TestCompatCommandMigrateDownUsesProjectDevURLForShadowVerification(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	dbPath := filepath.Join(dir, "project-dev.db")
	// The failing rollback is part of the hashed fixture rather than an edit
	// made after it: the integrity gate on `migrate down` would otherwise
	// refuse first and this test would stop measuring the dev-URL replay.
	writeMigrateDownFixtureWithRollback(c, migrationsDir, dbPath, failingRollbackSQL)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    dev: "sqlite://`+filepath.ToSlash(filepath.Join(dir, "shadow.db"))+`"
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", "project.hcl",
		"--env", "local",
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `(?s)rollback verification failed: .*no_such_table.*`)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 1)
}

func TestCompatCommandMigrateDownExplicitDirectoryOverridesUnsupportedProjectPaths(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "explicit-migrations")
	dbPath := filepath.Join(dir, "explicit-directory.db")
	writeMigrateDownFixture(c, migrationsDir, dbPath)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
  schema {
    src = ["postgres://unused/schema"]
  }
  migration {
    dir = "atlas://remote/migrations"
  }
}
`), 0o600), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetIn(strings.NewReader("YES\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", "project.hcl",
		"--env", "local",
		"--dir", "file://" + migrationsDir,
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 0)
}

func TestCompatCommandMigrateDownDirectoryEnvironmentOverridesProjectConfig(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "environment-migrations")
	dbPath := filepath.Join(dir, "directory-environment.db")
	writeMigrateDownFixture(c, migrationsDir, dbPath)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    migration:
      pre_down_hook: `+strconv.Quote(testutils.FailingHookCommand("directory-hook", 8))+`
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  url = "sqlite://`+filepath.ToSlash(dbPath)+`"
  schema {
    src = ["postgres://unused/schema"]
  }
  migration {
    dir = "atlas://remote/migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_DIR", "file://"+migrationsDir)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetIn(strings.NewReader("YES\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "down",
		"--config", "project.hcl",
		"--env", "local",
		"--to-version", "1",
	})

	err := cmd.Execute()

	c.Assert(
		err,
		qt.ErrorMatches,
		"(?s).*down pre-flight custom command hook failed: exit status 8.*directory-hook.*",
	)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "down_fmt_audit"), qt.Equals, 1)
}

func TestCompatCommandProjectConfigDefersToDirectoryEnvironment(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	configDir := filepath.Join(dir, "config-migrations")
	environmentDir := filepath.Join(dir, "environment-migrations")
	c.Assert(os.MkdirAll(configDir, 0o755), qt.IsNil)
	c.Assert(os.MkdirAll(environmentDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(configDir, "1_config.sql"),
		[]byte("CREATE TABLE config_table (id int);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(environmentDir, "1_environment.sql"),
		[]byte("CREATE TABLE environment_one (id int);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(environmentDir, "2_environment.sql"),
		[]byte("CREATE TABLE environment_two (id int);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  migration {
    dir = "file://config-migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_DIR", "file://"+environmentDir)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate", "hash",
		"--config", "project.hcl",
		"--env", "local",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "")
	_, err = os.Stat(filepath.Join(environmentDir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
}

func TestCompatCommandProjectSelectionDoesNotLeakAcrossRootReuse(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate",
		"--config", "file://missing-first.hcl",
		"--env", "first",
		"--var", "name=first",
		"--help",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	out.Reset()
	cmd.SetArgs([]string{
		"migrate", "hash",
		"--dir", "file://" + migrationsDir,
	})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
	_, err = os.Stat(filepath.Join(migrationsDir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
}

func TestCompatCommandProjectSelectionDoesNotLeakAfterArgumentValidationFailure(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"migrate",
		"--config", "file://missing-first.hcl",
		"--env", "first",
		"--var", "name=first",
		"status", "unexpected",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `unexpected positional arguments \["unexpected"\]: name the migration directory with --dir`)
	out.Reset()
	cmd.SetArgs([]string{
		"migrate", "hash",
		"--dir", "file://" + migrationsDir,
	})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
	_, err = os.Stat(filepath.Join(migrationsDir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
}

func TestCompatCommandProjectSelectionDoesNotLeakAfterFlagGroupValidationFailure(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"schema", "apply",
		"--config", "file://missing-first.hcl",
		"--env", "first",
		"--var", "name=first",
		"--file", "schema.hcl",
		"--to", "schema.sql",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `if any flags in the group \[file to\] are set none of the others can be; \[file to\] were all set`)
	out.Reset()
	cmd.SetArgs([]string{
		"schema", "inspect",
		"--url", "sqlite://" + filepath.Join(dir, "target.db"),
	})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
}

func TestCompatCommandProjectSelectionDoesNotLeakAfterCompletion(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"__complete",
		"schema", "inspect",
		"--config", "file://missing-first.hcl",
		"--env", "first",
		"--var", "name=first",
		"",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	out.Reset()
	cmd.SetArgs([]string{
		"schema", "inspect",
		"--url", "sqlite://" + filepath.Join(dir, "target.db"),
	})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
}

func TestCompatCommandProjectEnvironmentRemainsEffectiveAcrossRootReuse(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "environment-migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile("project.hcl", []byte(`env "local" {
  migration {
    dir = "file://environment-migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_CONFIG", "file://project.hcl")
	t.Setenv("PTAH_ENV", "local")

	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "hash"})

	firstErr := cmd.Execute()

	c.Assert(firstErr, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
	_, statErr := os.Stat(filepath.Join(migrationsDir, "atlas.sum"))
	c.Assert(statErr, qt.IsNil)
	out.Reset()
	cmd.SetArgs([]string{"migrate", "hash"})

	secondErr := cmd.Execute()

	c.Assert(secondErr, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
}

func TestCompatMigrateHashHelpUsesUpdatedRootWriter(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(
		filepath.Join(dir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)

	cmd := atlas.NewCompatCommand("atlas")
	var firstOut bytes.Buffer
	cmd.SetOut(&firstOut)
	cmd.SetErr(&firstOut)
	cmd.SetArgs([]string{"migrate", "hash", "--dir", "file://" + dir})

	firstErr := cmd.Execute()

	c.Assert(firstErr, qt.IsNil, qt.Commentf("%s", firstOut.String()))
	c.Assert(firstOut.String(), qt.Equals, "")
	var secondOut bytes.Buffer
	cmd.SetOut(&secondOut)
	cmd.SetErr(&secondOut)
	cmd.SetArgs([]string{"migrate", "hash", "--help"})

	secondErr := cmd.Execute()

	c.Assert(secondErr, qt.IsNil, qt.Commentf("%s", secondOut.String()))
	c.Assert(firstOut.String(), qt.Equals, "")
	c.Assert(secondOut.String(), qt.Contains, "Usage:\n  atlas migrate hash [flags]")
}

func TestCompatCommandProjectSelectionDoesNotLeakAfterRootHelp(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile("second.hcl", []byte(`env "local" {
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_CONFIG", "file://second.hcl")
	t.Setenv("PTAH_ENV", "local")

	cmd := atlas.NewCompatCommand("atlas")
	migrate, _, err := cmd.Find([]string{"migrate"})
	c.Assert(err, qt.IsNil)
	c.Assert(migrate.PersistentFlags().Set("config", "file://missing-first.hcl"), qt.IsNil)
	c.Assert(migrate.PersistentFlags().Set("env", "first"), qt.IsNil)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--help"})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil)
	out.Reset()
	cmd.SetArgs([]string{"migrate", "hash"})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
	_, err = os.Stat(filepath.Join(migrationsDir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
}

func TestCompatCommandProjectSelectionDoesNotLeakAfterRootArgumentFailure(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "1_init.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)
	c.Assert(os.WriteFile("second.hcl", []byte(`env "local" {
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)
	t.Setenv("PTAH_CONFIG", "file://second.hcl")
	t.Setenv("PTAH_ENV", "local")

	cmd := atlas.NewCompatCommand("atlas")
	migrate, _, err := cmd.Find([]string{"migrate"})
	c.Assert(err, qt.IsNil)
	c.Assert(migrate.PersistentFlags().Set("config", "file://missing-first.hcl"), qt.IsNil)
	c.Assert(migrate.PersistentFlags().Set("env", "first"), qt.IsNil)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"unexpected"})

	err = cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `unknown command "unexpected" for "atlas"`)
	out.Reset()
	cmd.SetArgs([]string{"migrate", "hash"})

	err = cmd.Execute()

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	c.Assert(out.String(), qt.Equals, "")
	_, err = os.Stat(filepath.Join(migrationsDir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
}

func TestCompatCommandDirectExecutionRefreshesContextAcrossRootReuse(t *testing.T) {
	c := qt.New(t)
	dbURL := "sqlite://" + filepath.Join(t.TempDir(), "target.db")
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"schema", "inspect", "--url", dbURL})

	err := cmd.ExecuteContext(context.Background())

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
	out.Reset()
	canceledContext, cancel := context.WithCancel(context.Background())
	cancel()
	cmd.SetArgs([]string{"schema", "inspect", "--url", dbURL})

	err = cmd.ExecuteContext(canceledContext)

	// The second run reads the context it was given: the first one succeeded
	// against the same URL, so only the cancellation can stop this one. What it
	// reports is the cancellation, because that is what the operator did, and
	// the sentence whichever call noticed it answered with stays reachable
	// through the cause (docs/exit_codes.md).
	c.Assert(err, qt.ErrorMatches, `canceled`)
	c.Assert(err, qt.ErrorIs, context.Canceled)
}

func TestFormattedRollbackHonorsPreflight(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	t.Cleanup(server.Close)
	for _, test := range []struct {
		name, env, value, reason string
		format                   []string
	}{
		{"shell", "PTAH_PRE_DOWN_HOOK", testutils.FailingHookCommand("abort-down", 9), "abort-down", []string{"--format", "{{ .Target }}"}},
		{"implicit format", "PTAH_PRE_DOWN_HOOK", testutils.FailingHookCommand("abort-down", 9), "abort-down", nil},
		{"statement timeout", "PTAH_STATEMENT_TIMEOUT", "bogus", "bogus", nil},
		{"webhook", "PTAH_WEBHOOK", server.URL, "webhook", nil},
		{"postgres backup", "PTAH_PG_DUMP_TO", t.TempDir(), "(?i:postgres|pg_dump)", nil},
		{"mysql backup", "PTAH_MYSQLDUMP_TO", t.TempDir(), "(?i:mysql)", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			migrations := filepath.Join(dir, "migrations")
			db := filepath.Join(dir, "target.db")
			writeMigrateDownFixture(c, migrations, db)
			t.Setenv(test.env, test.value)
			t.Setenv("PTAH_FORMAT", "{{ .Target }}")
			cmd := atlas.NewCompatCommand("atlas")
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(append([]string{"migrate", "down", "--to-version", "1", "--url", atlasurl.SQLiteURLFromPath(db), "--dir", "file://" + filepath.ToSlash(migrations)}, test.format...))
			err := cmd.Execute()
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.reason+".*", qt.Commentf("%s", out.String()))
			c.Assert(atlastest.SqliteTableCount(c, db, "down_fmt_audit"), qt.Equals, 1)
		})
	}
}

func TestFormattedRollbackMergesPtahSettings(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	db := filepath.Join(dir, "target.db")
	writeMigrateDownFixture(c, filepath.Join(dir, "migrations"), db)
	c.Assert(os.Mkdir("project", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("project", "atlas.hcl"), []byte("env \"local\" {}\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("ptah.yaml", []byte(`env:
  local:
    url: `+strconv.Quote(atlasurl.SQLiteURLFromPath(db))+`
    migration:
      dir: ./migrations
      pre_down_hook: `+strconv.Quote(testutils.FailingHookCommand("snapshot-hook", 8))+"\n"), 0o600), qt.IsNil)
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "down", "--config", "project/atlas.hcl", "--env", "local", "--to-version", "1", "--format", "{{ .Target }}"})
	err := cmd.Execute()
	c.Assert(err, qt.ErrorMatches, "(?s).*exit status 8.*snapshot-hook.*", qt.Commentf("%s", out.String()))
	c.Assert(atlastest.SqliteTableCount(c, db, "down_fmt_audit"), qt.Equals, 1)
}
