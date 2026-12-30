package migrate_test

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/migrate"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/migration/safety"
)

func TestMigrateGenerateCommandExposesShadowDBFlag(t *testing.T) {
	c := qt.New(t)

	cmd := migrate.NewMigrateGenerateCommand()

	c.Assert(cmd.Name(), qt.Equals, "generate")
	c.Assert(cmd.Flags().Lookup("shadow-db"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("migrations-dir"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("config"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("env"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("migrations-table"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("revision-format"), qt.IsNotNil)
}

func TestMigrateGenerateUsesAndReportsThePairedFileName_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		description string
		stem        string
		warning     string
	}{
		{name: "hyphens", description: "declarative-delete-field", stem: "declarative-delete-field"},
		{name: "underscores", description: "declarative_delete_field", stem: "declarative_delete_field"},
		{name: "spaces", description: "declarative delete field", stem: "declarative_delete_field"},
		{
			name:        "case",
			description: "Create-Widgets",
			stem:        "create-widgets",
			warning:     "warning: migration name \"Create-Widgets\" is written as \"create-widgets\" in file names\n",
		},
		{
			name:        "case and punctuation",
			description: "Fix-Bug.v2",
			stem:        "fix-bugv2",
			warning:     "warning: migration name \"Fix-Bug.v2\" is written as \"fix-bugv2\" in file names\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			t.Chdir(dir)
			schemaFile := filepath.Join(dir, "schema.sql")
			migrations := filepath.Join(dir, "migrations")
			c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE t (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
			var stderr bytes.Buffer
			cmd := migrate.NewMigrateGenerateCommand()
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{
				"--db-url", atlasurl.SQLiteURLFromPath(filepath.Join(dir, "current.db")),
				"--schema-file", schemaFile,
				"--migrations-dir", migrations,
				"--name", test.description,
			})

			err := cmd.Execute()

			c.Assert(err, qt.IsNil)
			files, err := filepath.Glob(filepath.Join(migrations, "*.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 2)
			prefix := `[0-9]{10}_` + regexp.QuoteMeta(test.stem)
			c.Assert(filepath.Base(files[0]), qt.Matches, prefix+`\.down\.sql`)
			c.Assert(filepath.Base(files[1]), qt.Matches, prefix+`\.up\.sql`)
			c.Assert(stderr.String(), qt.Equals, test.warning)
		})
	}
}

func TestMigrateGenerateRefusesAnEmptyFilenameStemBeforeReplay_FailurePath(t *testing.T) {
	tests := []struct {
		name        string
		description string
		want        string
	}{
		{name: "explicitly empty", want: "migration name is required"},
		{name: "punctuation", description: "!!!", want: "migration name must contain letters, digits, underscores, or hyphens"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			t.Chdir(dir)
			migrations := filepath.Join(dir, "migrations")
			cmd := migrate.NewMigrateGenerateCommand()
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(&bytes.Buffer{})
			cmd.SetArgs([]string{
				"--replay",
				"--dev-url", "postgres://127.0.0.1:1/unreachable",
				"--migrations-dir", migrations,
				"--name", test.description,
			})

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, test.want)
			_, err = os.Stat(migrations)
			c.Assert(os.IsNotExist(err), qt.IsTrue)
		})
	}
}

// TestMigrateGenerateRefusesAnUnknownRevisionFormatFailure refuses a revision
// format `migrations up` would refuse too, before the plan reads the database.
// Read as the native format, a typo would leave an Atlas-format revision table
// in the comparison, and the plan would drop it.
func TestMigrateGenerateRefusesAnUnknownRevisionFormatFailure(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	t.Chdir(root)

	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetArgs([]string{
		"--db-url", "sqlite://" + filepath.ToSlash(filepath.Join(root, "app.db")),
		"--migrations-dir", filepath.Join(root, "migrations"),
		"--revision-format", "atlass",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `unknown revision table format "atlass": expected ptah or atlas`)
	_, statErr := os.Stat(filepath.Join(root, "app.db"))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestMigrateGenerateProjectConfigPrecedence(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "ptah.yaml"), []byte("migrate:\n  generate:\n    shadow_db: postgres://localhost/ptah_shadow\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`env "local" {
  dev = "postgres://localhost/atlas_shadow"
}
`), 0o600), qt.IsNil)

	originalWD, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	defer func() {
		c.Assert(os.Chdir(originalWD), qt.IsNil)
	}()

	cmd := migrate.NewMigrateGenerateCommand()
	c.Assert(cmd.ParseFlags([]string{"--shadow-db", "postgres://localhost/flag_shadow"}), qt.IsNil)
	flagShadow, err := cmd.Flags().GetString("shadow-db")
	c.Assert(err, qt.IsNil)
	cfg, err := dbcli.LoadProjectConfig(cmd, "")
	c.Assert(err, qt.IsNil)

	shadowDB := dbcli.EffectiveString(
		cmd,
		"shadow-db",
		flagShadow,
		cfg.StringValue(projectconfig.StringDevURL),
	)

	c.Assert(shadowDB, qt.Equals, "postgres://localhost/flag_shadow")

	cmd = migrate.NewMigrateGenerateCommand()
	c.Assert(cmd.ParseFlags([]string{"--env", "local"}), qt.IsNil)
	cfg, err = dbcli.LoadProjectConfig(cmd, "")
	c.Assert(err, qt.IsNil)
	shadowDB = dbcli.EffectiveString(
		cmd,
		"shadow-db",
		"",
		cfg.StringValue(projectconfig.StringDevURL),
	)
	c.Assert(shadowDB, qt.Equals, "postgres://localhost/atlas_shadow")

	// With no --env the atlas.hcl env is not selected, so the ptah.yaml
	// top-level value is the one left.
	cmd = migrate.NewMigrateGenerateCommand()
	cfg, err = dbcli.LoadProjectConfig(cmd, "")
	c.Assert(err, qt.IsNil)
	shadowDB = dbcli.EffectiveString(
		cmd,
		"shadow-db",
		"",
		cfg.StringValue(projectconfig.StringDevURL),
	)
	c.Assert(shadowDB, qt.Equals, "postgres://localhost/ptah_shadow")
}

func TestMigratePlanCommandRejectsAtlasApplyAtRoot(t *testing.T) {
	c := qt.New(t)

	cmd := migrate.NewMigrateCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"apply"})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `unexpected positional arguments \["apply"\]`)
}

func TestMigrateGenerateJSONReportWritesSiblingSafetyArtifact(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaFile := filepath.Join(dir, "schema.sql")
	migrationsDir := filepath.Join(dir, "migrations")
	c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	var stdout, stderr bytes.Buffer
	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--schema-file", schemaFile,
		"--db-url", "sqlite:///" + filepath.Join(dir, "ptah.db"),
		"--migrations-dir", migrationsDir,
		"--name", "init",
		"--report", "json",
	})

	err := cmd.Execute()
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))

	reportFiles, err := filepath.Glob(filepath.Join(migrationsDir, "*_init.safety.json"))
	c.Assert(err, qt.IsNil)
	c.Assert(reportFiles, qt.HasLen, 1)
	c.Assert(stdout.String(), qt.Contains, "REPORT: ")
	c.Assert(stdout.String(), qt.Contains, filepath.Base(reportFiles[0]))

	rawReport, err := os.ReadFile(reportFiles[0])
	c.Assert(err, qt.IsNil)
	var report safety.Report
	c.Assert(json.Unmarshal(rawReport, &report), qt.IsNil)
	c.Assert(report.Highest, qt.Equals, safety.Safe)
	c.Assert(report.Destructive, qt.IsFalse)
	c.Assert(report.Assessments, qt.HasLen, 1)
}

func TestMigrateGenerateValidatesSQLiteToggleBeforeMigrationsDirectoryPath(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP", "not-a-boolean")

	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetArgs([]string{
		"--db-url", "sqlite://" + filepath.Join(root, "target.db"),
		"--migrations-dir", "../outside",
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches,
		`invalid boolean value "not-a-boolean" for PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP`)
}

func TestMigrateGenerateDoesNotValidateSQLiteToggleForPostgresPathFailure(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP", "not-a-boolean")

	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetArgs([]string{
		"--db-url", "postgres://localhost/ptah",
		"--migrations-dir", filepath.Join(root, "migrations"),
	})

	err := cmd.Execute()

	// The run fails for a PostgreSQL reason -- there is no server on that URL
	// -- and that IS the claim: a malformed SQLite toggle is not validated on a
	// path that never reaches SQLite.
	//
	// Reading the toggle's absence off a path refusal instead, with
	// "--migrations-dir ../outside" short-circuiting the run before the
	// connection, leans on a guard stokaro/ptah#1622 removed -- and on an
	// unrelated one at that, which passes for any early failure at all.
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), sqlitevirtual.AllowDropEnvVar)
}

// TestMigrateGenerateResolvesADockerDevURL covers stokaro/ptah#1701.
//
// `--dev-url docker://…` handed straight to the connector answers
// `unsupported database dialect: docker` — naming a dialect the user never
// wrote, for the native spelling of a workflow ptah-compat migrate diff
// provisions for.
//
// The container runtime is pointed at a socket that does not exist, so the run
// stops at the provisioner's own refusal, naming the runtime, and starts no
// container. That refusal is what proves the value reached the provisioner;
// only the unprovisioned route can produce the dialect error. With a reachable
// runtime the run would start a database server, which is the integration
// suite's job (integration/devdocker_provision_e2e_test.go), and takes most of
// a minute on a remote daemon.
func TestMigrateGenerateResolvesADockerDevURL(t *testing.T) {
	c := qt.New(t)
	t.Setenv("DOCKER_HOST", "unix:///tmp/ptah-migrate-no-such-socket.sock")
	dir := t.TempDir()
	c.Assert(os.MkdirAll(filepath.Join(dir, "models"), 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "models", "models.go"), []byte(`package models

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int64
}
`), 0o600), qt.IsNil)

	cmd := migrate.NewMigrateGenerateCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"--root-dir", filepath.Join(dir, "models"),
		"--migrations-dir", filepath.Join(dir, "migrations"),
		"--dev-url", "docker://postgres/18/dev",
		"--replay",
		"--name", "init",
	})

	err := cmd.Execute()

	// The runtime's half of the sentence is the docker client's, so only the
	// provisioner's half is matched. A machine with no docker client gets the
	// provisioner's other refusal, which proves the same route.
	c.Assert(err, qt.ErrorMatches, `(?s)a docker:// dev database URL needs a (running )?container runtime, .*`)
	c.Assert(out.String(), qt.Not(qt.Contains), "unsupported database dialect: docker")
}

// A nil file set is the no-change case, and saying nothing at all about it --
// exit 0, zero bytes, no files -- makes a success indistinguishable from a
// command that never ran. That matters most for the outcome this verb has most
// often: run after every schema edit, most runs have nothing to do
// (stokaro/ptah#2083).
func TestMigrateGenerateSaysThereWasNothingToGenerate(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	schemaFile := filepath.Join(dir, "schema.sql")
	migrationsDir := filepath.Join(dir, "migrations")
	database := "sqlite:///" + filepath.Join(dir, "ptah.db")
	c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	first := generateOnce(c, schemaFile, database, migrationsDir)
	c.Assert(first, qt.Contains, "Generated migration files for",
		qt.Commentf("the control: the first run has something to write"))

	// The database is untouched by generate, so the second run against the same
	// empty database plans the same migration. Applying it is what makes the
	// two sides equal, and the SQL is what the first run wrote.
	applyGeneratedMigrations(c, migrationsDir, filepath.Join(dir, "ptah.db"))

	second := generateOnce(c, schemaFile, database, migrationsDir)

	c.Assert(second, qt.Contains, "no migration files generated")
	c.Assert(second, qt.Not(qt.Contains), "Generated migration files for")
}

// generateOnce runs the command and returns what it wrote to stdout.
func generateOnce(c *qt.C, schemaFile, database, migrationsDir string) string {
	c.Helper()
	var stdout, stderr bytes.Buffer
	cmd := migrate.NewMigrateGenerateCommand()
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"--schema-file", schemaFile,
		"--db-url", database,
		"--migrations-dir", migrationsDir,
		"--name", "init",
	})

	c.Assert(cmd.Execute(), qt.IsNil, qt.Commentf("stderr:\n%s", stderr.String()))
	return stdout.String()
}

// applyGeneratedMigrations runs every generated up-migration against the file,
// so the next comparison finds nothing to do.
func applyGeneratedMigrations(c *qt.C, migrationsDir, databaseFile string) {
	c.Helper()
	database, err := sql.Open("sqlite", databaseFile)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = database.Close() })

	files, err := filepath.Glob(filepath.Join(migrationsDir, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(len(files) > 0, qt.IsTrue)
	sort.Strings(files)
	for _, file := range files {
		statements, readErr := os.ReadFile(file)
		c.Assert(readErr, qt.IsNil)
		_, execErr := database.Exec(string(statements))
		c.Assert(execErr, qt.IsNil, qt.Commentf("file: %s", file))
	}
}

func TestMigrateGenerateRejectsInvalidFlagsBeforeDocker(t *testing.T) {
	t.Setenv("DOCKER_HOST", "unix:///tmp/ptah-migrate-no-such-socket.sock")
	dir := t.TempDir()
	replay := []string{"--replay", "--dev-url", "docker://postgres/16/dev"}
	target := append(slices.Clone(replay), "--migrations-dir", dir)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"directory", replay, "migrations directory is required"},
		{"timeout", append(target, "--connect-timeout", "bogus"), "invalid --connect-timeout value \"bogus\""},
		{"exclude", append(target, "--exclude", "["), "invalid --exclude: invalid Atlas exclude glob \"[\""},
		{"format", append(target, "--migration-format", "bogus"), "migration format \"bogus\" is not one"},
		{"directory format", append(target, "--dir-format", "bogus"), "unknown migration directory format \"bogus\""},
		{"schema", []string{"--replay", "--dev-url", "docker://mysql/8/dev", "--migrations-dir", dir, "--schemas", "other"}, "URL is limited to database \"dev\""},
		{"shadow", []string{"--db-url", "sqlite://local.db", "--shadow-db", "docker://postgres/16/dev", "--migrations-dir", dir, "--connect-timeout", "bogus"}, "invalid --connect-timeout value \"bogus\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := migrate.NewMigrateGenerateCommand()
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			cmd.SetArgs(append([]string{"--schema-file", "s.sql"}, tc.args...))
			err := cmd.Execute()
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, tc.want)
		})
	}
}
