package migratetests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// The three versions the fixture below carries. They are named so a test can
// say which one it bounds the apply at without repeating the literal.
const (
	toVersionOne   = "20240101000001"
	toVersionTwo   = "20240101000002"
	toVersionThree = "20240101000003"
)

// writeToVersionFixture writes an Atlas-format directory of three independent
// migrations, hashed, so the apply integrity gate lets it through. Each
// migration creates its own table, which is what makes "exactly two ran"
// observable in the database rather than only in the revision table.
func writeToVersionFixture(c *qt.C) (migrationsDir, dbPath string) {
	c.Helper()
	root := c.TempDir()
	migrationsDir = filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	files := map[string]string{
		toVersionOne + "_one.sql":     "CREATE TABLE tv_one (id INTEGER PRIMARY KEY);\n",
		toVersionTwo + "_two.sql":     "CREATE TABLE tv_two (id INTEGER PRIMARY KEY);\n",
		toVersionThree + "_three.sql": "CREATE TABLE tv_three (id INTEGER PRIMARY KEY);\n",
	}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(migrationsDir, name), []byte(body), 0o600), qt.IsNil)
	}
	_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	return migrationsDir, filepath.Join(root, "live.db")
}

// TestCompatCommand_MigrateApplyToVersionAppliesBoundedPrefix is the headline
// contract of stokaro/ptah#951's `migrate apply --to-version`: the bound
// selects a prefix of the pending migrations, the rest stays pending, and the
// verb that reports state agrees with the verb that changed it.
//
// Reverted, this test does not fail on a count — it fails with
// `unknown flag: --to-version`, because the compat surface refuses the spelling
// outright.
func TestCompatCommand_MigrateApplyToVersionAppliesBoundedPrefix(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := writeToVersionFixture(c)

	stdout, _, err := atlastest.RunCompatStreams(c,
		"migrate", "apply",
		"--url", "sqlite://"+dbPath,
		"--dir", "file://"+migrationsDir,
		"--to-version", toVersionTwo,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Migrating to version "+toVersionTwo+" (2 migrations in total):\n")
	c.Assert(stdout, qt.Contains, "\n  -- 2 migrations\n")
	// Exactly two of the three ran: the third migration's table is absent.
	c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Contains, "tv_one")
	c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Contains, "tv_two")
	c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Not(qt.Contains), "tv_three")
	c.Assert(atlastest.SqliteAtlasRevisionVersions(c, dbPath), qt.DeepEquals, []string{toVersionOne, toVersionTwo})

	// The following status must agree that one migration is still pending.
	statusOut, _, statusErr := atlastest.RunCompatStreams(c,
		"migrate", "status",
		"--url", "sqlite://"+dbPath,
		"--dir", "file://"+migrationsDir,
	)
	c.Assert(statusErr, qt.IsNil)
	c.Assert(statusOut, qt.Contains, "-- Current Version: "+toVersionTwo)
	c.Assert(statusOut, qt.Contains, "-- Executed Files:  2")
	c.Assert(statusOut, qt.Contains, "-- Pending Files:   1")
	c.Assert(statusOut, qt.Contains, "Migration Status: PENDING")

	// A second bounded apply finishes the directory, so the bound is a bound
	// and not a permanent ceiling.
	finishOut, _, finishErr := atlastest.RunCompatStreams(c,
		"migrate", "apply",
		"--url", "sqlite://"+dbPath,
		"--dir", "file://"+migrationsDir,
		"--to-version", toVersionThree,
	)
	c.Assert(finishErr, qt.IsNil)
	c.Assert(finishOut, qt.Contains, "Migrating to version "+toVersionThree+" from "+toVersionTwo+" (1 migrations in total):\n")
	c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Contains, "tv_three")
}

// TestCompatCommand_MigrateApplyToVersionDryRunPreviewsTheSamePrefix pins the
// preview: a dry run must count the bounded prefix, not the whole pending set,
// and must leave the database untouched. A preview that ignored the bound would
// promise three migrations and then apply two.
func TestCompatCommand_MigrateApplyToVersionDryRunPreviewsTheSamePrefix(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := writeToVersionFixture(c)

	stdout, _, err := atlastest.RunCompatStreams(c,
		"migrate", "apply",
		"--url", "sqlite://"+dbPath,
		"--dir", "file://"+migrationsDir,
		"--to-version", toVersionTwo,
		"--dry-run",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Migrating to version "+toVersionTwo+" (2 migrations in total):\n")
	c.Assert(stdout, qt.Contains, "\n  -- 2 migrations\n")
	c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Not(qt.Contains), "tv_one")
}

func TestCompatMigrateApplyTakesTheProjectToVersion(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	atlastest.WriteAtlasApplyProjectMigration(c, "migrations", "1_first.sql", "CREATE TABLE tv_first (id INTEGER);\n")
	atlastest.WriteAtlasApplyProjectMigration(c, "migrations", "2_second.sql", "CREATE TABLE tv_second (id INTEGER);\n")
	atlastest.WriteAtlasApplyProjectSum(c, "migrations")
	dbPath, err := filepath.Abs("apply.db")
	c.Assert(err, qt.IsNil)
	writeAtlasApplyBaselineProjectConfig(c, dbPath, "    to_version = \"1\"\n")

	out, err := atlastest.RunCompatOutput("migrate", "apply", "--env", "local")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Check(atlastest.SqliteAtlasRevisionVersions(c, dbPath), qt.DeepEquals, []string{"1"})

	out, err = atlastest.RunCompatOutput("migrate", "apply", "--env", "local", "--to-version", "2")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Check(atlastest.SqliteAtlasRevisionVersions(c, dbPath), qt.DeepEquals, []string{"1", "2"})
}

// TestCompatCommand_MigrateApplyToVersionRefusals covers the three ways the
// bound can be wrong. Each row states what the invocation asks for and the
// diagnostic it must get; none of them may apply anything.
func TestCompatCommand_MigrateApplyToVersionRefusals(t *testing.T) {
	tests := []struct {
		name      string
		extraArgs func(migrationsDir string) []string
		wantErr   string
	}{
		{
			name: "non-numeric value",
			extraArgs: func(string) []string {
				return []string{"--to-version", "not-a-version"}
			},
			wantErr: `--to-version "not-a-version" is not a valid migration version.*`,
		},
		{
			name: "zero is not a version",
			extraArgs: func(string) []string {
				return []string{"--to-version", "0"}
			},
			wantErr: `--to-version must be greater than zero`,
		},
		{
			name: "bound and amount together",
			extraArgs: func(string) []string {
				return []string{"--to-version", toVersionThree, "1"}
			},
			wantErr: `--to-version and the amount argument cannot both be set`,
		},
		{
			name: "version the directory does not carry",
			extraArgs: func(string) []string {
				return []string{"--to-version", "19990101000000"}
			},
			wantErr: `.*target version 19990101000000 was not found in the migration provider`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := writeToVersionFixture(c)
			args := append([]string{
				"migrate", "apply",
				"--url", "sqlite://" + dbPath,
				"--dir", "file://" + migrationsDir,
			}, test.extraArgs(migrationsDir)...)

			_, _, err := atlastest.RunCompatStreams(c, args...)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(atlastest.CompatTableNames(c, dbPath), qt.Not(qt.Contains), "tv_one")
		})
	}
}
