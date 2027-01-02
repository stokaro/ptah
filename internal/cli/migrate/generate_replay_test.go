package migrate_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/migrate"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationwrite"
)

func runGenerate(args ...string) (string, error) {
	cmd := migrate.NewMigrateGenerateCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

// writeReplayFixture writes a ptah-format migration directory plus a desired
// schema file that adds one table on top of the replayed history.
func writeReplayFixture(t *testing.T) (migrationsDir, schemaPath string) {
	c := qt.New(t)
	t.Helper()
	migrationsDir = t.TempDir()
	files := map[string]string{
		"0000000001_users.up.sql":   "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"0000000001_users.down.sql": "DROP TABLE users;\n",
	}
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(migrationsDir, name), []byte(content), 0o600), qt.IsNil)
	}
	schemaPath = filepath.Join(t.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(
		"CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE TABLE orders (id INTEGER PRIMARY KEY);\n",
	), 0o600), qt.IsNil)
	return migrationsDir, schemaPath
}

func writeInterruptedReplayPublication(c *qt.C, migrationsDir string) []string {
	c.Helper()
	contents := []byte("CREATE TABLE interrupted_items (id INTEGER);\n")
	finalName := "9999999999_interrupted.up.sql"
	stagedName := ".ptah-migrate-diff-recovery-test.tmp"
	finalPath := filepath.Join(migrationsDir, finalName)
	stagedPath := filepath.Join(migrationsDir, stagedName)
	c.Assert(os.WriteFile(finalPath, contents, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(stagedPath, contents, 0o600), qt.IsNil)
	digest := sha256.Sum256(contents)
	journal := struct {
		Version    int    `json:"version"`
		CommitMode string `json:"commit_mode"`
		Entries    []struct {
			Staged string `json:"staged"`
			Final  string `json:"final"`
			Mode   string `json:"mode"`
			Digest string `json:"digest"`
		} `json:"entries"`
	}{Version: 5, CommitMode: "journal-marker"}
	journal.Entries = append(journal.Entries, struct {
		Staged string `json:"staged"`
		Final  string `json:"final"`
		Mode   string `json:"mode"`
		Digest string `json:"digest"`
	}{
		Staged: stagedName,
		Final:  finalName,
		Mode:   "exclusive-copy",
		Digest: hex.EncodeToString(digest[:]),
	})
	journalContents, err := json.Marshal(journal)
	c.Assert(err, qt.IsNil)
	journalPath := filepath.Join(
		filepath.Dir(migrationsDir),
		"."+filepath.Base(migrationsDir)+".ptah-migrate-diff.pending",
	)
	c.Assert(os.WriteFile(journalPath, journalContents, 0o600), qt.IsNil)
	return []string{finalPath, stagedPath, journalPath}
}

func TestMigrateGenerateReplayDerivesCurrentStateFromDirectory(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	devPath := filepath.Join(t.TempDir(), "dev.db")

	out, err := runGenerate(
		"--replay",
		"--dev-url", "sqlite://"+devPath,
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
		"--name", "add_orders",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "UP:")
	c.Assert(out, qt.Contains, "DOWN:")

	matches, err := filepath.Glob(filepath.Join(migrationsDir, "*_add_orders.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 1)
	upSQL, err := os.ReadFile(matches[0])
	c.Assert(err, qt.IsNil)
	// The replayed state already contains users, so only orders is created.
	c.Assert(string(upSQL), qt.Contains, `CREATE TABLE "orders"`)
	c.Assert(string(upSQL), qt.Not(qt.Contains), `CREATE TABLE "users"`)
	assertGenerateReplayDevEmpty(c, devPath)
}

func TestMigrateGenerateReplayRefusesDriftBeforeConnectingToDevDatabase(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	_, err := migratesum.WriteWithFormat(migrationsDir, "ptah")
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "0000000001_users.up.sql"),
		[]byte("CREATE TABLE tampered (id INTEGER PRIMARY KEY);\n"),
		0o600,
	), qt.IsNil)

	out, err := runGenerate(
		"--replay",
		"--dev-url", "postgres://invalid.invalid/db",
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
	)

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(err.Error(), qt.Contains, "migration sum verification failed")
	c.Assert(err.Error(), qt.Contains, "0000000001_users.up.sql")
	c.Assert(err.Error(), qt.Not(qt.Contains), "invalid.invalid")
}

func TestMigrateGenerateReplayRecoversPendingPublicationBeforeIntegrityGate(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	_, err := migratesum.WriteWithFormat(migrationsDir, "ptah")
	c.Assert(err, qt.IsNil)
	pendingPaths := writeInterruptedReplayPublication(c, migrationsDir)
	devPath := filepath.Join(t.TempDir(), "dev.db")

	out, err := runGenerate(
		"--replay",
		"--dev-url", "sqlite://"+devPath,
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
		"--name", "add_orders",
	)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	for _, path := range pendingPaths {
		_, statErr := os.Stat(path)
		c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
	}
}

// TestMigrateGenerateReplayConnectTimeoutStartsAfterDirectoryLock runs on the
// fake clock of testing/synctest. The clock moves only when every goroutine in
// the test waits, so the lock is held for the full fifteen seconds of test time
// without the test taking them, and the real time the connect spends cannot
// use up its budget however loaded the machine is.
func TestMigrateGenerateReplayConnectTimeoutStartsAfterDirectoryLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		migrationsDir, schemaPath := writeReplayFixture(t)
		devPath := filepath.Join(t.TempDir(), "dev.db")
		lockHeld := make(chan struct{})
		releaseLock := make(chan struct{})
		lockResult := make(chan error, 1)
		go func() {
			lockResult <- migrationwrite.WithMigrationDirectoryLock(
				t.Context(),
				migrationsDir,
				0,
				func(context.Context) error {
					close(lockHeld)
					<-releaseLock
					return nil
				},
			)
		}()
		<-lockHeld
		// Only the ORDER of these two durations carries the assertion: the
		// connect timeout has to be shorter than the lock is held, so a run that
		// started the clock before waiting for the lock would have spent it
		// before the lock was free.
		//
		// The budget is the only lever there is. An observable wait -- release
		// the lock once the command is seen to be waiting for it -- would not
		// test this: the assertion is that an early clock EXPIRES, so the hold
		// has to outlast the timeout, and a hold that ends as soon as the wait
		// is observed is exactly the hold that lets an early clock survive.
		//
		// On a real clock the connect itself spent the budget on a loaded
		// runner, which read as the ordering being wrong (stokaro/ptah#1749).
		// On the fake one it cannot, so the margin between the two durations
		// is only about their order.
		const (
			lockHeldFor    = 15 * time.Second
			connectTimeout = 10 * time.Second
		)
		time.AfterFunc(lockHeldFor, func() { close(releaseLock) })

		out, err := runGenerate(
			"--replay",
			"--connect-timeout", connectTimeout.String(),
			"--dev-url", "sqlite://"+devPath,
			"--migrations-dir", migrationsDir,
			"--schema-file", schemaPath,
			"--name", "add_orders",
		)

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(<-lockResult, qt.IsNil)
		c.Assert(out, qt.Contains, "UP:")
		assertGenerateReplayDevEmpty(c, devPath)
	})
}

func TestMigrateGenerateShadowRefusesDriftBeforeConnectingToTarget(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	_, err := migratesum.WriteWithFormat(migrationsDir, "ptah")
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(
		filepath.Join(migrationsDir, "0000000001_users.down.sql"),
		[]byte("DROP TABLE tampered;\n"),
		0o600,
	), qt.IsNil)

	out, err := runGenerate(
		"--db-url", "postgres://invalid.invalid/target",
		"--shadow-db", "postgres://invalid.invalid/shadow",
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
	)

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(err.Error(), qt.Contains, "migration sum verification failed")
	c.Assert(err.Error(), qt.Contains, "0000000001_users.down.sql")
	c.Assert(err.Error(), qt.Not(qt.Contains), "invalid.invalid")
}

// TestMigrateGenerateShadowRecoversPendingPublicationBeforeIntegrityGate is the
// shadow-only half of the recovery ordering the replay path already has.
//
// An interrupted publication leaves migration artifacts the recorded checksum
// does not cover, so a gate that runs before the recovery journal is processed
// refuses on a directory the recovery would have settled — and refuses it on
// every retry, because nothing else ever runs the journal. The target URL is
// unreachable on purpose: the assertion is that the run gets far enough to fail
// on the CONNECTION, with the pending artifacts already resolved, rather than
// stopping at a checksum the recovery had not yet been given a chance to fix.
func TestMigrateGenerateShadowRecoversPendingPublicationBeforeIntegrityGate(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	_, err := migratesum.WriteWithFormat(migrationsDir, "ptah")
	c.Assert(err, qt.IsNil)
	pendingPaths := writeInterruptedReplayPublication(c, migrationsDir)

	out, err := runGenerate(
		"--db-url", "postgres://invalid.invalid/target",
		"--shadow-db", "postgres://invalid.invalid/shadow",
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
	)

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(err.Error(), qt.Not(qt.Contains), "migration sum verification failed")
	c.Assert(err.Error(), qt.Contains, "invalid.invalid")
	for _, path := range pendingPaths {
		_, statErr := os.Stat(path)
		c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
	}
}

func assertGenerateReplayDevEmpty(c *qt.C, path string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+path)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var count int
	err = conn.QueryRowContext(c.Context(), `
		SELECT COUNT(*)
		FROM main.sqlite_schema
		WHERE name NOT LIKE 'sqlite_%'
	`).Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, 0)
}

func TestMigrateGenerateReplayRequiresDevURL(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)

	out, err := runGenerate(
		"--replay",
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
	)

	c.Assert(err, qt.ErrorMatches, "--dev-url is required with --replay", qt.Commentf("%s", out))
}

func TestMigrateGenerateReplayRejectsDBURL(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)

	out, err := runGenerate(
		"--replay",
		"--db-url", "sqlite://"+filepath.Join(t.TempDir(), "target.db"),
		"--dev-url", "sqlite://"+filepath.Join(t.TempDir(), "dev.db"),
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
	)

	c.Assert(err, qt.ErrorMatches, "--db-url cannot be combined with --replay: .*", qt.Commentf("%s", out))
}

func TestMigrateGenerateDevURLRequiresReplay(t *testing.T) {
	c := qt.New(t)

	out, err := runGenerate(
		"--dev-url", "sqlite://"+filepath.Join(t.TempDir(), "dev.db"),
		"--db-url", "sqlite://"+filepath.Join(t.TempDir(), "target.db"),
		"--migrations-dir", t.TempDir(),
	)

	c.Assert(err, qt.ErrorMatches, "--dev-url requires --replay", qt.Commentf("%s", out))
}

func TestMigrateGenerateQualifierRejectsUnsupportedDialect(t *testing.T) {
	c := qt.New(t)
	migrationsDir, schemaPath := writeReplayFixture(t)
	devPath := filepath.Join(t.TempDir(), "dev.db")

	out, err := runGenerate(
		"--replay",
		"--dev-url", "sqlite://"+devPath,
		"--migrations-dir", migrationsDir,
		"--schema-file", schemaPath,
		"--qualifier", "tenant",
	)

	c.Assert(err, qt.ErrorMatches, `(?s)--qualifier is not supported for dialect "sqlite": SQLite.s qualified form names an ATTACHed database.*`, qt.Commentf("%s", out))
}

func TestMigrateGenerateQualifierRejectsInvalidValue(t *testing.T) {
	c := qt.New(t)

	out, err := runGenerate(
		"--db-url", "sqlite://"+filepath.Join(t.TempDir(), "target.db"),
		"--migrations-dir", t.TempDir(),
		"--qualifier", "a.b",
	)

	c.Assert(err, qt.ErrorMatches, `invalid --qualifier "a\.b": .*`, qt.Commentf("%s", out))
}

func TestGenerateUsesProjectDevForReplay(t *testing.T) {
	for _, test := range []struct {
		name  string
		flags []string
	}{{"configured", nil}, {"explicit", []string{"--dev-url", "sqlite://dev.db"}}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile("ptah.yaml", []byte("dev: sqlite://dev.db\n"), 0o600), qt.IsNil)
			dir, schema := writeReplayFixture(t)
			out, err := runGenerate(append([]string{"--replay", "--migrations-dir", dir, "--schema-file", schema, "--name", "orders"}, test.flags...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "UP:")
		})
	}
}

// runReplay runs a replay of the directory dir, which a project of the given
// format names, over the table it creates and the schema that adds a column.
func runReplay(c *qt.C, format, command string, flags ...string) (string, error) {
	c.Helper()
	c.Chdir(c.TempDir())
	for name, text := range map[string]string{
		"s.sql":                         "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n",
		"ptah.yaml":                     "dev: sqlite://dev.db\nmigration:\n  dir: dir\n  format: " + format + "\n",
		"dir/0000000001_users.up.sql":   "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"dir/0000000001_users.down.sql": "DROP TABLE users;\n",
	} {
		c.Assert(os.MkdirAll(filepath.Dir(name), 0o700), qt.IsNil)
		c.Assert(os.WriteFile(name, []byte(text), 0o600), qt.IsNil)
	}
	cmd := root.NewRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{"migrations", command, "--replay", "--schema-file", "s.sql"}, flags...))
	err := cmd.Execute()
	return out.String(), err
}

// A plan reads the migration directory the way the generation does: in the
// format the project gives it. A format that Ptah does not read is refused,
// because the files of another tool read as something else. Those of
// golang-migrate read the same, and a plan writes nothing beside them. The flag
// replaces the format of the project.
func TestReplayReadsTheDirectoryFormatOfTheProject_HappyPath(t *testing.T) {
	for _, command := range [][]string{{"plan"}, {"generate", "--name", "named"}} {
		for _, test := range []struct {
			name, format string
			flags        []string
		}{
			{"the format of the project", "ptah", nil},
			{"the flag over the project", "goose", []string{"--dir-format", "ptah"}},
		} {
			t.Run(command[0]+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				out, err := runReplay(c, test.format, command[0], slices.Concat(command[1:], test.flags)...)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			})
		}
	}
}

func TestPlanReplaysADirectoryOfGolangMigrate(t *testing.T) {
	c := qt.New(t)
	out, err := runReplay(c, "golang-migrate", "plan")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "ADD COLUMN")
	c.Assert(out, qt.Not(qt.Contains), "CREATE TABLE")
}

func TestReplayReadsTheDirectoryFormatOfTheProject_FailurePath(t *testing.T) {
	const unknown = `unknown migration directory format "%s": expected auto, ptah, or atlas`
	tests := []struct {
		name, format, command, want string
		flags                       []string
	}{
		{"plan, goose", "goose", "plan", "--replay does not read the goose directory of the project: convert it with " +
			"ptah migrations import, and give the new directory with --migrations-dir and --dir-format ptah", nil},
		{"plan, dbmate", "dbmate", "plan", "--replay does not read the dbmate directory of the project: .*", nil},
		{"plan, no format", "goos", "plan", fmt.Sprintf(unknown, "goos"), nil},
		{"plan, the flag", "ptah", "plan", fmt.Sprintf(unknown, "golang-migrate"), []string{"--dir-format", "golang-migrate"}},
		{"generate, goose", "goose", "generate", fmt.Sprintf(unknown, "goose"), []string{"--name", "named"}},
		{"generate, golang-migrate", "golang-migrate", "generate", fmt.Sprintf(unknown, "golang-migrate"), []string{"--name", "named"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := runReplay(c, tt.format, tt.command, tt.flags...)
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

func TestGenerateIgnoresInactiveEnvironmentDefaults(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{"inspect", []string{"generate"}, "UP:"},
		{"replay", []string{"generate", "--replay"}, "UP:"},
		{"create", []string{"create", "first"}, "UP:"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			t.Setenv("PTAH_DEV_URL", "sqlite://dev.db")
			t.Setenv("PTAH_DB_URL", "sqlite://target.db")
			t.Setenv("PTAH_DIR_FORMAT", "ptah")
			t.Setenv("PTAH_EDITOR", "unused")
			dir, schema := writeReplayFixture(t)
			t.Setenv("PTAH_SCHEMA_FILE", schema)
			cmd := root.NewRootCommand()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(append(append([]string{"migrations"}, test.args...), "--migrations-dir", dir))
			c.Assert(cmd.Execute(), qt.IsNil, qt.Commentf("%s", out.String()))
			c.Assert(out.String(), qt.Contains, test.want)
		})
	}
}

func TestGenerateRefusesAtlasDirectory(t *testing.T) {
	for _, flags := range [][]string{{"--db-url", "sqlite:///:memory:"}, {"--replay", "--dev-url", "sqlite:///:memory:", "--dir-format", "atlas"}} {
		t.Run(flags[0], func(t *testing.T) {
			c := qt.New(t)
			_, schema := writeReplayFixture(t)
			dir := t.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "20251225000000_users.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
			_, err := runGenerate(append([]string{"--migrations-dir", dir, "--schema-file", schema, "--name", "orders"}, flags...)...)
			c.Assert(err, qt.ErrorMatches, ".*cannot write.*Atlas.*")
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 1)
		})
	}
}

func TestCreateDetectsAtlasAndRefreshesAfterEdit(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20251225000000_users.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	installCreateEditor(t, "-- edited")
	cmd := migrate.NewMigrateCreateCommand()
	cmd.SetArgs([]string{"orders", "--migrations-dir", dir, "--edit"})
	c.Assert(cmd.Execute(), qt.IsNil)
	files, err := filepath.Glob(filepath.Join(dir, "*_orders.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	sum, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(sum.OK(), qt.IsTrue)
}
