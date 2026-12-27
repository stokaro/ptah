package migrateup

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/internal/testutils"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// TestMigrateUp_VerifySumAbortsOnDriftBeforeConnecting exercises the
// --verify-sum gate: on a drifted migrations directory the command must fail
// on the integrity check before ever touching the database, so a bogus,
// unreachable --db-url is never dialed.
//
// The command uses package-global flag state, so command-level tests reset the
// relevant flag values before and after execution.
func TestMigrateUp_VerifySumAbortsOnDriftBeforeConnecting(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	write := func(name, content string) {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	write("0000000001_init.up.sql", "CREATE TABLE t (id INT);\n")
	write("0000000001_init.down.sql", "DROP TABLE t;\n")
	_, err := migratesum.Write(dir)
	c.Assert(err, qt.IsNil)

	// Tamper with an already-hashed migration so the directory drifts.
	write("0000000001_init.up.sql", "CREATE TABLE t (id BIGINT);\n")

	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	c.Assert(cmd.Flag(migrationLockTimeoutFlag), qt.IsNotNil)
	c.Assert(cmd.Flag(txModeFlag), qt.IsNotNil)
	c.Assert(cmd.Flag(cliobs.LogFormatFlagName), qt.IsNotNil)
	c.Assert(cmd.Flag(cliobs.LogLevelFlagName), qt.IsNotNil)
	c.Assert(cmd.Flag(cliobs.MetricsAddrFlagName), qt.IsNotNil)

	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{
		"--db-url", "mysql://u@tcp(127.0.0.1:1)/db", // unreachable; must never be dialed
		"--migrations-dir", dir,
		"--verify-sum",
	})

	err = cmd.Execute()
	c.Assert(err, qt.IsNotNil)
	c.Assert(err, qt.ErrorMatches, "(?s).*migration sum verification failed.*")
	c.Assert(err, qt.ErrorMatches, "(?s).*changed: 0000000001_init.up.sql.*",
		qt.Commentf("the drift diagnostic identifies the tampered file"))
}

func TestLintPendingDestructiveScansOnlyPendingVersions(t *testing.T) {
	c := qt.New(t)

	fsys := fstest.MapFS{
		"0000000001_old.up.sql":   &fstest.MapFile{Data: []byte("DROP TABLE old_data;\n")},
		"0000000001_old.down.sql": &fstest.MapFile{Data: []byte("CREATE TABLE old_data (id INT);\n")},
		"0000000002_next.up.sql": &fstest.MapFile{Data: []byte(`ALTER TABLE users DROP COLUMN legacy;
DROP TYPE old_status;
DROP POLICY tenant_isolation ON accounts;
TRUNCATE TABLE audit_log;
ALTER TABLE accounts DISABLE ROW LEVEL SECURITY;
ALTER TABLE ledger NO FORCE ROW LEVEL SECURITY;
`)},
		"0000000002_next.down.sql": &fstest.MapFile{
			Data: []byte("ALTER TABLE users ADD COLUMN legacy TEXT;\n"),
		},
	}

	findings, err := lintPendingDestructive(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{2}}, "postgres", "")
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 6)
	c.Assert(
		[]string{findings[0].Rule, findings[1].Rule, findings[2].Rule, findings[3].Rule, findings[4].Rule, findings[5].Rule},
		qt.DeepEquals,
		[]string{"destructive/drop-column", "destructive/drop-object", "destructive/drop-object", "destructive/truncate-table", "security/disable-row-level-security", "security/no-force-row-level-security"},
	)
	c.Assert(findings[0].File, qt.Equals, "0000000002_next.up.sql")
}

func TestLintPendingDestructiveHonorsLintConfigSeverityAndDisable(t *testing.T) {
	c := qt.New(t)

	fsys := fstest.MapFS{
		lint.ConfigFileName: &fstest.MapFile{Data: []byte(`disabled-rules:
  - destructive/drop-column
rules:
  data-dependent/alter-column-type:
    severity: warning
`)},
		"0000000001_change_type.up.sql": &fstest.MapFile{
			Data: []byte("ALTER TABLE users ALTER COLUMN email TYPE VARCHAR(512);\n"),
		},
		"0000000001_change_type.down.sql": &fstest.MapFile{Data: []byte("-- restore\n")},
		"0000000002_drop_column.up.sql": &fstest.MapFile{
			Data: []byte("ALTER TABLE users DROP COLUMN legacy;\n"),
		},
		"0000000002_drop_column.down.sql": &fstest.MapFile{Data: []byte("-- restore\n")},
		"0000000003_drop_table.up.sql": &fstest.MapFile{
			Data: []byte("DROP TABLE audit_log;\n"),
		},
		"0000000003_drop_table.down.sql": &fstest.MapFile{Data: []byte("-- restore\n")},
	}

	findings, err := lintPendingDestructive(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1, 2}}, "postgres", "")
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 0,
		qt.Commentf("data-dependent/alter-column-type is warning-grade and destructive/drop-column is disabled by config"))

	findings, err = lintPendingDestructive(c.Context(), builtintest.Runtime(), fsys, migrationlintgate.Pending{Versions: []int64{1, 2, 3}}, "postgres", "")
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, "destructive/drop-table")
}

func TestMigrateUpCommandPreflightHookAbortPreventsMigration(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	writeMigrateUpFile(c, dir, "0000000001_create_guarded.up.sql", "CREATE TABLE guarded (id INTEGER PRIMARY KEY);\n")
	writeMigrateUpFile(c, dir, "0000000001_create_guarded.down.sql", "DROP TABLE guarded;\n")

	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "ptah.db"))
	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{
		"--db-url", dbURL,
		"--migrations-dir", dir,
		"--pre-up-hook", testutils.FailingHookCommand("backup refused", 7),
	})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, "(?s).*up pre-flight custom command hook failed: exit status 7\nbackup refused")

	conn, err := dbschema.ConnectToDatabase(context.Background(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	var count int
	err = conn.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'guarded'").Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, 0)
}

func TestMigrateUpCommandReadsPreflightHookFromConfig(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	writeMigrateUpFile(c, dir, "0000000001_create_config_guarded.up.sql", "CREATE TABLE config_guarded (id INTEGER PRIMARY KEY);\n")
	writeMigrateUpFile(c, dir, "0000000001_create_config_guarded.down.sql", "DROP TABLE config_guarded;\n")
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "ptah.db"))
	configPath := filepath.Join(t.TempDir(), "ptah.yaml")
	config := fmt.Appendf(nil, `url: %s
migration:
  dir: %s
  pre_up_hook: %q
`, dbURL, dir, testutils.FailingHookCommand("config backup refused", 9))
	c.Assert(os.WriteFile(configPath, config, 0o600), qt.IsNil)

	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--config", configPath})
	// The native root attaches this policy for --allow-config-exec.
	cmd.SetContext(projectconfig.AllowConfiguredPrograms(t.Context()))

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, "(?s).*up pre-flight custom command hook failed: exit status 9\nconfig backup refused")
}

// migrateUpHookFixture writes one migration and a ptah.yaml naming its
// database and directory, with extra appended under `migration:`, and returns
// the config and database paths.
func migrateUpHookFixture(c *qt.C, extra string) (configPath, dbPath string) {
	c.Helper()
	dir := c.TempDir()
	writeMigrateUpFile(c, dir, "0000000001_create_config_guarded.up.sql", "CREATE TABLE config_guarded (id INTEGER PRIMARY KEY);\n")
	writeMigrateUpFile(c, dir, "0000000001_create_config_guarded.down.sql", "DROP TABLE config_guarded;\n")
	dbPath = filepath.Join(c.TempDir(), "ptah.db")
	configPath = filepath.Join(c.TempDir(), "ptah.yaml")
	config := fmt.Sprintf("url: %s\nmigration:\n  dir: %s\n%s", atlasurl.SQLiteURLFromPath(dbPath), dir, extra)
	c.Assert(os.WriteFile(configPath, []byte(config), 0o600), qt.IsNil)
	return configPath, dbPath
}

// TestMigrateUpCommandRefusesAConfiguredHookWithoutPermission pins that a
// pre_up_hook in ptah.yaml is repository-controlled shell: without the program
// policy's permission the command refuses it before it opens the database, so
// the hook never starts.
func TestMigrateUpCommandRefusesAConfiguredHookWithoutPermission(t *testing.T) {
	c := qt.New(t)
	configPath, dbPath := migrateUpHookFixture(c,
		fmt.Sprintf("  pre_up_hook: %q\n", testutils.FailingHookCommand("config backup refused", 9)))
	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--config", configPath})
	cmd.SetContext(execpolicy.With(t.Context(), execpolicy.Policy{OptIn: "pass --allow-config-exec"}))

	err := cmd.Execute()

	c.Assert(err, qt.ErrorIs, execpolicy.ErrRefused)
	c.Assert(err, qt.ErrorMatches, "ptah.yaml migration.pre_up_hook runs .*: a program named in a project file does not run without permission; pass --allow-config-exec to run it")
	// SQLite creates the file when the database is opened.
	_, statErr := os.Stat(dbPath)
	c.Assert(statErr, qt.ErrorIs, fs.ErrNotExist)
}

// TestMigrateUpCommandRunsAFlagHookWithoutPermission is the other side: a hook
// the operator passes is a command of their own and needs no second
// permission.
func TestMigrateUpCommandRunsAFlagHookWithoutPermission(t *testing.T) {
	c := qt.New(t)
	configPath, _ := migrateUpHookFixture(c, "")
	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--config", configPath, "--" + preUpHookFlag, testutils.FailingHookCommand("flag backup refused", 9)})
	cmd.SetContext(execpolicy.With(t.Context(), execpolicy.Policy{OptIn: "pass --allow-config-exec"}))

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, "(?s).*up pre-flight custom command hook failed: exit status 9\nflag backup refused")
}

func TestMigrateUpCommandReadsTxModeFromConfig(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	tableName := "tx_mode_config_keeps_partial_body"
	writeMigrateUpFile(c, dir, "0000000001_partial.up.sql", fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY);
INSERT INTO missing_tx_mode_config_table (id) VALUES (1);
`, tableName))
	writeMigrateUpFile(c, dir, "0000000001_partial.down.sql", fmt.Sprintf("DROP TABLE %s;\n", tableName))
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "ptah.db"))
	configPath := filepath.Join(t.TempDir(), "ptah.yaml")
	config := fmt.Appendf(nil, `url: %s
migration:
  dir: %s
  tx_mode: none
`, dbURL, dir)
	c.Assert(os.WriteFile(configPath, config, 0o600), qt.IsNil)

	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--config", configPath})

	err := cmd.Execute()

	c.Assert(err, qt.IsNotNil)
	c.Assert(sqliteMigrateUpTableExists(c, dbURL, tableName), qt.IsTrue)
}

func TestMigrateUpCommandTxModeFlagOverridesConfig(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	tableName := "tx_mode_flag_rolls_back_body"
	writeMigrateUpFile(c, dir, "0000000001_partial.up.sql", fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY);
INSERT INTO missing_tx_mode_flag_table (id) VALUES (1);
`, tableName))
	writeMigrateUpFile(c, dir, "0000000001_partial.down.sql", fmt.Sprintf("DROP TABLE %s;\n", tableName))
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "ptah.db"))
	configPath := filepath.Join(t.TempDir(), "ptah.yaml")
	config := fmt.Appendf(nil, `url: %s
migration:
  dir: %s
  tx_mode: none
`, dbURL, dir)
	c.Assert(os.WriteFile(configPath, config, 0o600), qt.IsNil)

	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--config", configPath, "--tx-mode", "file"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNotNil)
	c.Assert(sqliteMigrateUpTableExists(c, dbURL, tableName), qt.IsFalse)
}

func TestMigrateUpCommandDryRunSkipsPreflightSideEffects(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	writeMigrateUpFile(c, dir, "0000000001_create_dry_guarded.up.sql", "CREATE TABLE dry_guarded (id INTEGER PRIMARY KEY);\n")
	writeMigrateUpFile(c, dir, "0000000001_create_dry_guarded.down.sql", "DROP TABLE dry_guarded;\n")
	dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "ptah.db"))

	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{
		"--db-url", dbURL,
		"--migrations-dir", dir,
		"--dry-run",
		"--pre-up-hook", testutils.FailingHookCommand("should not run", 97),
		"--pg-dump-to", filepath.Join(t.TempDir(), "pg"),
		"--mysqldump-to", filepath.Join(t.TempDir(), "mysql"),
		"--webhook", "https://ops.example/hooks/ptah",
	})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
}

func TestDatabaseURLPasswordsForTest(t *testing.T) {
	c := qt.New(t)

	c.Assert(databaseURLPasswordsForTest("postgres://user:secret@example.test/db"), qt.DeepEquals, []string{"secret"})
	c.Assert(databaseURLPasswordsForTest("postgres://user:@example.test/db"), qt.IsNil)
	c.Assert(databaseURLPasswordsForTest("postgres://user@example.test/db"), qt.IsNil)
	c.Assert(databaseURLPasswordsForTest(":"), qt.IsNil)
}

func writeMigrateUpFile(c *qt.C, dir, name, content string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
}

func sqliteMigrateUpTableExists(c *qt.C, dbURL, tableName string) bool {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	var count int
	err = conn.QueryRow(
		"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
		tableName,
	).Scan(&count)
	c.Assert(err, qt.IsNil)
	return count > 0
}

func databaseURLPasswordsForTest(dbURL string) []string {
	parsed, err := url.Parse(dbURL)
	if err != nil || parsed.User == nil {
		return nil
	}
	password, ok := parsed.User.Password()
	if !ok || password == "" {
		return nil
	}
	return []string{password}
}

func resetMigrateUpCommandForTest(c *qt.C, cmd interface{ Flag(string) *pflag.Flag }) {
	c.Helper()
	setMigrateUpFlagForTest(c, cmd, dbURLFlag, "")
	setMigrateUpFlagForTest(c, cmd, migrationsFlag, "")
	setMigrateUpFlagForTest(c, cmd, dryRunFlag, "false")
	setMigrateUpFlagForTest(c, cmd, verboseFlag, "false")
	setMigrateUpFlagForTest(c, cmd, verifySumFlag, "false")
	setMigrateUpFlagForTest(c, cmd, dirFormatFlag, string(migrationfile.DirFormatAuto))
	setMigrateUpFlagForTest(c, cmd, atlasEnvFlag, "")
	setMigrateUpFlagForTest(c, cmd, execOrderFlag, string(migrator.ExecOrderLinear))
	setMigrateUpFlagForTest(c, cmd, txModeFlag, string(migrator.MigrationTxModeFile))
	setMigrateUpFlagForTest(c, cmd, migrationLockTimeoutFlag, "")
	setMigrateUpFlagForTest(c, cmd, lockTimeoutFlag, "")
	setMigrateUpFlagForTest(c, cmd, statementTimeoutFlag, "")
	setMigrateUpFlagForTest(c, cmd, allowDestructiveFlag, "false")
	setMigrateUpFlagForTest(c, cmd, preUpHookFlag, "")
	setMigrateUpFlagForTest(c, cmd, pgDumpToFlag, "")
	setMigrateUpFlagForTest(c, cmd, mySQLDumpToFlag, "")
	setMigrateUpFlagForTest(c, cmd, webhookFlag, "")
	setMigrateUpFlagForTest(c, cmd, cliobs.LogFormatFlagName, "text")
	setMigrateUpFlagForTest(c, cmd, cliobs.LogLevelFlagName, "info")
	setMigrateUpFlagForTest(c, cmd, cliobs.MetricsAddrFlagName, "")
	setMigrateUpFlagForTest(c, cmd, dbcli.ConfigFlagName, "")
	setMigrateUpFlagForTest(c, cmd, dbcli.EnvFlagName, "")
	setMigrateUpFlagForTest(c, cmd, dbcli.MigrationsSchemaFlagName, "")
	setMigrateUpFlagForTest(c, cmd, dbcli.MigrationsTableFlagName, "")
	setMigrateUpFlagForTest(c, cmd, dbcli.RevisionTableFormatFlagName, string(migrator.RevisionTableFormatPtah))
	setMigrateUpFlagForTest(c, cmd, dbcli.ConnectTimeoutFlagName, dbcli.DefaultConnectTimeout.String())
}

func setMigrateUpFlagForTest(c *qt.C, cmd interface{ Flag(string) *pflag.Flag }, name, value string) {
	c.Helper()
	flag := cmd.Flag(name)
	c.Assert(flag, qt.IsNotNil, qt.Commentf("flag %s", name))
	c.Assert(flag.Value.Set(value), qt.IsNil)
	flag.Changed = false
}

func TestMigrateUp_RefusesConflictingSumBeforeConnecting(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeMigrateUpFile(c, dir, "0000000001_init.up.sql", "CREATE TABLE t(id int);")
	_, err := migratesum.Write(dir)
	c.Assert(err, qt.IsNil)
	writeMigrateUpFile(c, dir, "0000000001_init.up.sql", "CREATE TABLE extra(id int);")
	cmd := NewMigrateUpCommand()
	resetMigrateUpCommandForTest(c, cmd)
	t.Cleanup(func() { resetMigrateUpCommandForTest(c, cmd) })
	cmd.SetArgs([]string{"--db-url", "sqlite://:memory:", "--migrations-dir", dir, "--dir-format", "atlas"})
	c.Assert(cmd.Execute(), qt.ErrorMatches, "(?s).*atlas.sum.*ptah.sum.*--dir-format ptah.*")
}
