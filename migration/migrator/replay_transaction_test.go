package migrator_test

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// replayTransactionSQL creates a table, fills it, and then fails on a table
// that does not exist, so what the failure leaves behind says whether the
// statements before it ran in one transaction.
const replayTransactionSQL = `CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);
INSERT INTO replay_tx (id) VALUES (1);
INSERT INTO replay_missing (id) VALUES (1);
`

func openReplayTransactionDatabase(c *qt.C) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "replay.db"))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

func replayTransactionTableExists(c *qt.C, conn *dbschema.DatabaseConnection) bool {
	c.Helper()
	var count int
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'replay_tx'",
	).Scan(&count), qt.IsNil)
	return count == 1
}

// TestUpForReplayRunsATransactionalMigrationInOneTransaction pins that replay
// runs a migration the way MigrateUp does. A failure rolls the whole migration
// back, so the table its first statement created is gone.
func TestUpForReplayRunsATransactionalMigrationInOneTransaction(t *testing.T) {
	c := qt.New(t)
	conn := openReplayTransactionDatabase(c)
	migration := migrator.CreateMigrationFromSQL(1, "replay transaction", replayTransactionSQL, "")

	err := migration.UpForReplay(c.Context(), conn)

	c.Assert(err, qt.ErrorMatches, `(?s).*no such table: replay_missing.*`)
	c.Assert(replayTransactionTableExists(c, conn), qt.IsFalse)
}

// TestUpForReplayRunsANoTransactionMigrationStatementByStatement is the
// control: a migration that opts out of the transaction runs statement by
// statement, as MigrateUp runs it, and keeps what ran before the failure.
func TestUpForReplayRunsANoTransactionMigrationStatementByStatement(t *testing.T) {
	c := qt.New(t)
	conn := openReplayTransactionDatabase(c)
	migration := migrator.CreateMigrationFromSQL(1, "replay transaction",
		"-- +ptah no_transaction\n"+replayTransactionSQL, "")

	err := migration.UpForReplay(c.Context(), conn)

	c.Assert(err, qt.ErrorMatches, `(?s).*no such table: replay_missing.*`)
	c.Assert(replayTransactionTableExists(c, conn), qt.IsTrue)
}

// TestUpForReplayCommitsASuccessfulMigration pins that the transaction is
// committed before UpForReplay returns, so a later read sees the rows.
func TestUpForReplayCommitsASuccessfulMigration(t *testing.T) {
	c := qt.New(t)
	conn := openReplayTransactionDatabase(c)
	migration := migrator.CreateMigrationFromSQL(1, "replay transaction",
		"CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nINSERT INTO replay_tx (id) VALUES (1);\n", "")

	c.Assert(migration.UpForReplay(c.Context(), conn), qt.IsNil)

	var rows int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM replay_tx").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
}

// replayVacuumDirectory is a directory of one up file, body, which SQLite
// refuses inside a transaction when it holds VACUUM beside another statement,
// loaded with options.
func replayVacuumDirectory(c *qt.C, body string, options ...migrator.FSProviderOption) *migrator.Migration {
	c.Helper()
	provider, err := migrator.NewFSMigrationProvider(fstest.MapFS{
		"0000000001_items.up.sql":   {Data: []byte(body)},
		"0000000001_items.down.sql": {Data: []byte("DROP TABLE replay_tx;\n")},
	}, options...)
	c.Assert(err, qt.IsNil)
	migrations := provider.Migrations()
	c.Assert(migrations, qt.HasLen, 1)
	return migrations[0]
}

// TestUpForReplayOfAFileATransactionRefuses_HappyPath replays a file with no
// directive that a transaction refuses. It ran without one when it was
// applied, so it replays without one, as a replay of applied history runs
// it, rather than failing the replay of a directory that applied cleanly.
func TestUpForReplayOfAFileATransactionRefuses_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "no directive", body: "CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nVACUUM;\n"},
		{name: "a directive that names no transaction", body: "-- atlas:txmode none\n\nCREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nVACUUM;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migration := replayVacuumDirectory(c, test.body)

			err := migration.UpForReplay(c.Context(), conn)

			c.Assert(err, qt.IsNil)
			c.Assert(replayTransactionTableExists(c, conn), qt.IsTrue)
		})
	}
}

// TestUpForReplayOfAFileATransactionRefuses_FailurePath is the control: a file
// whose directive asks for a transaction replays in one, and the refusal
// stands, with nothing of the file applied.
func TestUpForReplayOfAFileATransactionRefuses_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := openReplayTransactionDatabase(c)
	migration := replayVacuumDirectory(c, "-- atlas:txmode file\n\nCREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nVACUUM;\n")

	err := migration.UpForReplay(c.Context(), conn)

	c.Assert(err, qt.ErrorMatches, `(?s)0000000001_items\.up\.sql cannot run inside a transaction: line 4 VACUUM is refused inside a transaction block.*`)
	c.Assert(replayTransactionTableExists(c, conn), qt.IsFalse)
}

// replayVacuumSQL is a file with no directive that a transaction refuses.
const replayVacuumSQL = "CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nVACUUM;\n"

// replayRunDirectory loads a directory holding an up file of body for each
// migration name in files, such as 0000000001_items, beside a down file.
func replayRunDirectory(c *qt.C, files map[string]string) []*migrator.Migration {
	c.Helper()
	fsys := fstest.MapFS{}
	for name, body := range files {
		fsys[name+".up.sql"] = &fstest.MapFile{Data: []byte(body)}
		fsys[name+".down.sql"] = &fstest.MapFile{Data: []byte("SELECT 1;\n")}
	}
	provider, err := migrator.NewFSMigrationProvider(fsys)
	c.Assert(err, qt.IsNil)
	migrations := provider.Migrations()
	c.Assert(migrations, qt.HasLen, len(files))
	return migrations
}

// TestReplayUpRun_HappyPath replays a file a transaction refuses for a run of
// migrations up that runs it without one: tx-mode none, or a file whose
// directive names none. The file replays, as that run applies it. An empty
// mode is tx-mode file.
func TestReplayUpRun_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		mode migrator.MigrationTxMode
		body string
	}{
		{name: "tx-mode none", mode: migrator.MigrationTxModeNone, body: replayVacuumSQL},
		{name: "tx-mode file and a directive that names none", mode: migrator.MigrationTxModeFile, body: "-- atlas:txmode none\n\n" + replayVacuumSQL},
		{name: "an empty mode and a file a transaction accepts", body: "CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migrations := replayRunDirectory(c, map[string]string{"0000000001_items": test.body})

			failed, err := migrator.ReplayUpRun(c.Context(), conn, test.mode, migrations)

			c.Assert(err, qt.IsNil)
			c.Assert(failed, qt.IsNil)
			c.Assert(replayTransactionTableExists(c, conn), qt.IsTrue)
		})
	}
}

// TestReplayUpRun_FailurePath replays a file that migrations up refuses in the
// given transaction mode before the run's first statement: a statement a
// transaction refuses in a mode that keeps the file in one, a directive the
// mode refuses, and transaction control in every mode. The replay refuses the
// file with the run's own refusal, names no failed migration, since none ran,
// and leaves nothing of it.
func TestReplayUpRun_FailurePath(t *testing.T) {
	const transactionControl = "BEGIN;\nCREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\nCOMMIT;\n"
	tests := []struct {
		name    string
		mode    migrator.MigrationTxMode
		body    string
		wantErr string
	}{
		{
			name:    "a statement a transaction refuses, tx-mode file",
			mode:    migrator.MigrationTxModeFile,
			body:    replayVacuumSQL,
			wantErr: `(?s)0000000001_items\.up\.sql cannot run inside a transaction: line 2 VACUUM is refused inside a transaction block.*`,
		},
		{
			name:    "a statement a transaction refuses, tx-mode all",
			mode:    migrator.MigrationTxModeAll,
			body:    replayVacuumSQL,
			wantErr: `(?s)0000000001_items\.up\.sql cannot run inside a transaction: line 2 VACUUM is refused inside a transaction block.*`,
		},
		{
			name:    "an Atlas directive that names none, tx-mode all",
			mode:    migrator.MigrationTxModeAll,
			body:    "-- atlas:txmode none\n\nCREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\n",
			wantErr: `cannot set txmode directive to "none" in "0000000001_items\.up\.sql" when txmode "all" is set globally`,
		},
		{
			name:    "a no_transaction directive, tx-mode all",
			mode:    migrator.MigrationTxModeAll,
			body:    "-- +ptah no_transaction\nCREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\n",
			wantErr: `migration 1 is marked no_transaction and cannot run with tx-mode all`,
		},
		{
			name: "transaction control, tx-mode file",
			mode: migrator.MigrationTxModeFile,
			body: transactionControl,
			wantErr: `migration 1 cannot run tx-mode file up statement 1 because it controls transaction state; ` +
				`remove the transaction control and let Ptah manage the transaction, or use --runner golang-migrate for a directory that manages its own transactions`,
		},
		{
			name: "transaction control, tx-mode all",
			mode: migrator.MigrationTxModeAll,
			body: transactionControl,
			wantErr: `migration 1 cannot run tx-mode all up statement 1 because it controls transaction state; ` +
				`remove the transaction control and let Ptah manage the transaction, or use --runner golang-migrate for a directory that manages its own transactions`,
		},
		{
			name: "transaction control, tx-mode none",
			mode: migrator.MigrationTxModeNone,
			body: transactionControl,
			wantErr: `migration 1 cannot run up statement 1 without a transaction because "BEGIN" controls transaction state; ` +
				`remove the transaction control and let Ptah checkpoint each statement independently`,
		},
		{
			name:    "a mode that names no run",
			mode:    "sometimes",
			body:    "CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\n",
			wantErr: `invalid tx-mode "sometimes": expected file, all, or none`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migrations := replayRunDirectory(c, map[string]string{"0000000001_items": test.body})

			failed, err := migrator.ReplayUpRun(c.Context(), conn, test.mode, migrations)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(failed, qt.IsNil)
			c.Assert(replayTransactionTableExists(c, conn), qt.IsFalse)
		})
	}
}

// TestReplayUpRunOfAFailingSecondMigration_FailurePath replays two
// migrations, the first creating a table and the second failing on a table
// that does not exist, and names the second as the one that failed. What the
// failure leaves says which transactions the run opened: tx-mode all holds
// both in one, which rolls the table back; tx-mode file commits the first
// before the second starts; tx-mode none opens none.
func TestReplayUpRunOfAFailingSecondMigration_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		mode      migrator.MigrationTxMode
		wantTable bool
	}{
		{name: "tx-mode all", mode: migrator.MigrationTxModeAll, wantTable: false},
		{name: "tx-mode file", mode: migrator.MigrationTxModeFile, wantTable: true},
		{name: "tx-mode none", mode: migrator.MigrationTxModeNone, wantTable: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migrations := replayRunDirectory(c, map[string]string{
				"0000000001_items":   "CREATE TABLE replay_tx (id INTEGER PRIMARY KEY);\n",
				"0000000002_missing": "INSERT INTO replay_missing (id) VALUES (1);\n",
			})

			failed, err := migrator.ReplayUpRun(c.Context(), conn, test.mode, migrations)

			c.Assert(err, qt.ErrorMatches, `(?s).*no such table: replay_missing.*`)
			c.Assert(failed, qt.Equals, migrations[1])
			c.Assert(replayTransactionTableExists(c, conn), qt.Equals, test.wantTable)
		})
	}
}

// TestReplayUpRunInTxModeNone_FailurePath replays a file that fails on its
// third statement for a run of migrations up in tx-mode none, which opens no
// transaction around the file. The statements before the failure stay
// applied, as that run leaves them, where a transaction would have rolled
// them back.
func TestReplayUpRunInTxModeNone_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := openReplayTransactionDatabase(c)
	migrations := replayRunDirectory(c, map[string]string{"0000000001_items": replayTransactionSQL})

	failed, err := migrator.ReplayUpRun(c.Context(), conn, migrator.MigrationTxModeNone, migrations)

	c.Assert(err, qt.ErrorMatches, `(?s).*no such table: replay_missing.*`)
	c.Assert(failed, qt.Equals, migrations[0])
	c.Assert(replayTransactionTableExists(c, conn), qt.IsTrue)
}

// TestReplayUpRunWithoutAConnection_FailurePath refuses a replay with no
// database to run on.
func TestReplayUpRunWithoutAConnection_FailurePath(t *testing.T) {
	c := qt.New(t)
	migrations := replayRunDirectory(c, map[string]string{"0000000001_items": replayVacuumSQL})

	failed, err := migrator.ReplayUpRun(c.Context(), nil, migrator.MigrationTxModeFile, migrations)

	c.Assert(err, qt.ErrorMatches, `replay migrations: nil database connection`)
	c.Assert(failed, qt.IsNil)
}

// TestReplayUpRunGivesEachFileTheRenameSettingOnOneConnection is
// [TestMigrateUpGivesEachFileTheRenameSettingOnOneConnection] for the replay:
// the first file turns legacy_alter_table on, the second renames a table a
// view reads, which rewrites the view only with the setting off. The replay
// gives the connection back its value after each file, as the run does, so
// the view reads the renamed table in every mode.
func TestReplayUpRunGivesEachFileTheRenameSettingOnOneConnection(t *testing.T) {
	tests := []struct {
		name string
		mode migrator.MigrationTxMode
	}{
		{name: "one transaction per file", mode: migrator.MigrationTxModeFile},
		{name: "one transaction for all", mode: migrator.MigrationTxModeAll},
		{name: "no transaction", mode: migrator.MigrationTxModeNone},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://replay-rename?mode=memory")
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			migrations := replayRunDirectory(c, map[string]string{
				"000001_setting": "PRAGMA legacy_alter_table = on;\n",
				"000002_rename":  "CREATE TABLE t (a int);\nCREATE VIEW v AS SELECT a FROM t;\nALTER TABLE t RENAME TO t2;\n",
			})

			failed, err := migrator.ReplayUpRun(c.Context(), conn, test.mode, migrations)

			c.Assert(err, qt.IsNil)
			c.Assert(failed, qt.IsNil)
			var view string
			c.Assert(conn.QueryRow("SELECT sql FROM sqlite_schema WHERE name = 'v'").Scan(&view), qt.IsNil)
			c.Assert(view, qt.Equals, `CREATE VIEW v AS SELECT a FROM "t2"`)
		})
	}
}
