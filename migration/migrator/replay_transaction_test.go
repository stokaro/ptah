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

// TestUpForReplayInARunsTxMode_HappyPath replays a directory for a run of
// migrations up in a transaction mode that runs the file without a
// transaction: tx-mode none, or a file whose directive names none. The file
// replays, as that run applies it.
func TestUpForReplayInARunsTxMode_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		mode migrator.MigrationTxMode
		body string
	}{
		{name: "tx-mode none", mode: migrator.MigrationTxModeNone, body: replayVacuumSQL},
		{name: "tx-mode file and a directive that names none", mode: migrator.MigrationTxModeFile, body: "-- atlas:txmode none\n\n" + replayVacuumSQL},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migration := replayVacuumDirectory(c, test.body, migrator.WithReplayTxMode(test.mode))

			err := migration.UpForReplay(c.Context(), conn)

			c.Assert(err, qt.IsNil)
			c.Assert(replayTransactionTableExists(c, conn), qt.IsTrue)
		})
	}
}

// TestUpForReplayInARunsTxMode_FailurePath replays a file a transaction
// refuses for a run of migrations up that keeps it in one, tx-mode file or
// all. The run refuses the file, so the replay does, says how to run it
// without a transaction, and leaves nothing of it.
func TestUpForReplayInARunsTxMode_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		mode    migrator.MigrationTxMode
		wantErr string
	}{
		{
			name: "tx-mode file",
			mode: migrator.MigrationTxModeFile,
			wantErr: "(?s)tx-mode file runs migration 1 in a transaction, which refuses it; run it in tx-mode none, " +
				"or give the file the directive `-- atlas:txmode none`: " +
				`0000000001_items\.up\.sql cannot run inside a transaction: line 2 VACUUM is refused inside a transaction block.*`,
		},
		{
			name: "tx-mode all",
			mode: migrator.MigrationTxModeAll,
			wantErr: "(?s)tx-mode all runs migration 1 in a transaction, which refuses it; run it in tx-mode none, " +
				"or give the file the directive `-- atlas:txmode none`: " +
				`0000000001_items\.up\.sql cannot run inside a transaction: line 2 VACUUM is refused inside a transaction block.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openReplayTransactionDatabase(c)
			migration := replayVacuumDirectory(c, replayVacuumSQL, migrator.WithReplayTxMode(test.mode))

			err := migration.UpForReplay(c.Context(), conn)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(replayTransactionTableExists(c, conn), qt.IsFalse)
		})
	}
}
