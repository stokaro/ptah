//go:build integration

package migrator_test

import (
	"context"
	"fmt"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/revisiontable"
	"ptah.run/migration/migrator"
)

type clickHouseRevisionProgress struct {
	State   string
	Applied int
	Total   int
	Failure string
}

func TestNoTransactionCheckpoint_ClickHousePtahRevisionIsVisibleToObserver(t *testing.T) {
	c := qt.New(t)
	conn := openNoTransactionClickHouse(t)
	defer dbschema.CloseAndWarn(conn)
	const revisionsTable = "ptah_issue_152_revisions"
	dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)
	defer dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)

	progress := make([]clickHouseRevisionProgress, 0, 2)
	observer := migrator.StatementObserverFunc(func(ctx context.Context, _ migrator.StatementEvent) error {
		var snapshot clickHouseRevisionProgress
		err := conn.QueryRowContext(
			ctx,
			"SELECT state, applied, total, COALESCE(error, '') FROM "+revisionsTable+" WHERE version = 1",
		).Scan(&snapshot.State, &snapshot.Applied, &snapshot.Total, &snapshot.Failure)
		progress = append(progress, snapshot)
		return err
	})
	mig := newNoTransactionClickHouseMigrator(c, conn, observer).
		WithMigrationsTable("", revisionsTable)

	c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
	c.Assert(progress, qt.DeepEquals, []clickHouseRevisionProgress{
		{State: "pending", Applied: 1, Total: 2},
		{State: "pending", Applied: 2, Total: 2},
	})
}

func TestNoTransactionCheckpoint_ClickHouseAtlasRevisionIsVisibleToObserver(t *testing.T) {
	c := qt.New(t)
	conn := openNoTransactionClickHouse(t)
	defer dbschema.CloseAndWarn(conn)
	const revisionsTable = "ptah_issue_152_atlas_revisions"
	dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)
	defer dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)

	progress := make([]clickHouseRevisionProgress, 0, 2)
	observer := migrator.StatementObserverFunc(func(ctx context.Context, _ migrator.StatementEvent) error {
		var snapshot clickHouseRevisionProgress
		err := conn.QueryRowContext(
			ctx,
			"SELECT applied, total, COALESCE(error, '') FROM "+revisionsTable+" WHERE version = '000001'",
		).Scan(&snapshot.Applied, &snapshot.Total, &snapshot.Failure)
		progress = append(progress, snapshot)
		return err
	})
	mig := newNoTransactionClickHouseMigrator(c, conn, observer).
		WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).
		WithMigrationsTable("", revisionsTable)

	c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
	c.Assert(progress, qt.DeepEquals, []clickHouseRevisionProgress{
		{Applied: 1, Total: 2},
		{Applied: 2, Total: 2},
	})
}

func TestNoTransactionRepair_ClickHouseAtlasRevisionAfterManualReconciliation(t *testing.T) {
	c := qt.New(t)
	conn := openNoTransactionClickHouse(t)
	defer dbschema.CloseAndWarn(conn)
	const revisionsTable = "ptah_issue_152_atlas_repair"
	dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)
	defer dropNoTransactionClickHouseRevisionTables(c, conn, revisionsTable)

	mig := newNoTransactionClickHouseMigrator(c, conn, nil).
		WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).
		WithMigrationsTable("", revisionsTable)
	c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
	_, err := conn.ExecContext(t.Context(), `ALTER TABLE `+revisionsTable+`
		UPDATE applied = 0, error = 'statement execution outcome is unknown after process interruption', error_stmt = 'SELECT 1'
		WHERE version = '000001'
		SETTINGS mutations_sync = 1`)
	c.Assert(err, qt.IsNil)

	err = mig.RepairMigration(t.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true})
	c.Assert(err, qt.IsNil)
	var applied, total int
	var failure string
	c.Assert(conn.QueryRowContext(
		t.Context(),
		"SELECT applied, total, COALESCE(error, '') FROM "+revisionsTable+" WHERE version = '000001'",
	).Scan(&applied, &total, &failure), qt.IsNil)
	c.Assert(applied, qt.Equals, 2)
	c.Assert(total, qt.Equals, 2)
	c.Assert(failure, qt.Equals, "")
}

func openNoTransactionClickHouse(t *testing.T) *dbschema.DatabaseConnection {
	c := qt.New(t)
	t.Helper()
	conn, err := dbschema.ConnectToDatabase(t.Context(), dbtarget.URL(t, dbtarget.ClickHouse))
	c.Assert(err, qt.IsNil)
	return conn
}

func newNoTransactionClickHouseMigrator(
	c *qt.C,
	conn *dbschema.DatabaseConnection,
	observer migrator.StatementObserver,
) *migrator.Migrator {
	c.Helper()
	mig, err := migrator.NewFSMigrator(
		conn,
		fstest.MapFS{
			"000001_probe.up.sql": {
				Data: []byte("-- +ptah no_transaction\nSELECT 1;\nSELECT 2;\n"),
			},
			"000001_probe.down.sql": {
				Data: []byte("-- +ptah no_transaction\nSELECT 2;\nSELECT 1;\n"),
			},
		},
		migrator.WithStatementObserver(observer),
	)
	c.Assert(err, qt.IsNil)
	return mig
}

// dropNoTransactionClickHouseRevisionTables drops the revision table and every
// table the migrator keeps beside it, such as the operation log.
func dropNoTransactionClickHouseRevisionTables(c *qt.C, conn *dbschema.DatabaseConnection, table string) {
	c.Helper()
	for _, name := range revisiontable.Configured("", table) {
		dropNoTransactionClickHouseTable(c, conn, name)
	}
}

func dropNoTransactionClickHouseTable(c *qt.C, conn *dbschema.DatabaseConnection, table string) {
	c.Helper()
	_, err := conn.ExecContext(c.Context(), "DROP TABLE IF EXISTS "+table+" SYNC")
	c.Assert(err, qt.IsNil)
}

func TestClickHouseHistoryInAnotherDatabase(t *testing.T) {
	c := qt.New(t)
	conn := openNoTransactionClickHouse(t)
	defer dbschema.CloseAndWarn(conn)
	database := fmt.Sprintf("ptah_history_%d", time.Now().UnixNano())
	defer func() {
		_, err := conn.ExecContext(c.Context(), "DROP DATABASE IF EXISTS "+database+" SYNC")
		c.Check(err, qt.IsNil)
	}()
	for range 2 {
		m := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(
			migrator.CreateMigrationFromSQL(1, "check", "SELECT 1;", "SELECT 2;"),
		)).WithMigrationsTable(database, "history")
		c.Assert(m.MigrateUp(c.Context()), qt.IsNil)
		status, err := m.GetMigrationStatus(c.Context())
		c.Assert(err, qt.IsNil)
		c.Assert(status.CurrentVersion, qt.Equals, int64(1))
	}
}
