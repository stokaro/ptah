package migrator_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// baselineOwner serves a provider session whose history opens transactions. It
// counts the reads of each transaction, and changes the stored rows behind the
// reader after the first one when afterRead is set.
type baselineOwner struct {
	*metadataSession
	reads     int
	afterRead func(records []dbschema.HistoryRecord)
}

func (o *baselineOwner) Open(context.Context, dbschema.NativeRequest) (dbschema.NativeSession, error) {
	return o, nil
}
func (o *baselineOwner) OpenSession(context.Context) (dbschema.NativeSession, error) { return o, nil }
func (o *baselineOwner) HistoryStore() (dbschema.HistoryStore, error) {
	return baselineHistory{metadataHistory{o.metadataSession}, o}, nil
}

type baselineHistory struct {
	metadataHistory
	owner *baselineOwner
}

func (h baselineHistory) BeginHistoryTransaction(context.Context, dbschema.HistoryIsolation) (dbschema.HistoryTransaction, error) {
	h.owner.reads = 0
	return baselineTransaction{h, slices.Clone(h.owner.history)}, nil
}

// baselineTransaction writes through to the session and restores the rows it
// started from on a rollback.
type baselineTransaction struct {
	baselineHistory
	start []dbschema.HistoryRecord
}

func (t baselineTransaction) Read(ctx context.Context, table dbschema.HistoryTable) (dbschema.HistorySnapshot, error) {
	t.owner.reads++
	snapshot, err := t.metadataHistory.Read(ctx, table)
	if t.owner.afterRead != nil {
		t.owner.afterRead(t.owner.history)
	}
	return snapshot, err
}
func (baselineTransaction) Commit() error { return nil }
func (t baselineTransaction) Rollback() error {
	t.owner.history = t.start
	return nil
}

// baselineRunner runs count migrations against owner.
func baselineRunner(c *qt.C, owner *baselineOwner, count int) *migrator.Migrator {
	c.Helper()
	ctx, err := dbschema.WithNativeConnections(c.Context(), map[string]dbschema.NativeRegistration{"metadata": {Target: "sqlite", Connector: owner}})
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, "metadata://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	migrations := make([]*migrator.Migration, 0, count)
	for version := range int64(count) {
		migrations = append(migrations, migrator.CreateMigrationFromSQL(version+1, fmt.Sprintf("step %d", version+1), `CREATE TABLE records (id INTEGER);`, ""))
	}
	return migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(migrations...)).WithMigrationsTable("main", "_revisions").WithoutMigrationLock()
}

// A baseline writes every row from one read of the history, whatever the number
// of migrations, and a forced one replaces the rows the history already holds.
func TestProviderBaselineReadsTheHistoryOnce_HappyPath(t *testing.T) {
	c := qt.New(t)
	owner := &baselineOwner{metadataSession: &metadataSession{}}
	const count = 25
	runner := baselineRunner(c, owner, count)

	c.Assert(runner.Baseline(c.Context(), count), qt.IsNil)
	c.Assert(owner.reads, qt.Equals, 1)
	c.Assert(owner.history, qt.HasLen, count)
	c.Assert(owner.history[count-1].State, qt.Equals, migrator.RevisionStateApplied)

	c.Assert(runner.BaselineWithOptions(c.Context(), migrator.BaselineOptions{Version: count, Force: true}), qt.IsNil)
	c.Assert(owner.reads, qt.Equals, 1)
	c.Assert(owner.history, qt.HasLen, count)
}

// A row that changes after the read is refused, and the transaction leaves the
// history as it was.
func TestProviderBaselineReadsTheHistoryOnce_FailurePath(t *testing.T) {
	c := qt.New(t)
	owner := &baselineOwner{metadataSession: &metadataSession{}}
	runner := baselineRunner(c, owner, 3)
	c.Assert(runner.Baseline(c.Context(), 3), qt.IsNil)
	stored := slices.Clone(owner.history)
	owner.afterRead = func(records []dbschema.HistoryRecord) { records[2].Checksum = "changed by another run" }

	err := runner.BaselineWithOptions(c.Context(), migrator.BaselineOptions{Version: 3, Force: true})

	c.Assert(err, qt.ErrorMatches, "failed to record baseline revision 3: history record changed")
	c.Assert(owner.history, qt.DeepEquals, stored)
}
