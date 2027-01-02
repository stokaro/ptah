package migrator

import (
	"context"
	"fmt"
	"time"

	"ptah.run/dbschema"
	"ptah.run/internal/revisiontable"
)

func (m *Migrator) baselineProviderMigrations(ctx context.Context, store dbschema.HistoryStore, migrations []*Migration, opts BaselineOptions) error {
	return withProviderHistoryTransaction(ctx, store, "baseline", dbschema.HistoryIsolationDefault, func(tx dbschema.HistoryStore) error {
		return m.writeProviderBaseline(ctx, tx, migrations, opts)
	})
}

func (m *Migrator) writeProviderBaseline(ctx context.Context, store dbschema.HistoryStore, migrations []*Migration, opts BaselineOptions) error {
	snapshot, err := store.Read(ctx, m.providerHistoryTable())
	if err != nil {
		return err
	}
	if !snapshot.Exists {
		return fmt.Errorf("provider history store disappeared before baseline")
	}
	revisions, err := m.providerHistoryRevisions(snapshot)
	if err != nil {
		return err
	}
	if err := validateBaselineRevisions(revisions, opts, m.versionText(opts.Version)); err != nil {
		return err
	}
	before := make(map[string]*dbschema.HistoryRecord, len(snapshot.Records))
	for _, record := range snapshot.Records {
		if !m.providerHistoryMetadata(record) {
			before[record.Version] = &record
		}
	}
	for _, migration := range migrations {
		if err := m.writeProviderBaselineRecord(ctx, store, before, migration); err != nil {
			return fmt.Errorf("failed to record baseline revision %d: %w", m.versionText(migration.Version), err)
		}
	}
	return nil
}

// writeProviderBaselineRecord replaces migration's row of the snapshot in
// before, or adds one where the snapshot has none. The store refuses a row that
// changed after the snapshot, so one read serves every migration.
func (m *Migrator) writeProviderBaselineRecord(ctx context.Context, store dbschema.HistoryStore, before map[string]*dbschema.HistoryRecord, migration *Migration) error {
	record := m.providerBaselineRecord(migration)
	if _, err := m.providerHistoryRevision(record); err != nil {
		return err
	}
	return store.CompareAndSwap(ctx, m.providerHistoryTable(), before[record.Version], &record)
}

func (m *Migrator) providerBaselineRecord(migration *Migration) dbschema.HistoryRecord {
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	record := dbschema.HistoryRecord{Version: m.persistedRevisionIdentity(migration), Description: migration.Description,
		State: RevisionStateApplied, Direction: string(MigrationDirectionUp), Applied: total, Total: total,
		AppliedAt: time.Now().UTC(), Checksum: migrationRevisionHash(migration)}
	if m.revisionTableFormat.isAtlas() {
		record.State, record.Direction = "", ""
		record.Description = migration.atlasFilenameDescription()
		record.AtlasType = uint32(AtlasRevisionTypeBaseline)
		record.Applied, record.Total, record.Checksum = 0, 0, ""
		record.OperatorVersion = migration.atlasOperatorVersion()
		if migration.revisionType() == AtlasRevisionTypeBaseline|AtlasRevisionTypeApplied {
			record.OperatorVersion = revisiontable.SourceBaselineOperatorVersion
		}
	}
	return record
}
