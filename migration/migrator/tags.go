package migrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/atlasretry"
	"ptah.run/internal/revisiontable"
)

// defaultMigrationTagsTable is where the tag namespace lives.
//
// # Why a table of its own
//
// A tag names a migration-directory state, not a database state, so it does not
// belong to any one revision row. Two revisions can be applied under one tag and
// a tag can be recorded for a directory whose migrations were never applied at
// all, neither of which a column on a revision can express.
//
// Keeping it separate also leaves the Atlas-shaped revision table alone. That
// layout is a compatibility contract: a column Ptah added to it would be a
// column the shape does not define, written into a table another tool may read.
// A table Ptah owns carries the extension without touching the contract, and it
// works the same under both revision-table formats -- which a column could not,
// since only one of the two layouts could have taken it (stokaro/ptah#1621).
const defaultMigrationTagsTable = revisiontable.Tags

// MigrationTag records a directory tag and the schema version it selects.
type MigrationTag struct {
	// Tag is the name the operator gave the directory state.
	Tag string `json:"tag"`
	// Version is the highest migration version the tagged directory carries.
	Version int64 `json:"version"`
	// RecordedAt is when this tag last resolved to Version.
	RecordedAt time.Time `json:"recorded_at"`
}

// ErrMigrationTagNotFound reports a tag that names no recorded directory state.
var ErrMigrationTagNotFound = errors.New("migration tag not found")

func (m *Migrator) migrationTagsTableName() string {
	return defaultMigrationTagsTable
}

func (m *Migrator) qualifiedMigrationTagsTable() string {
	return m.qualifiedMetadataTable(m.migrationTagsTableName())
}

// createMigrationTagsTableSQL renders the tag table for the connected dialect.
//
// The version column is signed BIGINT rather than the revision table's version
// type, because a tag selects a numeric schema version even where revisions are
// stored under the Atlas layout's opaque string tokens. Resolving one to the
// other is the reader's job, not the column's.
func (m *Migrator) createMigrationTagsTableSQL() string {
	return expandTableStatement(
		m.revisionTable().CreateTags,
		m.qualifiedMigrationTagsTable(),
		sqlStringLiteral(m.tagsObjectName()),
		"",
	)
}

func (m *Migrator) tagsObjectName() string {
	schema := m.metadataTableSchemaName()
	if schema == "" {
		return m.migrationTagsTableName()
	}
	return schema + "." + m.migrationTagsTableName()
}

// ensureMigrationTagsTable creates the tag table when it does not exist.
func (m *Migrator) ensureMigrationTagsTable(ctx context.Context) error {
	if m.conn == nil {
		return errors.New("ensure migration tags table: no database connection")
	}
	create, err := m.createsMetadataTable(ctx, m.migrationTagsTableName())
	if err != nil || !create {
		return err
	}
	if statement := m.migrationsSchemaStatement(); statement != "" {
		if _, err := m.conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("ensure migration tags schema: %w", err)
		}
	}
	if _, err := m.conn.ExecContext(ctx, m.createMigrationTagsTableSQL()); err != nil {
		return fmt.Errorf("ensure migration tags table: %w", err)
	}
	return nil
}

// migrationTagsTableExists reports whether the tag namespace has been created.
func (m *Migrator) migrationTagsTableExists(ctx context.Context) (bool, error) {
	if m.conn == nil {
		return false, errors.New("migration tags table: no database connection")
	}
	return m.metadataTableExists(ctx, m.migrationTagsTableName())
}

// RecordMigrationTag points tag at version, creating the tag or moving it.
//
// Moving is the normal case, not an error: the registry tags this mirrors are
// movable pointers, and refusing to move one would leave an operator who
// re-tagged a directory unable to say so here.
//
// It refuses, and records nothing, where a version number names no migration
// for good: a directory whose files run under their positions
// ([Migrator.KeyedByPosition]), and an Atlas history that records a version of
// such a directory, v1 or 00 for example. The history alone decides the second,
// so a migrator that loads no directory refuses it too.
func (m *Migrator) RecordMigrationTag(ctx context.Context, tag string, version int64) error {
	if err := m.refuseTagsUnderPositions(); err != nil {
		return err
	}
	normalized, err := normalizeMigrationTag(tag)
	if err != nil {
		return err
	}
	if err := m.refuseTagRun(ctx); err != nil {
		return err
	}
	if err := m.refuseTagsOverPositionedHistory(ctx); err != nil {
		return err
	}
	store, err := m.conn.MigrationTagsStore()
	if err != nil {
		return err
	}
	if store != nil {
		return m.recordProviderTag(ctx, store, normalized, version)
	}

	if err := m.ensureMigrationTagsTable(ctx); err != nil {
		return err
	}
	now := time.Now().UTC()
	statement := sqlutil.Rebind(m.connectionDialect(), m.upsertMigrationTagSQL())
	args := []any{normalized, version}
	if !m.revisionTable().TagServerTime {
		args = append(args, now)
	}
	if _, err := m.conn.ExecContext(ctx, statement, args...); err != nil {
		return fmt.Errorf("record migration tag %q: %w", normalized, err)
	}
	// A guarded upsert on a case-insensitive table can leave a different
	// spelling unchanged. Only the exact name proves the tag was recorded.
	if m.revisionTable().TagMatch != "" {
		if _, err := m.readMigrationTag(ctx, normalized); err != nil {
			if errors.Is(err, ErrMigrationTagNotFound) {
				return fmt.Errorf("cannot record migration tag %q with this spelling: check the collation of the tag column", normalized)
			}
			return err
		}
	}
	return nil
}

// RecordCurrentMigrationTag points tag at the version the database has
// reached, as [Migrator.GetCurrentVersion] reports it, and returns that
// version. It refuses what [Migrator.RecordMigrationTag] refuses, before it
// reads the current version.
func (m *Migrator) RecordCurrentMigrationTag(ctx context.Context, tag string) (int64, error) {
	if err := m.refuseTagsOverPositionedHistory(ctx); err != nil {
		return 0, err
	}
	version, err := m.GetCurrentVersion(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the current migration version: %w", err)
	}
	if err := m.RecordMigrationTag(ctx, tag, version); err != nil {
		return 0, err
	}
	return version, nil
}

func (m *Migrator) tagMatch() string {
	if predicate := m.revisionTable().TagMatch; predicate != "" {
		return predicate
	}
	return "tag = ?"
}

func (m *Migrator) upsertMigrationTagSQL() string {
	return strings.NewReplacer("{table}", m.qualifiedMigrationTagsTable()).Replace(m.revisionTable().UpsertTag)
}

// refuseTagRun refuses what Initialize refuses before it reads or writes the
// migrator's tables: a named engine the history cannot take, and a revision
// history kept in another schema ([Migrator.refuseStrandedHistory]).
//
// A tag operation reads and writes the tag table beside the history, and not
// every one runs Initialize: `ptah migrations tag NAME` reads the current
// version through it, and `ptah migrations tag NAME --version N` does not.
// Without this, the second records the tag under an engine the first refuses.
func (m *Migrator) refuseTagRun(ctx context.Context) error {
	store, err := m.conn.HistoryStore()
	if err != nil {
		return err
	}
	if store != nil {
		return providerEngineRefusal(m.migrationsEngine)
	}
	if err := revisionEngineRefusal(ctx, m.connectionDialect(), m.migrationsEngine); err != nil {
		return err
	}
	return m.refuseStrandedHistory(ctx)
}

// ResolveMigrationTag returns the version a tag selects.
//
// A tag that was never recorded returns ErrMigrationTagNotFound rather than
// version zero. Zero is a real schema version -- an empty database -- so a
// caller that could not tell the two apart would revert everything when it
// meant to report a typo.
//
// Like every tag operation, it first refuses what Initialize refuses
// ([Migrator.refuseTagRun]): the tag table stands beside the history, so a
// lookup that missed a history kept in another schema would report the tag as
// not found.
func (m *Migrator) ResolveMigrationTag(ctx context.Context, tag string) (int64, error) {
	if err := m.refuseTagsUnderPositions(); err != nil {
		return 0, err
	}
	if err := m.refuseTagRun(ctx); err != nil {
		return 0, err
	}
	return m.resolveMigrationTag(ctx, tag)
}

// refuseTagsUnderPositions refuses to record or resolve a tag where the
// migrations run under their positions (see [Migrator.KeyedByPosition]). A tag
// records a number, and there a number is a position, which moves when a file
// is added before it: the tag would name another migration after the next
// file, and a rollback to it would stop there.
func (m *Migrator) refuseTagsUnderPositions() error {
	if !m.hasAtlasPositions() {
		return nil
	}
	return errors.New("a migration tag records a version number, and this Atlas directory runs its files " + underPositions)
}

// underPositions is why a number names no migration in a directory whose files
// run under their positions, and what to name instead.
const underPositions = "under their positions in file-name order, which move when a file is added before them; " +
	"name the version the file spells instead"

// refuseTagsOverPositionedHistory refuses to record a tag where the Atlas
// revision table holds a version its number does not name, such as v1. The
// directory such a version comes from runs under positions, so
// [Migrator.refuseTagsUnderPositions] never lets a rollback resolve the tag.
func (m *Migrator) refuseTagsOverPositionedHistory(ctx context.Context) error {
	versions, err := m.recordedAtlasVersions(ctx)
	if err != nil {
		return fmt.Errorf("read the recorded migration versions: %w", err)
	}
	version, positioned := revisiontable.PositionedVersion(
		slices.DeleteFunc(versions, m.isAtlasMetadataRevisionVersion))
	if !positioned {
		return nil
	}
	return fmt.Errorf("a migration tag records a version number, and this history holds the version %q: "+
		"an Atlas directory with such a file runs its files %s", version, underPositions)
}

// recordedAtlasVersions returns the versions the Atlas revision table holds, as
// it spells them and in text order. It creates nothing: a history in the
// native format, and an Atlas one with no table yet, holds none.
func (m *Migrator) recordedAtlasVersions(ctx context.Context) ([]string, error) {
	if !m.revisionTableFormat.isAtlas() {
		return nil, nil
	}
	if m.conn == nil {
		return nil, errors.New("no database connection")
	}
	store, err := m.conn.HistoryStore()
	if err != nil {
		return nil, err
	}
	if store != nil {
		snapshot, err := store.Read(ctx, m.providerHistoryTable())
		if err != nil {
			return nil, err
		}
		versions := make([]string, 0, len(snapshot.Records))
		for _, record := range snapshot.Records {
			versions = append(versions, record.Version)
		}
		slices.Sort(versions)
		return versions, nil
	}
	if err := m.refuseForeignMetadataRead(ctx, m.migrationsTableName()); err != nil {
		return nil, err
	}
	exists, err := m.migrationsTableExists(ctx)
	if err != nil || !exists {
		return nil, err
	}
	versions, err := queryMigrationRowsFrom(ctx, m.conn,
		fmt.Sprintf("SELECT version FROM %s ORDER BY version", m.qualifiedMigrationsTable()),
		func(row rowScanner) (version string, err error) { return version, row.Scan(&version) },
		"query the revision table", "scan a recorded version", "read the recorded versions")
	return versions, err
}

func (m *Migrator) resolveMigrationTag(ctx context.Context, tag string) (int64, error) {
	normalized, err := normalizeMigrationTag(tag)
	if err != nil {
		return 0, err
	}
	store, err := m.conn.MigrationTagsStore()
	if err != nil {
		return 0, err
	}
	if store != nil {
		return m.resolveProviderTag(ctx, store, normalized)
	}

	exists, err := m.migrationTagsTableExists(ctx)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, fmt.Errorf("%w: %q", ErrMigrationTagNotFound, normalized)
	}
	return m.readMigrationTag(ctx, normalized)
}

func (m *Migrator) readMigrationTag(ctx context.Context, normalized string) (int64, error) {
	var version int64
	query := sqlutil.Rebind(m.connectionDialect(),
		fmt.Sprintf("SELECT version FROM %s%s WHERE %s", m.qualifiedMigrationTagsTable(), m.revisionTable().TagReadSuffix, m.tagMatch()))
	switch err := m.conn.QueryRowContext(ctx, query, normalized).Scan(&version); {
	case errors.Is(err, sql.ErrNoRows):
		return 0, fmt.Errorf("%w: %q", ErrMigrationTagNotFound, normalized)
	case err != nil:
		return 0, fmt.Errorf("resolve migration tag %q: %w", normalized, err)
	}
	return version, nil
}

// MigrationTags returns every recorded tag, ordered by name.
//
// An absent table is an empty namespace, not a failure: a database that has
// never been tagged has no tags, and reporting that as an error would make
// `migrations status` fail on every project that does not use them.
func (m *Migrator) MigrationTags(ctx context.Context) ([]MigrationTag, error) {
	if err := m.refuseTagRun(ctx); err != nil {
		return nil, err
	}
	store, err := m.conn.MigrationTagsStore()
	if err != nil {
		return nil, err
	}
	if store != nil {
		return m.readProviderTags(ctx, store)
	}

	exists, err := m.migrationTagsTableExists(ctx)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}
	query := fmt.Sprintf("SELECT tag, version, recorded_at FROM %s%s ORDER BY tag",
		m.qualifiedMigrationTagsTable(), m.revisionTable().TagReadSuffix)
	rows, err := m.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("read migration tags: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var tags []MigrationTag
	for rows.Next() {
		var (
			tag        MigrationTag
			recordedAt any
		)
		if err := rows.Scan(&tag.Tag, &tag.Version, &recordedAt); err != nil {
			return nil, fmt.Errorf("read migration tags: %w", err)
		}
		if tag.RecordedAt, err = m.parseStoredTime("recorded_at", recordedAt); err != nil {
			return nil, fmt.Errorf("read migration tags: %w", err)
		}
		tags = append(tags, tag)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read migration tags: %w", err)
	}
	return tags, nil
}

// DeleteMigrationTag removes a tag. Removing one that does not exist reports
// ErrMigrationTagNotFound, so a script deleting a typo hears about it.
func (m *Migrator) DeleteMigrationTag(ctx context.Context, tag string) error {
	normalized, err := normalizeMigrationTag(tag)
	if err != nil {
		return err
	}
	if err := m.refuseTagRun(ctx); err != nil {
		return err
	}
	store, err := m.conn.MigrationTagsStore()
	if err != nil {
		return err
	}
	if store != nil {
		return m.deleteProviderTag(ctx, store, normalized)
	}

	exists, err := m.migrationTagsTableExists(ctx)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: %q", ErrMigrationTagNotFound, normalized)
	}
	if statement := m.revisionTable().TagTombstone; statement != "" {
		if _, err := m.resolveMigrationTag(ctx, normalized); err != nil {
			return err
		}
		statement = strings.ReplaceAll(statement, "{table}", m.qualifiedMigrationTagsTable())
		statement = sqlutil.Rebind(m.connectionDialect(), statement)
		args := []any{normalized}
		if !m.revisionTable().TagServerTime {
			args = append(args, time.Now().UTC())
		}
		if _, err := m.conn.ExecContext(ctx, statement, args...); err != nil {
			return fmt.Errorf("delete migration tag %q: %w", normalized, err)
		}
		return nil
	}
	if m.revisionTable().DeleteCountsKeys {
		return m.deleteCountedMigrationTag(ctx, normalized)
	}
	query := sqlutil.Rebind(m.connectionDialect(), fmt.Sprintf("%sDELETE FROM %s WHERE %s",
		m.revisionTable().CountedWritePrefix, m.qualifiedMigrationTagsTable(), m.tagMatch()))
	result, err := m.conn.ExecContext(ctx, query, normalized)
	if err != nil {
		return fmt.Errorf("delete migration tag %q: %w", normalized, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		// A driver that cannot count rows cannot prove the tag was there, and
		// reporting a deletion that may not have happened is worse than saying
		// the count is unavailable.
		return fmt.Errorf("delete migration tag %q: %w", normalized, err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: %q", ErrMigrationTagNotFound, normalized)
	}
	return nil
}

// normalizeMigrationTag trims a tag and refuses the shapes that cannot name a
// directory state.
//
// The rules are the registry's, because these tags exist to line up with the
// ones a migration directory is pushed under: an empty tag names nothing, and
// whitespace inside one would make `--to-tag` ambiguous to any shell that
// splits arguments.
func normalizeMigrationTag(tag string) (string, error) {
	trimmed := strings.TrimSpace(tag)
	if trimmed == "" {
		return "", errors.New("migration tag is empty")
	}
	if strings.ContainsFunc(trimmed, func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\n' || r == '\r'
	}) {
		return "", fmt.Errorf("migration tag %q contains whitespace", tag)
	}
	if len(trimmed) > migrationTagMaxLength {
		return "", fmt.Errorf("migration tag is %d characters, over the %d the column holds",
			len(trimmed), migrationTagMaxLength)
	}
	return trimmed, nil
}

// migrationTagMaxLength matches the column width, so an over-long tag is
// refused where it can be explained instead of truncated by the database into
// a tag that silently collides with another.
const migrationTagMaxLength = 255

// deleteCountedMigrationTag removes a tag where the count of rows a DELETE
// affected cannot say whether the tag existed. On YDB ydb-go-sdk counts the
// rows the statement's plan deleted, and a DELETE by key counts its key
// whether a row held it or not: measured on 26.2.1.14, deleting a tag that
// was already gone reported one row affected. So the tag is counted and
// deleted in one serializable transaction, which the engine aborts rather
// than let a concurrent write change what the count saw.
func (m *Migrator) deleteCountedMigrationTag(ctx context.Context, tag string) error {
	table := m.qualifiedMigrationTagsTable()
	for attempt := range conflictAttempts {
		found, err := m.tryDeleteCountedMigrationTag(ctx, table, tag)
		if err == nil && !found {
			return fmt.Errorf("%w: %q", ErrMigrationTagNotFound, tag)
		}
		if err == nil {
			return nil
		}
		if !atlasretry.IsRetryable(err) || attempt == conflictAttempts-1 {
			return fmt.Errorf("delete migration tag %q: %w", tag, err)
		}
		if err := waitForConflictRetry(ctx, attempt); err != nil {
			return err
		}
	}
	return nil
}

func (m *Migrator) tryDeleteCountedMigrationTag(ctx context.Context, table, tag string) (bool, error) {
	tx, err := m.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return false, err
	}
	var count int64
	if err := tx.QueryRowContext(ctx,
		sqlutil.Rebind(m.connectionDialect(), fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE tag = ?", table)), tag,
	).Scan(&count); err != nil {
		_ = tx.Rollback()
		return false, err
	}
	if count == 0 {
		return false, tx.Rollback()
	}
	if _, err := tx.ExecContext(ctx,
		sqlutil.Rebind(m.connectionDialect(), fmt.Sprintf("DELETE FROM %s WHERE tag = ?", table)), tag,
	); err != nil {
		_ = tx.Rollback()
		return false, err
	}
	return true, tx.Commit()
}
