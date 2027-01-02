package migrator

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
)

// AppliedHistory is what a revision table says a database holds: the
// migrations whose effects the history recorded, in the order a replay applies
// them, and the rows it was read from.
//
// Replaying Migrations on an empty database with [Migrator.MigrateUp], and
// Repeatables after them, rebuilds the schema the history produced;
// [AppliedHistory.ReplayProvider] holds both. An Atlas baseline stands for every file at
// or below it, so those files are in Migrations although they have no row. A
// checkpoint the database was bootstrapped from is the only checkpoint a
// history records, and the files below it have no row either, so a replay of
// Migrations bootstraps from that checkpoint in turn.
type AppliedHistory struct {
	Migrations []*Migration
	Revisions  []MigrationRevision
	// Repeatables are the repeatable migrations whose content is in effect in
	// the database, each with that content, in the order an up run executes
	// them: the file where it hashes to the digest recorded as applied, and
	// the body the record keeps otherwise. A directory read without
	// [WithRepeatableMigrations] contributes none.
	Repeatables []AppliedRepeatable
}

// AppliedRepeatable is a repeatable migration and the content of it in effect
// in the database.
type AppliedRepeatable struct {
	// Identity is the name the record keys the migration by.
	Identity string
	// Path is the file's path in the migration directory, empty when the
	// directory has no file for the identity and the content is the body the
	// record keeps.
	Path string
	// Checksum is the digest recorded as applied, which the content hashes
	// to.
	Checksum string
	// Migration carries the body the way a versioned up migration carries it.
	// A history [Migrator.AppliedHistory] returns never holds a nil one.
	Migration *Migration
}

// Versions lists the versions of the history's migrations in replay order.
func (h AppliedHistory) Versions() []int64 {
	return migrationVersions(h.Migrations)
}

// VersionKeys lists the identities the revision table records the history's
// migrations under, in the order of [AppliedHistory.Versions].
func (h AppliedHistory) VersionKeys() []string {
	return migrationVersionKeys(h.Migrations)
}

// Fingerprint identifies what a replay of the history runs: the versions in
// order with the SQL, or the native body, of each, and the content of the
// repeatable migrations after them. Two histories with one fingerprint run the
// same statements, wherever their files and revision rows came from. A
// migration built in code has no body to read and is an error.
func (h AppliedHistory) Fingerprint() (string, error) {
	sum := sha256.New()
	write := func(parts ...string) {
		for _, part := range parts {
			fmt.Fprintf(sum, "%d:%s", len(part), part)
		}
	}
	for _, migration := range h.Migrations {
		if migration.UpSQL == "" && migration.nativeUp == "" {
			return "", fmt.Errorf("migration %s has no SQL to identify it by", migration.RevisionVersion())
		}
		write("version", migration.RevisionVersion(), string(migration.UpTxMode), migration.UpSQL, migration.nativeFormat, migration.nativeUp)
	}
	for _, repeatable := range h.Repeatables {
		write("repeatable", repeatable.Identity, repeatable.Checksum)
	}
	return "sha256:" + hex.EncodeToString(sum.Sum(nil)), nil
}

// DirectoryHistories returns the histories that running every migration of the
// directory gives: the one of a database that ran each file, and, when the
// directory holds checkpoints, the one of a database the newest checkpoint
// bootstrapped. Each ends with the repeatable migrations. It reads no revision
// table.
//
// An Atlas repeatable migration is an [*UnreplayableHistoryError], as it is in
// [Migrator.AppliedHistory].
func (m *Migrator) DirectoryHistories() ([]AppliedHistory, error) {
	all := slices.Clone(m.migrationProvider.Migrations())
	slices.SortFunc(all, func(a, b *Migration) int { return cmp.Compare(a.Version, b.Version) })
	var repeatables []AppliedRepeatable
	for _, repeatable := range m.providerRepeatables() {
		repeatables = append(repeatables, AppliedRepeatable{
			Identity: repeatable.identity, Path: repeatable.path, Checksum: repeatable.checksum, Migration: repeatable.migration,
		})
	}
	every := AppliedHistory{Repeatables: repeatables}
	for _, migration := range all {
		if migration.isAtlasRepeatable() {
			return nil, &UnreplayableHistoryError{
				Reason: UnreplayableRepeatable, Version: migration.Version, VersionKey: migration.RevisionVersion(),
				Detail: "it is a repeatable migration, and its row records only its last run",
			}
		}
		if !migration.IsCheckpoint {
			every.Migrations = append(every.Migrations, migration)
		}
	}
	checkpoint := checkpointBootstrap(all, nil, 0)
	if checkpoint == nil {
		return []AppliedHistory{every}, nil
	}
	bootstrapped := AppliedHistory{Repeatables: repeatables}
	for _, migration := range all {
		if checkpointRunnable(migration, checkpoint, checkpoint.Version) {
			bootstrapped.Migrations = append(bootstrapped.Migrations, migration)
		}
	}
	return []AppliedHistory{every, bootstrapped}, nil
}

// Reasons an [UnreplayableHistoryError] gives.
const (
	// UnreplayableDirty is a revision that is not cleanly applied: a failed or
	// partial run, or a rollback that stopped halfway. What it left in the
	// database is not what any file says. For a repeatable migration it is an
	// unfinished attempt outside a transaction, a rolled-back one whose
	// record keeps no body for the content that applied before it, or two
	// attempts at the same time.
	UnreplayableDirty = "dirty"
	// UnreplayableMissingFile is an applied revision whose migration the
	// directory no longer holds. For a repeatable migration the record keeps no
	// body that hashes to the digest it applied.
	UnreplayableMissingFile = "missing_file"
	// UnreplayableRepeatable is an applied repeatable migration. Its row
	// records the last run of a file that ran more than once, which a single
	// replay does not reproduce.
	UnreplayableRepeatable = "repeatable"
	// UnreplayableOutOfOrder is a history that applied a lower version after a
	// higher one. A replay applies versions in order, so it would not run the
	// statements in the order the database ran them.
	UnreplayableOutOfOrder = "out_of_order"
	// UnreplayableChanged is a migration whose file changed after it applied,
	// so nothing in the directory holds the content the database ran. For a
	// versioned migration the file no longer accounts for the checksum its
	// revision recorded, under the rule an apply verifies before it runs; for a
	// repeatable migration the record keeps no body that hashes to the digest
	// it applied.
	UnreplayableChanged = "changed"
)

// UnreplayableHistoryError says why a history cannot be replayed into the
// schema it produced. A caller that checks a database against its history
// reports it as a history it could not check, never as a clean one.
type UnreplayableHistoryError struct {
	// Reason is one of the Unreplayable constants.
	Reason string
	// Version is the revision the reason is about. It is zero when the reason
	// is about a repeatable migration.
	Version    int64
	VersionKey string
	// Repeatable is the identity of the repeatable migration the reason is
	// about, and empty when the reason is about a revision.
	Repeatable string
	// Detail says what was found, for a person.
	Detail string
	// Err is the finding beneath the reason when another error type carries
	// it: a [*ChecksumMismatchError] for a versioned migration whose file
	// changed. It is nil otherwise.
	Err error
}

func (e *UnreplayableHistoryError) Error() string {
	if e.Repeatable != "" {
		return fmt.Sprintf("the applied history cannot be replayed: repeatable migration %s: %s", e.Repeatable, e.Detail)
	}
	return fmt.Sprintf("the applied history cannot be replayed: version %s: %s", e.VersionKey, e.Detail)
}

// Unwrap returns the finding beneath the reason, or nil.
func (e *UnreplayableHistoryError) Unwrap() error { return e.Err }

// AppliedHistory reads the revision table and returns the migrations its
// applied revisions name, or an [UnreplayableHistoryError] when the history
// does not say what the database holds. It writes nothing.
//
// A versioned migration whose file no longer accounts for the checksum its
// revision recorded is an [UnreplayableHistoryError] with reason
// [UnreplayableChanged] wrapping the [*ChecksumMismatchError] an apply refuses
// with: a replay would run the file as it is now, not what the database ran.
//
// When the provider loads repeatable migrations, it reads their record too.
// Each one whose file hashes to the applied digest is in Repeatables. A
// record whose last attempt did not finish, whose file is gone, or whose file
// changed after it applied is an [UnreplayableHistoryError] naming the
// repeatable migration, because no file in the directory is the content the
// database ran.
//
// Call it while holding the migration lock, as a [MigrationPlanGuard] does: a
// cooperating runner cannot then change the history between this read and the
// run that follows.
func (m *Migrator) AppliedHistory(ctx context.Context) (AppliedHistory, error) {
	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return AppliedHistory{}, fmt.Errorf("read the applied history: %w", err)
	}
	history, err := m.appliedHistory(revisions)
	if err != nil {
		return AppliedHistory{}, err
	}
	if err := m.refuseChangedAppliedFiles(revisions); err != nil {
		return AppliedHistory{}, err
	}
	history.Repeatables, err = m.appliedRepeatables(ctx)
	if err != nil {
		return AppliedHistory{}, err
	}
	return history, nil
}

func (m *Migrator) appliedHistory(revisions []MigrationRevision) (AppliedHistory, error) {
	for _, revision := range revisions {
		if revision.Dirty || revision.State != RevisionStateApplied || revision.Direction == MigrationDirectionDown {
			return AppliedHistory{}, &UnreplayableHistoryError{
				Reason: UnreplayableDirty, Version: revision.Version, VersionKey: revision.RevisionVersion(),
				Detail: fmt.Sprintf("the revision is %s, not cleanly applied", revisionStateWords(revision)),
			}
		}
	}
	if err := refuseOutOfOrderHistory(revisions); err != nil {
		return AppliedHistory{}, err
	}

	byVersion := make(map[int64]*Migration)
	for _, migration := range m.migrationProvider.Migrations() {
		byVersion[migration.Version] = migration
	}
	applied := m.effectiveAppliedVersionsFromRevisions(appliedRevisionVersions(revisions), revisions)
	keys := make(map[int64]string, len(revisions))
	for _, revision := range revisions {
		keys[revision.Version] = revision.RevisionVersion()
	}
	history := AppliedHistory{Revisions: revisions, Migrations: make([]*Migration, 0, len(applied))}
	for _, version := range applied {
		key := keys[version]
		if key == "" {
			key = fmt.Sprintf("%d", m.versionText(version))
		}
		migration, ok := byVersion[version]
		if !ok {
			return AppliedHistory{}, &UnreplayableHistoryError{
				Reason: UnreplayableMissingFile, Version: version, VersionKey: key,
				Detail: "the database records it as applied and the migration directory has no file for it",
			}
		}
		if migration.isAtlasRepeatable() {
			return AppliedHistory{}, &UnreplayableHistoryError{
				Reason: UnreplayableRepeatable, Version: version, VersionKey: key,
				Detail: "it is a repeatable migration, and its row records only its last run",
			}
		}
		history.Migrations = append(history.Migrations, migration)
	}
	slices.SortFunc(history.Migrations, func(a, b *Migration) int { return cmp.Compare(a.Version, b.Version) })
	return history, nil
}

// refuseChangedAppliedFiles refuses a history in which an applied file no
// longer accounts for the checksum its revision recorded. It asks the
// classification an apply asks before it runs.
//
// An apply also accepts mismatches that a coherent historical projection
// explains. Such a projection exists only where a version was applied after a
// higher one at a later time, and [refuseOutOfOrderHistory] refuses that
// history before this runs, so a drift check refuses a non-linear history an
// apply accepts, and says it is out of order rather than changed.
func (m *Migrator) refuseChangedAppliedFiles(revisions []MigrationRevision) error {
	classified, err := m.classifyAppliedChecksums(m.migrationProvider.Migrations(), revisions)
	if err != nil {
		return fmt.Errorf("verify the applied checksums: %w", err)
	}
	if len(classified.mismatches) == 0 {
		return nil
	}
	mismatch := classified.mismatches[0]
	return &UnreplayableHistoryError{
		Reason: UnreplayableChanged, Version: mismatch.Version, VersionKey: mismatch.RevisionKey,
		Detail: fmt.Sprintf("the checksum it recorded when it applied is %s and the directory's is %s: "+
			"its file, or the checksums the directory carries, changed after it applied", mismatch.Stored, mismatch.Computed),
		Err: mismatch,
	}
}

// refuseOutOfOrderHistory refuses a history in which a version was applied
// after a higher one. A row with no time, as a baseline can leave, says
// nothing about order and is left out.
func refuseOutOfOrderHistory(revisions []MigrationRevision) error {
	timed := make([]MigrationRevision, 0, len(revisions))
	for _, revision := range revisions {
		if !revision.AppliedAt.IsZero() {
			timed = append(timed, revision)
		}
	}
	slices.SortFunc(timed, func(a, b MigrationRevision) int { return cmp.Compare(a.Version, b.Version) })
	for position := 1; position < len(timed); position++ {
		lower, higher := timed[position-1], timed[position]
		if lower.AppliedAt.After(higher.AppliedAt) {
			return &UnreplayableHistoryError{
				Reason: UnreplayableOutOfOrder, Version: lower.Version, VersionKey: lower.RevisionVersion(),
				Detail: fmt.Sprintf("it was applied at %s, after version %s at %s",
					lower.AppliedAt.UTC().Format("2006-01-02T15:04:05.000Z"), higher.RevisionVersion(),
					higher.AppliedAt.UTC().Format("2006-01-02T15:04:05.000Z")),
			}
		}
	}
	return nil
}

func revisionStateWords(revision MigrationRevision) string {
	switch {
	case revision.Direction == MigrationDirectionDown:
		return "a rollback that did not finish"
	case revision.Dirty:
		return "dirty"
	default:
		return revision.State
	}
}

// DriftOutcome is what a drift check concluded.
type DriftOutcome string

const (
	// DriftClean is a target whose schema is the one its applied history
	// produces, over the scope the check compared.
	DriftClean DriftOutcome = "clean"
	// DriftDrifted is a target whose schema differs from the one its applied
	// history produces.
	DriftDrifted DriftOutcome = "drifted"
	// DriftUnable is a check that could not decide: the history could not be
	// replayed, the shadow database could not be used, or the comparison could
	// not read part of the target. It is never a clean result.
	DriftUnable DriftOutcome = "unable"
)

// ExpectedSchema says where a drift check took the schema of the applied
// history from.
type ExpectedSchema string

const (
	// ExpectedReplayed is a schema the check got from a replay of the history
	// on a shadow database.
	ExpectedReplayed ExpectedSchema = "replayed"
	// ExpectedStored is a schema that was stored with the migration directory
	// when it was pushed, after a replay of the same migrations.
	ExpectedStored ExpectedSchema = "stored"
)

// DriftCheck is the part of a run document that reports a drift check.
type DriftCheck struct {
	// Outcome is clean, drifted or unable.
	Outcome DriftOutcome `json:"outcome"`
	// ExpectedSchema says whether the check replayed the applied history or read
	// its stored schema. It is absent when the check stopped before it had a
	// schema to compare with.
	ExpectedSchema ExpectedSchema `json:"expected_schema,omitempty"`
	// Replayed and ReplayedKeys are the versions whose replay gives the expected
	// schema, in order: the check replayed them on the shadow database, or, for
	// a stored schema, the push did. They are absent when no version is applied.
	Replayed     []int64  `json:"replayed,omitempty"`
	ReplayedKeys []string `json:"replayed_keys,omitempty"`
	// ReplayedRepeatables are the identities of the repeatable migrations the
	// check replayed after the versions, in order. They are absent when it
	// replayed none.
	ReplayedRepeatables []string `json:"replayed_repeatables,omitempty"`
	// Stage and Reason say where and why a check came back unable; both are
	// absent otherwise. Reason is a stable code, such as an
	// [UnreplayableHistoryError] reason or a shadow-verification kind.
	Stage  string `json:"stage,omitempty"`
	Reason string `json:"reason,omitempty"`
	// Message says the same for a person.
	Message string `json:"message,omitempty"`
	// Findings are the differences a drifted check found, or the objects an
	// unable check could not compare. Each names an object, never a row.
	Findings []DriftFinding `json:"findings,omitempty"`
	// NotPlanned is a line for each enum whose values stand in another order in
	// the database than the applied history gives them, where nobody asked for
	// the order. Such an order is not drift, because no plan changes it. It is
	// absent when there is none.
	NotPlanned []string `json:"not_planned,omitempty"`
	// NotCompared is a line for each part of an object that the applied
	// migrations do not state and the check therefore did not compare, such as a
	// value of a ClickHouse named collection, for which a migration names an
	// environment variable. It is absent when there is none.
	NotCompared []string `json:"not_compared,omitempty"`
	// UnmatchedExclude are the exclude selectors that matched no object in the
	// database or in the replayed history, as written, in the order the run's
	// warning about them names them. Such a selector left nothing out of the
	// comparison. It is absent when every selector matched, when the check had
	// none, and when the check stopped before it compared.
	UnmatchedExclude []string `json:"unmatched_exclude,omitempty"`
}

// DriftFinding is one difference between the target and its replayed history.
type DriftFinding struct {
	Kind       string `json:"kind"`
	Object     string `json:"object,omitempty"`
	Table      string `json:"table,omitempty"`
	Column     string `json:"column,omitempty"`
	Constraint string `json:"constraint,omitempty"`
	Message    string `json:"message"`
}
