package migrator

import (
	"context"
	"fmt"
	"path"

	"ptah.run/core/platform/capability"
	"ptah.run/dbschema"
	"ptah.run/internal/migrateclean"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/servercode"
	"ptah.run/migration/migrationfile"
)

// MigrationTxMode controls how pending up migrations are wrapped in
// transactions.
type MigrationTxMode string

const (
	// MigrationTxModeFile wraps each pending migration file in its own
	// transaction unless the file explicitly selects none.
	MigrationTxModeFile MigrationTxMode = "file"
	// MigrationTxModeAll wraps all pending migration files in one transaction.
	MigrationTxModeAll MigrationTxMode = "all"
	// MigrationTxModeNone applies pending migration files without creating
	// migration transactions unless a file explicitly selects file.
	MigrationTxModeNone MigrationTxMode = "none"
)

func normalizeMigrationTxMode(mode MigrationTxMode) MigrationTxMode {
	if mode == "" {
		return MigrationTxModeFile
	}
	return mode
}

func resolveMigrationFileTxMode(global MigrationTxMode, file migrationfile.FileTxMode) (MigrationTxMode, error) {
	switch global {
	case MigrationTxModeFile, MigrationTxModeAll, MigrationTxModeNone:
	default:
		return "", fmt.Errorf("invalid tx-mode %q: expected file, all, or none", global)
	}

	switch file {
	case migrationfile.FileTxModeUnspecified:
		return global, nil
	case migrationfile.FileTxModeFile, migrationfile.FileTxModeNone:
		return MigrationTxMode(file), nil
	default:
		return "", fmt.Errorf("invalid migration file txmode %q: expected file, none, or empty", file)
	}
}

// ResolveAtlasDirectiveTxMode combines a global transaction mode with the
// mode an `-- atlas:txmode` directive selects, under the rule that family
// already answers to: the directive overrides the global mode, except under
// `all`, where the combination is refused rather than resolved.
//
// The directive is not only a migration file's: a declarative plan file
// carries the same header, and reading the same line to mean two different
// things depending on which artifact carried it is the defect this shared
// rule exists to prevent (stokaro/ptah#1700): the migrator resolves a
// migration file's directive and the CLI resolves a plan file's directive
// through this one function.
//
// source names the artifact for the refusal -- a migration file's path and
// description, or a plan file's path.
func ResolveAtlasDirectiveTxMode(
	global MigrationTxMode,
	file migrationfile.FileTxMode,
	source string,
) (MigrationTxMode, error) {
	if global == MigrationTxModeAll && file != migrationfile.FileTxModeUnspecified {
		return "", migrationfile.NewAtlasTxModeDirectiveError(fmt.Sprintf(
			"cannot set txmode directive to %q in %q when txmode %q is set globally",
			file,
			source,
			MigrationTxModeAll,
		))
	}
	return resolveMigrationFileTxMode(global, file)
}

func (m *Migrator) resolveUpMigrationTxMode(migration *Migration) (MigrationTxMode, error) {
	fileMode := migration.parsedUpTxModeForDialect(m.connectionDialect())
	if fileMode.Err != nil {
		return "", fileMode.Err
	}
	if m.txMode == MigrationTxModeAll && fileMode.Mode != migrationfile.FileTxModeUnspecified &&
		fileMode.Source != migrationfile.FileTxModeSourceAtlas {
		if fileMode.Source == migrationfile.FileTxModeSourcePtah && fileMode.Mode == migrationfile.FileTxModeNone {
			return "", fmt.Errorf("migration %d is marked no_transaction and cannot run with tx-mode all", m.versionText(migration.Version))
		}
		return "", fmt.Errorf(
			"migration %d selects txmode %q and cannot run with tx-mode all",
			m.versionText(migration.Version),
			fileMode.Mode,
		)
	}
	mode, err := ResolveAtlasDirectiveTxMode(
		m.txMode,
		fileMode.Mode,
		migrationTxModeSourceName(migration.upSourcePath, migration.Description),
	)
	if err != nil {
		return "", err
	}
	if m.replaysWithoutATransaction(migration, m.fileModeRefusesBeforeTheRun(migration)) {
		return MigrationTxModeNone, nil
	}
	return m.effectiveTxMode(mode), nil
}

// replaysWithoutATransaction is the rule a replay under
// [Migrator.WithAppliedHistoryReplay] chooses an up file's mode by. It reports
// whether migration replays without a transaction, given refused, whether
// tx-mode file refused the file. A file with no txmode directive that a run
// without a transaction accepts ran without one, since it ran at all, and
// replays without one. A file whose directive names a mode replays in it, a
// file both modes refuse keeps tx-mode file and its refusal, and a run that
// replays nothing keeps its mode for every file.
//
// Three refusals count:
//   - the checks a run asks of every file before the first of them runs
//     ([Migrator.fileModeRefusesBeforeTheRun]);
//   - on MySQL and MariaDB, the checks of the database's state the
//     transaction witness asks before the file's first statement, such as a
//     table that is not InnoDB ([Migrator.requireTransactionalTarget]);
//   - a server's refusal of a statement inside the file's one transaction on
//     a target whose rollback undoes schema changes
//     ([Migrator.refusedInItsTransaction]). The transaction rolls back, and
//     the replay runs the file again without one, after the engine puts back
//     what the rollback left ([Migrator.captureRetryResidue]).
func (m *Migrator) replaysWithoutATransaction(migration *Migration, refused bool) bool {
	return refused && m.replaysHistory && migration.replaysOutsideATransaction(m.conn)
}

// replaysOutsideATransaction reports whether a replay on conn runs the up body
// of m without a transaction once a run in one refused the body for being in
// one: the body names no transaction mode for conn's dialect, and a run
// without a transaction accepts it. A body that names a mode replays in it,
// and one that both modes refuse keeps its transaction and its refusal.
//
// It is the one rule both replays read: the replay of applied history
// ([Migrator.WithAppliedHistoryReplay]) and the replay of a directory onto a
// dev database ([Migration.UpForReplay]). Two copies would agree when the
// second is written and stop agreeing when the first changes, and then a drift
// check and a migrate diff over one directory would replay a file apart.
func (m *Migration) replaysOutsideATransaction(conn *dbschema.DatabaseConnection) bool {
	return m.parsedUpTxModeForDialect(databaseConnectionDialect(conn)).Mode == migrationfile.FileTxModeUnspecified &&
		noTransactionRefusal(conn, m, MigrationDirectionUp, m.versionText()) == nil
}

// WithReplayTxMode loads a directory whose replay onto a dev database
// ([Migration.UpForReplay]) answers for a run of `migrations up` in mode,
// rather than for applied history, which may have been applied in any mode.
//
// In [MigrationTxModeFile] and [MigrationTxModeAll] a file that names no
// transaction mode and that a transaction refuses is refused, as that run
// refuses it: by the check before the file's first statement, such as CREATE
// INDEX CONCURRENTLY beside another statement on PostgreSQL, or by the server,
// such as an enum value used in the transaction that added it. In
// [MigrationTxModeNone], and without this option, such a file replays without
// a transaction, as a run in that mode applies it. A file that names a mode
// replays in it whatever the option says.
func WithReplayTxMode(mode MigrationTxMode) FSProviderOption {
	return func(p *FSMigrationProvider) {
		p.replayTxMode = mode
	}
}

// replayKeepsItsTransaction reports whether m's replay answers for a run that
// keeps a file in its transaction and refuses what the transaction refuses;
// see [WithReplayTxMode].
func (m *Migration) replayKeepsItsTransaction() bool {
	return m.replayTxMode == MigrationTxModeFile || m.replayTxMode == MigrationTxModeAll
}

// transactionRefusesUp reports whether the check a run asks of m's up body
// before it runs the body in a transaction refuses the body for being in one,
// such as CREATE INDEX CONCURRENTLY beside another statement on PostgreSQL
// ([Migrator.refuseWhatATransactionRefuses] asks the same check).
func (m *Migration) transactionRefusesUp(conn *dbschema.DatabaseConnection) bool {
	refuse := m.refuseInsideTransaction(MigrationDirectionUp)
	return refuse != nil && refuse(conn) != nil
}

// fileModeRefusesBeforeTheRun reports whether a run in tx-mode file refuses
// migration's up body for being in a transaction, by the checks a run asks of
// every file before the first of them runs: [Migrator.refuseBodyForItsMode]
// and [Migrator.refuseWhatATransactionRefuses].
//
// A file that runs without a transaction in tx-mode file anyway, because the
// target runs each query on its own or the file runs alone outside one (see
// [Migrator.ownTransactionMode]), is not refused.
func (m *Migrator) fileModeRefusesBeforeTheRun(migration *Migration) bool {
	if m.effectiveTxMode(MigrationTxModeFile) != MigrationTxModeFile {
		return false
	}
	own, err := m.ownTransactionMode(migration, MigrationTxModeFile, MigrationDirectionUp)
	if err != nil || own.mode != MigrationTxModeFile {
		return false
	}
	return m.refuseBodyForItsMode(migration, MigrationDirectionUp, own) != nil ||
		m.refuseWhatATransactionRefuses(migration, MigrationDirectionUp, own) != nil
}

// refusedInItsTransaction reports whether err is a server's refusal of a
// statement of migration's up body because it ran inside a transaction, in a
// run whose refusal [Migrator.refusableInItsTransaction] reads. The rollback
// undoes the file's schema changes and rows, so the file can run again without
// a transaction; what a rollback does not undo is put back first, as
// [Migrator.replaysWithoutATransaction] says. A refusal the static checks
// cannot see is one of these: a COMMIT inside a procedure the file calls, or
// an enum value the file adds and then uses.
func (m *Migrator) refusedInItsTransaction(migration *Migration, txMode MigrationTxMode, err error) bool {
	return refusedForATransaction(m.conn, err) && m.refusableInItsTransaction(migration, txMode)
}

// refusableInItsTransaction reports whether a run of migration's up body in
// txMode sends the whole body in one transaction of the migrator's, so that
// a server's refusal of a statement for being in it rolls the whole body
// back.
func (m *Migrator) refusableInItsTransaction(migration *Migration, txMode MigrationTxMode) bool {
	if txMode != MigrationTxModeFile {
		return false
	}
	own, ownErr := m.ownTransactionMode(migration, txMode, MigrationDirectionUp)
	return ownErr == nil && own.mode == MigrationTxModeFile && own.blocks.Empty()
}

// refusedForATransaction reports whether err is the server's refusal of a
// statement because it ran inside a transaction
// ([servercode.RefusedInATransaction]), on a target that rolls schema changes
// back with the transaction (capability.TransactionalDDL). Only there does a
// second run without a transaction start from where the first one did. A
// target whose rollback leaves schema changes in place, such as CockroachDB,
// is never asked to run the body twice.
func refusedForATransaction(conn *dbschema.DatabaseConnection, err error) bool {
	return servercode.RefusedInATransaction(err) && conn.Info().Capabilities.Has(capability.TransactionalDDL)
}

// captureRetryResidue reads what a rollback would leave of migration's up body,
// when a replay may run the body again without a transaction after the server
// refuses it in txMode, and returns the function that puts it back; see
// [captureRollbackResidue]. Where no second run can follow, it reads nothing,
// and the function does nothing.
func (m *Migrator) captureRetryResidue(
	ctx context.Context,
	migration *Migration,
	txMode MigrationTxMode,
) (func(context.Context) error, error) {
	if m.conn.Writer().IsDryRun() ||
		!m.replaysWithoutATransaction(migration, m.refusableInItsTransaction(migration, txMode)) {
		return putBackNothing, nil
	}
	return captureRollbackResidue(ctx, m.bodyConnection())
}

// captureRollbackResidue reads session, the session a body is about to run
// on, through its engine's [migratorext.RollbackResidue], and returns the
// function that puts back on session what a rollback of the body leaves. An
// engine with none returns a function that does nothing.
func captureRollbackResidue(ctx context.Context, session *dbschema.DatabaseConnection) (func(context.Context) error, error) {
	residue := servicesFor(session).RollbackResidue
	if residue == nil {
		return putBackNothing, nil
	}
	scope := migratorext.ResidueScope{Schemas: migrateclean.ClaimedSchemas(session), ServerVersion: session.Info().Version}
	restore, err := residue.Capture(ctx, session, scope)
	if err != nil {
		return nil, fmt.Errorf("read what a rollback would leave on the session: %w", err)
	}
	return restore, nil
}

// putBackNothing is the restore of a body whose rollback leaves nothing to
// put back.
func putBackNothing(context.Context) error { return nil }

func (m *Migrator) resolveDownMigrationTxMode(migration *Migration) (MigrationTxMode, error) {
	fileMode := migration.parsedDownTxModeForDialect(m.connectionDialect())
	if fileMode.Err != nil {
		return "", fileMode.Err
	}
	mode, err := resolveMigrationFileTxMode(MigrationTxModeFile, fileMode.Mode)
	if err != nil {
		return "", err
	}
	return m.effectiveTxMode(mode), nil
}

func migrationTxModeSourceName(sourcePath, description string) string {
	if sourcePath != "" {
		return path.Base(sourcePath)
	}
	return description
}
