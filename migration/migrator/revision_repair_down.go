package migrator

import (
	"context"
	"fmt"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/repaircommand"
)

// repairRolledBackMigration repairs a revision a rollback left dirty.
//
//   - --resume-from runs the remaining down statements and then deletes the
//     revision. A rollback that reaches its last statement has un-applied the
//     migration, and Ptah records an un-applied migration by removing its row,
//     the same way a rollback that never failed does.
//   - Without it, a row whose down body already completed is finalized by
//     deleting the revision. This covers a previous repair that ran every
//     statement but stopped before deletion on a database-state safety check.
//   - Otherwise the revision is recorded applied, which is what Ptah has always
//     done and is right for the rollback that changed nothing: a transactional
//     down that rolled its body back, or a non-transactional one whose very
//     first statement failed, leaves the migration exactly as applied as it
//     was.
//   - Once the rollback has committed a statement the two outcomes are
//     opposites and the row cannot say which one the operator wants, so
//     neither is guessed. Recording applied there is the defect: it signs off
//     a migration as applied over a schema whose objects the rollback already
//     dropped (stokaro/ptah#995). --force still records it applied, for the
//     operator who restored the schema by hand -- that is a claim about the
//     metadata, which --force is documented to rewrite, and the PostgreSQL
//     unusable-index probe still stands between it and an applied row.
func (m *Migrator) repairRolledBackMigration(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	own ownTransactionRun,
) error {
	if opts.ResumeFrom <= 0 {
		return m.repairRolledBackMigrationWithoutResume(ctx, migration, revision, opts, own)
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		total := scoped.migrationStatementCount(migration.body(MigrationDirectionDown))
		flags := rollbackRepairFlags("--force ", *revision, ownTransactionRun{}, total, scoped.recoverySelection())
		if err := refuseUnknownStatementOutcomeResume(migration, revision, opts, flags); err != nil {
			return err
		}
		if err := refuseRollbackResumeOverChangedFile(
			*revision, total, scoped.repairRunner(*revision), scoped.recoverySelection(),
		); err != nil {
			return err
		}
		err := scoped.verifyCommittedPrefix(*revision, migration, MigrationDirectionDown, "resume the rollback")
		if err := settleUnprovenPrefix(err, opts, flags); err != nil {
			return err
		}
		if err := scoped.resumeRollback(ctx, migration, revision, opts.ResumeFrom); err != nil {
			return err
		}
		if err := scoped.refuseRollbackCompletionOverUnsafeIndex(ctx, migration); err != nil {
			return err
		}
		return scoped.deleteRolledBackRevision(ctx, migration)
	})
}

// refuseRollbackResumeOverChangedFile refuses to resume a rollback whose down
// file holds another number of statements than the rollback recorded. The
// statement number the revision records indexes into the file as it was, so a
// resume from it would run the wrong statements of the file as it is; the
// committed prefix can still match, because it is only the statements before
// the number. Neither record can be chosen from the row, so the refusal names
// both, as the hint `ptah migrations status` prints for the row does. A
// rollback that committed nothing indexes into nothing: a resume from 1 runs
// the down file as it is, which is how an operator retries a fixed one.
func refuseRollbackResumeOverChangedFile(
	revision MigrationRevision,
	total int,
	runner repaircommand.Runner,
	selection repaircommand.Selection,
) error {
	if revision.Applied <= 0 || revision.Total == total {
		return nil
	}
	return fmt.Errorf(
		"migration %s cannot resume the rollback: the previous attempt applied %d of %d down statements but the "+
			"down file now has %d; inspect the database, then use %s if you restored what the rollback reverted, "+
			"or %s if you finished the rollback by hand",
		revision.VersionLabel(),
		revision.Applied,
		revision.Total,
		total,
		repaircommand.Reconciled(revision.VersionLabel(), runner, selection),
		repaircommand.SetPrevious(selection),
	)
}

func (m *Migrator) repairRolledBackMigrationWithoutResume(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	own ownTransactionRun,
) error {
	if revision.Applied == revision.Total {
		return m.finalizeCompletedRollback(ctx, migration, revision, opts, own)
	}
	if !opts.Force && m.rollbackChangedSchema(revision) {
		total := m.migrationStatementCount(migration.body(MigrationDirectionDown))
		if m.RevisionMayHaveCommittedPart(*revision) {
			return partlyCommittedRollbackError(migration, revision, own, total, m.recoverySelection())
		}
		return rollbackRepairNeedsDirectionError(
			migration, revision, own, total, m.repairRunner(*revision), m.recoverySelection(),
		)
	}
	if err := m.refuseRepairOverUnsafeIndex(ctx, migration); err != nil {
		return err
	}
	return m.forceAppliedMigration(ctx, migration)
}

// finalizeCompletedRollback removes the revision of a rollback whose every
// down statement committed, as a rollback that recorded its end does. It
// mirrors [Migrator.repairCompletedUpMigration]: the committed prefix is
// verified, and where the index guard has to read what the body left, the
// session the committed statements left is restored first, read the way the
// body runs its own transactions (own).
func (m *Migrator) finalizeCompletedRollback(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
	own ownTransactionRun,
) error {
	err := m.verifyCommittedPrefix(*revision, migration, MigrationDirectionDown, "finalize the rollback")
	if err := settleUnprovenPrefix(err, opts, completedFlags); err != nil {
		return err
	}
	if !m.needsPostgresIndexPostcheck(migration, MigrationDirectionDown) {
		return m.deleteRolledBackRevision(ctx, migration)
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		if err := scoped.restoreSessionPrefix(
			ctx,
			migration,
			MigrationDirectionDown,
			revision.Total+1,
			revision.Total,
			own,
		); err != nil {
			return err
		}
		if err := scoped.refuseRollbackCompletionOverUnsafeIndex(ctx, migration); err != nil {
			return err
		}
		return scoped.deleteRolledBackRevision(ctx, migration)
	})
}

// rollbackChangedSchema reports whether the rollback can have changed the
// schema before it stopped: a down statement committed, one was in flight when
// the process died and whether it committed is unknown, or the one that failed
// may have committed a part of its work.
func (m *Migrator) rollbackChangedSchema(revision *MigrationRevision) bool {
	return revision.Applied > 0 || revision.StatementOutcomeUnknown() || m.RevisionMayHaveCommittedPart(*revision)
}

// rollbackEndings are the ways to end a stopped rollback that need no resume.
func rollbackEndings(selection repaircommand.Selection) string {
	return "--force to record it applied if the schema it reverted was restored, " +
		"or run " + repaircommand.SetPrevious(selection) + " if the rollback was finished by hand " +
		"(version 0 where this is the oldest migration in the directory)"
}

// partlyCommittedRollbackError refuses to guess how a rollback should end whose
// failed statement may have committed part of its work.
func partlyCommittedRollbackError(migration *Migration, revision *MigrationRevision, own ownTransactionRun, total int, selection repaircommand.Selection) error {
	if revision.LacksFailureNote() {
		return fmt.Errorf(
			"migration %d stopped while rolling back in a statement that can commit part of its work before it fails, and the "+
				"revision does not say what the database kept; inspect the database, then rerun with %s",
			migration.versionText(), rollbackRepairFlags("", *revision, own, total, selection))
	}
	return fmt.Errorf(
		"migration %d stopped while rolling back in down statement %d of %d, which can commit part of its work before it "+
			"fails; inspect the database, then rerun with %s",
		migration.versionText(), revision.Applied+1, revision.Total, rollbackRepairFlags("", *revision, own, total, selection))
}

// rollbackRepairFlags words what ends a rollback that stopped in a statement of
// which the row does not say what it left. force is the flag a resume needs
// beside its own. A resume is offered only for a body that can be resumed: a
// down file that opens its own transactions cannot, and neither can one that
// holds another number of statements now (total) than the rollback recorded.
func rollbackRepairFlags(force string, revision MigrationRevision, own ownTransactionRun, total int, selection repaircommand.Selection) string {
	if !own.blocks.Empty() || revision.Applied > 0 && revision.Total != total {
		return rollbackEndings(selection)
	}
	return resumeFlags(force, revision, total) + ", with " + rollbackEndings(selection)
}

// rollbackRepairNeedsDirectionError renders the refusal to guess how a
// half-finished rollback should end. It reports how far the rollback got and
// names every lever that ends it, with the numbers the operator needs to choose
// between them. --resume-from is offered only when the row can say which
// statement to resume from, and the body can be resumed: a down file that
// runs in transactions it opens itself (own) cannot (see
// [ownTransactionsResumeError]).
func rollbackRepairNeedsDirectionError(
	migration *Migration,
	revision *MigrationRevision,
	own ownTransactionRun,
	total int,
	runner repaircommand.Runner,
	selection repaircommand.Selection,
) error {
	if revision.RollbackLeftUnknown() {
		return fmt.Errorf(
			"migration %d stopped while rolling back and the rollback of its transaction may have left some statements in "+
				"place; inspect the database, then rerun with --force --resume-from 1 to run the down migration again if "+
				"nothing of it stayed, or with %s",
			migration.versionText(), rollbackEndings(selection),
		)
	}
	if resumesUnknownUnit(migration, revision) {
		return fmt.Errorf(
			"migration %d stopped while rolling back, and whether down unit %d took effect is unknown; rerun with "+
				"--resume-from %d to have the provider check the unit again and finish the rollback, or with %s",
			migration.versionText(),
			revision.Applied+1,
			revision.Applied+1, rollbackEndings(selection),
		)
	}
	if revision.StatementOutcomeUnknown() {
		return fmt.Errorf(
			"migration %d stopped while rolling back and the outcome of %q is unknown; inspect the database, then rerun with %s",
			migration.versionText(),
			revision.ErrorStatement,
			rollbackRepairFlags("--force ", *revision, own, total, selection),
		)
	}
	if !own.blocks.Empty() {
		return ownTransactionsDownRepairError(migration, revision, selection)
	}
	// The resume this refusal would name refuses a down file whose count
	// changed, so the refusal names what that one names.
	if err := refuseRollbackResumeOverChangedFile(*revision, total, runner, selection); err != nil {
		return err
	}
	return fmt.Errorf(
		"migration %d stopped while rolling back: %d of %d down statements committed; "+
			"rerun with --resume-from %d to run the remaining down statements and remove the revision, with %s",
		migration.versionText(),
		revision.Applied,
		revision.Total,
		revision.Applied+1, rollbackEndings(selection),
	)
}

// resumeRollback runs the down statements from resumeFrom to the end, outside
// any transaction, recording progress durably around each one exactly the way
// the original non-transactional rollback did. A statement that fails leaves
// the revision pointing at the new failure, so the operator can fix it and
// resume again from a later statement.
func (m *Migrator) resumeRollback(
	ctx context.Context,
	migration *Migration,
	revision *MigrationRevision,
	resumeFrom int,
) error {
	return m.resumeMigrationDirectionOnSession(ctx, migration, revision, resumeFrom, MigrationDirectionDown)
}

// deleteRolledBackRevision removes the revision of a migration whose rollback
// has now run to its last statement, with the same SQL and the same
// cancellation-proof write context a rollback that never failed uses.
func (m *Migrator) deleteRolledBackRevision(ctx context.Context, migration *Migration) error {
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	deleteSQL := sqlutil.Rebind(m.conn.Info().Dialect, m.deleteMigrationSQL())
	if err := m.deleteMigrationRevisionOn(recordCtx, m.conn, migration, deleteSQL); err != nil {
		return fmt.Errorf("failed to record migration reversion %d: %w", m.versionText(migration.Version), err)
	}
	m.logger.Info(
		"Completed rollback of migration",
		"version", m.logVersion(migration.Version),
		"description", migration.Description,
	)
	return nil
}

// refuseUpResumeOverRecordedRollback refuses an up-direction --resume-from over
// a row a rollback almost certainly wrote.
//
// Rows written before Ptah recorded the direction read as up rows even when a
// rollback wrote them, so --resume-from would replay the up body over a
// partially reverted schema -- the defect directional recording closes for rows
// written from here on. The statement totals still discriminate whenever the
// two bodies differ in length: a dirty row whose total matches the down body
// and not the up body cannot have come from this up body. Refusing those is
// fail-closed; it never runs SQL on a guess, and it cannot fire on a row whose
// total matches the up body it would replay.
//
// --force overrides it, because which direction a row records is metadata, and
// --force is the documented way to overrule the metadata. Rows whose two bodies
// happen to have the same statement count stay ambiguous and are not caught.
func (m *Migrator) refuseUpResumeOverRecordedRollback(
	migration *Migration,
	revision *MigrationRevision,
	opts RepairMigrationOptions,
) error {
	if opts.Force || revision == nil || !revision.Dirty || revision.Total <= 0 {
		return nil
	}
	upCount := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	downCount := m.migrationStatementCount(migration.body(MigrationDirectionDown))
	if revision.Total == upCount || revision.Total != downCount {
		return nil
	}
	return fmt.Errorf(
		"migration %d records %d statements, which matches its down body (%d) and not its up body (%d): "+
			"the row predates directional rollback recording, and --resume-from would replay the up body over a "+
			"schema a rollback already changed; finish the rollback manually, "+
			"or rerun with --force to replay the up body anyway",
		m.versionText(migration.Version),
		revision.Total,
		downCount,
		upCount,
	)
}
