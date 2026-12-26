package migrator

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/clisurface"
	"ptah.run/internal/execoutcome"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/servercode"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/txcontrol"
)

// A statement such as a CALL or a T-SQL block can commit a part of its work and
// then fail (txcontrol.CommitsPart), and some errors of a server do not say
// whether the statement took effect ([servercode.OutcomeOpen]). Whether the
// database kept something is known only when the statement fails: from the
// transaction around it, or from the server's answer. A failure record of such a
// statement ends with one of these notes, so that a later command reads the
// answer from the row. The Atlas revision table has no other column for it. A
// row with neither note comes from another tool or an older Ptah and does not
// say; see [Migrator.RevisionMayHaveCommittedPart] and [unknownOutcomeRecorded].
const (
	committedPartNote = " (the statement ran outside a transaction and may have committed part of its work)"
	keptNothingNote   = " (the database kept nothing of the statement)"
)

// statementRemains is what a failed statement left in the database.
type statementRemains uint8

const (
	// remainsUnsaid is a statement that runs whole or not at all and that the
	// server refused, so its failure needs no note.
	remainsUnsaid statementRemains = iota
	// remainsNothing is a statement that can commit a part of its work and did
	// not, or one whose error leaves that open and that was taken back.
	remainsNothing
	// remainsPart is one that may have.
	remainsPart
)

// note is the text the recorded error ends with.
func (r statementRemains) note() string {
	switch r {
	case remainsNothing:
		return keptNothingNote
	case remainsPart:
		return committedPartNote
	default:
		return ""
	}
}

// failedStatementRemains is [remainsAfter] for a failure of the migrator's own
// connection. A provider says of its units itself what a failure left.
func (m *Migrator) failedStatementRemains(failure error, txMode MigrationTxMode) statementRemains {
	if m.grammar().hasUnits() {
		return remainsUnsaid
	}
	return remainsAfter(failure, m.connectionDialect(), txMode)
}

// remainsAfter says what the statement of dialect's SQL that stopped a body in
// txMode left in the database.
//
// Outside a transaction it may have committed a part, unless it was not sent,
// it ran in a transaction of the body that the failure took back, or the
// server's answer proves that nothing stayed ([migratorext.Refusals] and
// [migratorext.PartialWrites]). In the migration's transaction it left nothing.
// The exception is a T-SQL batch whose rollback did not succeed, because a
// procedure can end that transaction.
func remainsAfter(failure error, dialect string, txMode MigrationTxMode) statementRemains {
	execErr, ok := errors.AsType[*MigrationExecutionError](failure)
	if !ok || execErr.unit {
		return remainsUnsaid
	}
	if !txcontrol.CommitsPart(execErr.sentText(), dialect) && !servercode.WrittenOutcomeOpen(failure.Error()) {
		return remainsUnsaid
	}
	if own, ok := errors.AsType[*committedProgressFailure](failure); ok && own.tookBack {
		return remainsNothing
	}
	if txMode != MigrationTxModeNone {
		_, rolledBack := migrationTransactionRollbackVersion(failure)
		if rolledBack || !sqlserverbatch.Reads(dialect) {
			return remainsNothing
		}
		return remainsPart
	}
	if marked, ran := errors.AsType[*markedStatementError](execErr.Err); !ran || marked.keptNothing {
		return remainsNothing
	}
	return remainsPart
}

// answeredFailure is the failure of statement, which ran on the session q
// outside a transaction, with what the engine's rules say about it: whether its
// outcome is unknown, and, for a statement that can commit a part of its work,
// whether the database kept nothing of it.
func answeredFailure(
	ctx context.Context, q migratorext.Queryer, services migratorext.Services, dialect, statement string, err error,
) *markedStatementError {
	failure := &markedStatementError{err: err, outcomeUnknown: execoutcome.Unknown(err)}
	tokens := significantSQLTokens(statement, dialect)
	if len(tokens) == 0 {
		return failure
	}
	if !txcontrol.CommitsPart(statement, dialect) {
		return failure
	}
	if writes := services.PartialWrites; writes != nil {
		failure.outcomeUnknown = failure.outcomeUnknown || writes.MayHaveKeptRows(ctx, q, tokens, len(statement), err)
		failure.keptNothing = !failure.outcomeUnknown
		return failure
	}
	failure.keptNothing = services.Refusals != nil &&
		services.Refusals.RanNothing(ctx, q, migratorext.FailedStatement{Text: statement, Tokens: tokens, Err: err})
	return failure
}

// RevisionMayHaveCommittedPart reports whether the failed statement of a dirty
// revision may have committed part of its work: it is one that can commit
// before it fails, such as a BEGIN ... END block on SQL Server, a CALL on
// PostgreSQL, MySQL, MariaDB and Oracle, an Oracle block that calls a routine,
// or an INSERT on ClickHouse, and nothing shows that the database kept nothing
// of it.
//
// A row this version of Ptah wrote says which of the two happened. Any other
// row does not, so the recorded statement alone decides: a row that does not
// say what happened is not evidence that nothing did.
//
// Running the statement again can repeat what committed, and resuming after it
// can skip what did not, so `ptah migrations up --allow-dirty` refuses such a
// revision. The failed statement is the one after [MigrationRevision.Applied].
// The result is false for a clean revision, and for one whose statement has an
// unknown outcome ([MigrationRevision.StatementOutcomeUnknown]).
func (m *Migrator) RevisionMayHaveCommittedPart(revision MigrationRevision) bool {
	switch {
	case !revision.Dirty, revision.StatementOutcomeUnknown(), strings.HasSuffix(revision.Error, keptNothingNote):
		return false
	case strings.HasSuffix(revision.Error, committedPartNote):
		return true
	case revision.Error == "", revision.ErrorStatement == "", isShortened(revision.ErrorStatement):
		// Only this version shortens a statement, and it would have said so.
		return false
	case m.grammar().hasUnits(), m.RevisionBodyFormat(revision) != "":
		return false
	default:
		return txcontrol.CommitsPart(revision.ErrorStatement, m.connectionDialect())
	}
}

// refusePartlyCommittedRerun refuses a retry that would run again a statement
// that may have committed part of its work
// ([Migrator.RevisionMayHaveCommittedPart]). It runs before the pre-migration
// checks and before the revision row is touched, so a refusal leaves what the
// failed run recorded as it found it.
func (m *Migrator) refusePartlyCommittedRerun(
	ctx context.Context,
	migration *Migration,
	own ownTransactionRun,
	plan upRetryPlan,
) error {
	if !plan.committedPart {
		return nil
	}
	total := m.migrationStatementCount(migration.body(MigrationDirectionUp))
	runner := repaircommand.DefaultRunner
	if !own.blocks.Empty() {
		runner = repaircommand.GolangMigrate
	}
	return &partlyCommittedResumeError{
		failed: repaircommand.FailedStatement{
			Version:   m.VersionLabel(migration.Version),
			Index:     plan.resumeFrom,
			Total:     plan.readTotal,
			Changed:   plan.readTotal != total,
			Unsaid:    plan.unsaid,
			Runner:    runner,
			Selection: m.recoverySelection(),
		},
		surface: clisurface.From(ctx),
	}
}

// partlyCommittedResumeError refuses to run again, on a retry, the statement a
// run with no transaction around it failed in when that statement may have
// committed part of its work ([Migrator.RevisionMayHaveCommittedPart]).
type partlyCommittedResumeError struct {
	failed repaircommand.FailedStatement
	// surface is the binary the caller ran, which says who runs the repair.
	surface clisurface.Surface
}

func (e *partlyCommittedResumeError) Error() string {
	if e.failed.Unsaid {
		return fmt.Sprintf(
			"migration %s cannot resume automatically: the statement that failed can commit part of its work before it "+
				"fails, and the revision does not say what the database kept, so running the file again could repeat it; "+
				"inspect the database: %s%s",
			e.failed.Version, e.failed.Endings(), e.surface.RepairNote())
	}
	return fmt.Sprintf(
		"migration %s cannot resume automatically: statement %d can commit part of its work before it fails, and "+
			"the database may have kept some of it, so running it again could repeat that part; inspect the database: %s%s",
		e.failed.Version, e.failed.Index, e.failed.Endings(), e.surface.RepairNote())
}

// partlyCommittedRepairError refuses to record applied, without a statement to
// resume from, a file whose failed statement may have committed part of its
// work.
func partlyCommittedRepairError(migration *Migration, revision *MigrationRevision, own ownTransactionRun) error {
	const rest = "repair without --resume-from would mark the rest applied without running it: inspect the database, then rerun with"
	if revision.LacksFailureNote() {
		return fmt.Errorf(
			"migration %d failed in a statement that can commit part of its work before it fails, and the revision does not "+
				"say what the database kept; %s %s", migration.versionText(), rest, upRepairFlags("", *revision, own))
	}
	return fmt.Errorf(
		"migration %d failed in statement %d of %d, which can commit part of its work before it fails; %s %s",
		migration.versionText(), revision.Applied+1, revision.Total, rest, upRepairFlags("", *revision, own))
}

// upRepairFlags words the flags of the repairs that end an up migration that
// stopped in the statement after the ones revision counts, for a row that does
// not say what the statement left. force is the flag a resume needs beside its
// own. A body that opens its own transactions cannot be resumed.
func upRepairFlags(force string, revision MigrationRevision, own ownTransactionRun) string {
	const record = "--force alone once you have finished the migration yourself"
	if !own.blocks.Empty() {
		return record
	}
	return resumeFlags(force, revision, revision.Total) + ", or with " + record
}

// resumeFlags words the flags of the repairs that resume a body of total
// statements that stopped in the one after those revision counts: one that runs
// the statement again and, where a statement comes after it, one that does not.
// A row of another writer does not say that the statement is the one that failed
// ([MigrationRevision.LacksFailureNote]), so nothing resumes after it.
func resumeFlags(force string, revision MigrationRevision, total int) string {
	failed := revision.Applied + 1
	if revision.LacksFailureNote() {
		return fmt.Sprintf("%s--resume-from %d if it kept nothing of statement %d and of the ones after it", force, failed, failed)
	}
	again := fmt.Sprintf("%s--resume-from %d if it kept nothing of the statement", force, failed)
	if failed >= total {
		return again
	}
	return again + fmt.Sprintf(
		", with %s--resume-from %d if the statement did its work or you have finished it by hand", force, failed+1)
}
