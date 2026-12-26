package migrator

import (
	"context"
	"errors"

	"ptah.run/dbschema"
	"ptah.run/internal/execoutcome"
	"ptah.run/internal/migratorext"
)

// rollbackLeftUnknownError is what a revision row records in place of the failure
// when the rollback of the body's transaction may have left some statements in
// place and no count of leading statements describes them.
const rollbackLeftUnknownError = "the rollback of the migration's transaction may have left some statements in place"

// rollbackLeftSomeError is how a released Ptah spells [rollbackLeftUnknownError].
// It is read and not written: a row whose outcome is unknown must not read as one
// that kept nothing.
const rollbackLeftSomeError = "the rollback of the migration's transaction left some statements in place and undid others"

// rollbackLeftUnknown reports whether recorded, a row's error, is one of them.
func rollbackLeftUnknown(recorded string) bool {
	return recorded == rollbackLeftUnknownError || recorded == rollbackLeftSomeError
}

// rollbackLeftUnknownFailure is a failure whose rollback may have left statements
// in place that the revision row cannot count. See [rollbackLeftUnknownError].
type rollbackLeftUnknownFailure struct {
	err error
}

func (e *rollbackLeftUnknownFailure) Error() string { return e.err.Error() }

func (e *rollbackLeftUnknownFailure) Unwrap() error { return e.err }

// bodyStage is how far a migration body got when its transaction stopped.
type bodyStage uint8

const (
	// bodyNotStarted means no statement of the body was sent.
	bodyNotStarted bodyStage = iota
	// bodyStopped means the failure itself says where the body stopped.
	bodyStopped
	// bodyFinished means every statement of the body ran.
	bodyFinished
)

// bodyTransaction is the transaction the migrator opened for a body.
type bodyTransaction struct {
	// session is the connection the transaction was opened on, and conn runs
	// statements in it.
	session, conn *dbschema.DatabaseConnection
	// mark is what the engine left in it; see [migratorext.TransactionMark].
	mark string
	// ran counts the statements that ran in the transaction, and held is that
	// count when the mark was last read and still held: none of the statements
	// up to there ended the transaction.
	ran, held int
}

// markTransaction leaves the engine's mark in the transaction conn runs in, before
// any statement of a body. A dry run and an engine without a mark leave nothing.
func (m *Migrator) markTransaction(ctx context.Context, session, conn *dbschema.DatabaseConnection) (*bodyTransaction, error) {
	transaction := &bodyTransaction{session: session, conn: conn}
	service := m.services().TransactionMark
	if service == nil || m.conn.Writer().IsDryRun() {
		return transaction, nil
	}
	var err error
	transaction.mark, err = service.Place(ctx, conn)
	return transaction, err
}

// transactionWatchContextKey carries the [transactionWatch] of a body.
type transactionWatchContextKey struct{}

// transactionWatch counts the statements of one body that ran in transaction, and
// reads the mark after the ones that can end it.
type transactionWatch struct {
	transaction *bodyTransaction
	service     migratorext.TransactionMark
	statements  []string
}

// withTransactionWatch has every statement of the body sqlText counted in
// transaction. A transaction without a mark is not watched.
func (m *Migrator) withTransactionWatch(ctx context.Context, transaction *bodyTransaction, sqlText string) context.Context {
	service := m.services().TransactionMark
	if service == nil || transaction.mark == "" {
		return ctx
	}
	return context.WithValue(ctx, transactionWatchContextKey{}, &transactionWatch{
		transaction: transaction, service: service, statements: splitSQLStatementsForConnection(m.conn, sqlText),
	})
}

// watchTransaction counts the statement of event, which ran, in the transaction
// that ctx watches, if it watches one.
func watchTransaction(ctx context.Context, event StatementEvent) {
	watch, _ := ctx.Value(transactionWatchContextKey{}).(*transactionWatch)
	if watch == nil {
		return
	}
	transaction := watch.transaction
	transaction.ran++
	later := watch.statements[min(event.Index, len(watch.statements)):]
	if watch.service.AskAfter(event.Statement, later) &&
		watch.service.State(ctx, transaction.conn, transaction.mark) == migratorext.MarkHeld {
		transaction.held = transaction.ran
	}
}

// rollbackEvidence gathers what an engine's [migratorext.RollbackSurvivors] reads
// about a body that is about to be rolled back. It has to run before the rollback
// is sent, because the rollback ends the transaction whatever had happened to it.
// An engine with no such service gets the zero value.
//
// A session that did not answer the last statement is not asked anything, since
// it is gone or its transaction is being rolled back.
func (m *Migrator) rollbackEvidence(
	ctx context.Context,
	transaction *bodyTransaction,
	cause error,
	sqlText string,
	stage bodyStage,
) migratorext.RollbackEvidence {
	if m.services().RollbackSurvivors == nil {
		return migratorext.RollbackEvidence{}
	}
	statements := splitSQLStatementsForConnection(m.conn, sqlText)
	ran, unanswered := statementsRan(cause, statements, migrationResumeFrom(ctx), stage)
	evidence := migratorext.RollbackEvidence{
		Ran:        ran,
		Held:       transaction.held,
		Unanswered: unanswered,
		Unread:     stage != bodyNotStarted && sqlText == "",
		Failure:    cause,
		Mark:       transaction.mark,
		Session:    transaction.session,
	}
	if failed, ok := errors.AsType[*MigrationExecutionError](cause); ok && failed.sent {
		evidence.Refused = failed.Statement
		if answerNeverArrived(failed.Err) {
			return evidence
		}
	}
	switch service := m.services().TransactionMark; {
	case service == nil:
		evidence.OutsideTransaction, evidence.SessionKnown = transaction.session.SessionOutsideTransaction(ctx)
	case transaction.mark != "":
		evidence.MarkState = service.State(ctx, transaction.conn, transaction.mark)
	}
	return evidence
}

// statementsRan splits the statements of a body at the point it stopped: the
// statements that ran and the server answered for, and the ones that may have run
// with no answer. resumeFrom is the 1-based index this attempt started at.
//
// A statement the server refused is in neither list: a refusal is an answer, and
// the statement did nothing. A refusal raised before any statement was sent names
// a statement too, and leaves both lists empty. A failure that names no statement
// leaves the position open, so every statement of the attempt may have run.
func statementsRan(cause error, statements []string, resumeFrom int, stage bodyStage) (ran, unanswered []string) {
	start := min(max(resumeFrom-1, 0), len(statements))
	attempt := statements[start:]
	switch stage {
	case bodyNotStarted:
		return nil, nil
	case bodyFinished:
		return attempt, nil
	case bodyStopped:
	}
	if observed, ok := errors.AsType[*StatementObservationError](cause); ok {
		return statements[start:max(start, min(observed.Event.Index, len(statements)))], nil
	}
	failed, ok := errors.AsType[*MigrationExecutionError](cause)
	if !ok {
		return nil, attempt
	}
	if !failed.sent {
		return nil, nil
	}
	before := max(start, min(failed.StatementIndex-1, len(statements)))
	ran = statements[start:before]
	if answerNeverArrived(failed.Err) {
		return ran, statements[before:min(before+1, len(statements))]
	}
	return ran, nil
}

// answerNeverArrived reports that a statement failed with no answer from the
// server, so it may have run.
func answerNeverArrived(err error) bool {
	return execoutcome.Unknown(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// withRollbackSurvivors returns failure with what the rollback left of the body in
// place, for the revision row: how many leading statements stay, or that no count
// describes them. A rollback that took everything leaves failure as it is.
func (m *Migrator) withRollbackSurvivors(ctx context.Context, failure error, evidence migratorext.RollbackEvidence) error {
	survivors := m.services().RollbackSurvivors
	if survivors == nil {
		return failure
	}
	readCtx, cancelRead := durableRevisionWriteContext(ctx)
	defer cancelRead()
	kept, known := survivors.Kept(readCtx, m.conn, evidence)
	switch {
	case !known:
		return &rollbackLeftUnknownFailure{err: failure}
	case kept > 0:
		return &committedProgressFailure{err: failure, applied: migrationAppliedFloor(ctx) + kept}
	default:
		return failure
	}
}

// batchRollbackEvidence gathers the evidence for one transaction that holds a
// whole run: the statements of the migrations that finished in it and of the one
// it stopped at. Each migration starts where its own plan says.
func (m *Migrator) batchRollbackEvidence(
	ctx context.Context,
	transaction *bodyTransaction,
	finished []*Migration,
	plans map[string]upRetryPlan,
	current *Migration,
	cause error,
	stage bodyStage,
) migratorext.RollbackEvidence {
	if m.services().RollbackSurvivors == nil {
		return migratorext.RollbackEvidence{}
	}
	evidence := m.rollbackEvidence(ctx, transaction, cause, current.UpSQL, stage)
	var ran []string
	for _, migration := range finished {
		statements := splitSQLStatementsForConnection(m.conn, migration.UpSQL)
		evidence.Unread = evidence.Unread || migration.UpSQL == ""
		start := max(plans[migration.RevisionVersion()].resumeFrom-1, 0)
		ran = append(ran, statements[min(start, len(statements)):]...)
	}
	evidence.Ran = append(ran, evidence.Ran...)
	return evidence
}

// batchLeftStatements reports whether anything stayed after the transaction of a
// whole run rolled back, or whether that cannot be told. The revision row belongs
// to one migration and what stayed can belong to several, so no count on that row
// describes it.
func (m *Migrator) batchLeftStatements(ctx context.Context, evidence migratorext.RollbackEvidence) bool {
	survivors := m.services().RollbackSurvivors
	if survivors == nil {
		return false
	}
	readCtx, cancelRead := durableRevisionWriteContext(ctx)
	defer cancelRead()
	kept, known := survivors.Kept(readCtx, m.conn, evidence)
	return !known || kept > 0
}
