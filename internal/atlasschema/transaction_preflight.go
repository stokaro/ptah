package atlasschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/internal/txrequire"
	"ptah.run/migration/migrator"
)

// PreflightApplyTransaction refuses a schema apply plan that cannot run inside
// the transaction txMode is about to open.
//
// `file` and `all` both run the whole plan in one transaction, and PostgreSQL
// refuses two shapes there with its own SQLSTATE:
//
//	CREATE INDEX CONCURRENTLY -> ERROR: cannot run inside a transaction block (25001)
//	a used enum value         -> ERROR: unsafe use of new value ... (55P04)
//
// The transaction rolls back, so the schema is not at risk. What the operator
// loses is the diagnostic: the server's code names neither the statement that
// forced it nor the flag that fixes it. This names both, before the plan is
// rehearsed, confirmed or sent.
//
// The classification is [txrequire.Analyze], the rule migration/migrator
// applies to a transactional migration file. Analyze reads the statements in
// order rather than one at a time, and that matters here: a plan file or an
// edited plan can create an enum type and add a value to it in the same run,
// which PostgreSQL accepts, and a keyword check would refuse it.
//
// Statements are numbered and quoted the way the executor sees them: without
// the planner's comment headers, and with comment-only entries left out.
//
// `none` runs each statement in its own transaction, where both shapes are
// legal, so it is never refused.
func PreflightApplyTransaction(
	dialect string,
	caps capability.Capabilities,
	txMode migrator.MigrationTxMode,
	statements []string,
) error {
	return preflightSQLTransaction(dialect, caps, txMode, statements, nil)
}

// PreflightSQLTransaction keeps column types for the exact generated plan.
// Edited SQL has no reliable link to the nodes that rendered the plan.
func (p ApplyRuntimePlan) PreflightSQLTransaction(statements []string) error {
	original, err := p.Statements()
	if err != nil {
		return err
	}
	var defaults map[string]bool
	if slices.Equal(original, statements) {
		defaults = p.plan.nonEnumDefaults
	}
	return preflightSQLTransaction(p.plan.target, p.plan.capabilities, p.txMode, statements, defaults)
}

func preflightSQLTransaction(dialect string, caps capability.Capabilities, txMode migrator.MigrationTxMode, statements []string, defaults map[string]bool) error {
	if txMode == migrator.MigrationTxModeNone {
		return nil
	}
	prepared := make([]txrequire.Statement, 0, len(statements))
	for _, statement := range statements {
		executable := strings.TrimSpace(sqlutil.StripCommentsForDialect(statement, dialect))
		if executable == "" {
			continue
		}
		prepared = append(prepared, txrequire.Statement{Index: len(prepared), SQL: executable, NonEnumDefault: defaults[statement]})
	}
	result := txrequire.Analyze(dialect, caps, prepared)
	if !result.RequiresAutocommit() {
		return nil
	}
	return &TransactionPreflightError{Finding: result.Findings[0], Total: len(prepared)}
}

// TransactionPreflightError is the refusal [PreflightApplyTransaction] returns.
//
// It carries the finding rather than only its sentence, because the
// compatibility surface refuses the same plan in Atlas's terms: a concurrent
// index there is a diff policy the project configured in atlas.hcl, and naming
// the flag without naming the setting sends the reader to the wrong file. The
// recognition stays here; only the sentence differs.
type TransactionPreflightError struct {
	// Finding is the first statement the analysis refused.
	Finding txrequire.Finding
	// Total is how many executable statements the plan carried, which is what
	// makes "statement 2 of 2" answerable.
	Total int
}

func (e *TransactionPreflightError) Error() string {
	return fmt.Sprintf(
		"the planned changes cannot run inside a transaction: statement %d of %d: %s; "+
			"rerun with --tx-mode none, which commits each statement as it runs\nSQL: %s",
		e.Finding.Statement.Index+1, e.Total, e.Finding.Message, e.Finding.Statement.SQL)
}

// TransactionUnavailableError is the refusal of a transaction mode the target
// cannot honor. Nothing about the statements is at fault: an executable provider
// that does not offer sessions.transactions refuses every plan in the file and
// all modes, and --tx-mode none runs the same plan.
type TransactionUnavailableError struct {
	// Mode is the transaction mode the run resolved, from --tx-mode or from a
	// directive the plan carries.
	Mode migrator.MigrationTxMode
	// Err is the target's reason.
	Err error
}

func (e *TransactionUnavailableError) Error() string {
	return fmt.Sprintf(
		"transaction mode %q needs a transaction this target cannot open: %v; "+
			"rerun with --tx-mode none, which commits each statement as it runs",
		e.Mode, e.Err)
}

// Unwrap returns the target's reason.
func (e *TransactionUnavailableError) Unwrap() error { return e.Err }

// transactionChecker is a schema writer that can say why it would refuse
// [catalog.SchemaWriter.BeginTransaction] without opening anything.
type transactionChecker interface {
	CheckTransaction() error
}

// checkTransactionAvailable refuses a mode that opens a transaction on a target
// that says it cannot. The answer comes before the plan is rehearsed, confirmed
// or sent, so a refused run prompts nobody, and it does not depend on what the
// target would do with the first statement.
//
// A target whose schema statements run unwrapped opens no transaction in any
// mode, so it has nothing to refuse. A writer that cannot answer ahead of time
// is asked by the attempt itself; a refusal there reaches the caller as the
// failure to begin.
func checkTransactionAvailable(mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection) error {
	if (mode != migrator.MigrationTxModeFile && mode != migrator.MigrationTxModeAll) || conn == nil || !sqliterebuild.OpensTransaction(conn) {
		return nil
	}
	checked, ok := conn.SchemaWriter().(transactionChecker)
	if !ok {
		return nil
	}
	if err := checked.CheckTransaction(); err != nil {
		return &TransactionUnavailableError{Mode: mode, Err: err}
	}
	return nil
}

// preflightUnitTransaction retains unit indexes while judging only SQL text.
// Owner requirements judge native units separately against the same mode.
func preflightUnitTransaction(dialect string, caps capability.Capabilities, mode migrator.MigrationTxMode, units []renderer.Fragment, defaults map[string]bool) error {
	if mode == migrator.MigrationTxModeNone {
		return nil
	}
	var statements []txrequire.Statement
	for i, unit := range units {
		if unit.Native == nil && strings.TrimSpace(sqlutil.StripCommentsForDialect(unit.SQL, dialect)) != "" {
			statements = append(statements, txrequire.Statement{Index: i, SQL: unit.SQL, NonEnumDefault: defaults[unit.SQL]})
		}
	}
	result := txrequire.Analyze(dialect, caps, statements)
	if !result.RequiresAutocommit() {
		return nil
	}
	return &TransactionPreflightError{Finding: result.Findings[0], Total: len(units)}
}
