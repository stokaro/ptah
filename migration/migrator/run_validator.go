package migrator

import "ptah.run/internal/sensitivesql"

// WithStatementValidator returns a copy of the migrator that validates every
// statement of every SQL body a run executes with validator, whatever loaded
// the migration: a filesystem provider, [CreateMigrationFromSQL], or an
// [AppliedHistory] assembled from migrations loaded elsewhere. A nil validator
// removes the one a previous call installed.
//
// A run asks it of every body the run selected, repeatable migrations
// included, in the direction the run executes the body, before the run's first
// statement, so a refused statement leaves nothing of the run applied. A
// repair that resumes a body ([RepairMigrationOptions.ResumeFrom]) asks it of
// the whole body before the first statement it runs. A migration whose body is
// Go code rather than SQL has no statement to validate.
//
// A refusal is a [*MigrationExecutionError] naming the refused statement, its
// position in the body and the body's statement count, and it wraps the error
// the validator returned, so errors.Is and errors.As reach that error.
//
// It is asked beside the validator a filesystem provider installs with the
// [WithStatementValidator] option, not in place of it. Where the run executes a
// body with the transactions the body opens itself ([WithOwnTransactions]), a
// validator that is a [TransactionBoundaryValidator] names the body's own
// transaction control, which is then not validated as a statement. In every
// other body the run refuses transaction control before it asks the
// validator. A validator that is a [RoleStatementValidator] names the role
// changes of any body, and reads each other statement on its own.
func (m *Migrator) WithStatementValidator(validator StatementValidator) *Migrator {
	tmp := *m
	tmp.statementValidator = validator
	return &tmp
}

// refuseWhatTheValidatorRefuses refuses the body of direction, run as own
// says, when the validator [Migrator.WithStatementValidator] installed refuses
// a statement of it. A migration without an SQL body of direction is not
// asked.
func (m *Migrator) refuseWhatTheValidatorRefuses(
	migration *Migration,
	direction MigrationDirection,
	own ownTransactionRun,
) error {
	if m.statementValidator == nil || !migration.hasSQLExecutor(direction) {
		return nil
	}
	validator := m.statementValidator
	if own.blocks.Empty() {
		// Only a body the run executes with its own transactions has
		// transaction control the validator may name as the body's.
		validator = withoutTransactionControl(validator)
	}
	sql := migrationSQLForDirection(migration, direction)
	refusal := validateMigrationStatements(migrationSourceName(migration, direction), splitSQLStatementsForConnection(m.conn, sql), validator)
	return hideSensitive(refusal, sensitivesql.Of(sql, m.connectionDialect()))
}

// withoutTransactionControl is validator without the
// [TransactionBoundaryValidator] it may be. What it reads of a role is kept,
// since a file changes its role in any body.
func withoutTransactionControl(validator StatementValidator) StatementValidator {
	if reader, ok := validator.(RoleStatementValidator); ok {
		return rolesAndStatements{reader}
	}
	return statementsOnly{validator}
}

type statementsOnly struct {
	StatementValidator
}

type rolesAndStatements struct {
	RoleStatementValidator
}
