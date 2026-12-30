package migrator

import (
	"fmt"

	"ptah.run/internal/txcontrol"
)

// refuseBodyForItsMode refuses a body of direction that the way it runs, own,
// cannot carry: transaction control in a body Ptah wraps in a transaction
// ([Migrator.validateManagedTransactionSQL]) or runs statement by statement
// without one ([Migrator.validateNoTransactionSQL]), and on a MySQL-family
// database in tx-mode file, a statement the transaction witness cannot follow
// ([Migrator.validateTransactionalProgressSQL]). A body that opens its own
// transactions is not asked: its transaction control is its own.
//
// Each refusal reads the body and the run's options and nothing else, so a run
// asks it of every file before the first of them runs (see
// [Migrator.refuseWhatAFileRefuses]). The step that runs a file asks it again,
// as a guard for a caller that reaches the step without that pass; every run
// path asks the pass first, so no run reaches the second refusal. The
// witness's questions to the database are not here; they are asked when the
// file runs, of the database as the files before it left it.
func (m *Migrator) refuseBodyForItsMode(migration *Migration, direction MigrationDirection, own ownTransactionRun) error {
	if !own.blocks.Empty() {
		return nil
	}
	if own.mode == MigrationTxModeNone {
		if err := m.validateNoTransactionSQL(migration, direction); err != nil {
			return err
		}
		return m.refuseUnreadSQLNobodyAllowed(migration, direction)
	}
	if err := m.validateManagedTransactionSQL(migration, direction, own.mode); err != nil {
		return err
	}
	if !usesTransactionalProgressWitness(m.connectionDialect(), own.mode) {
		return nil
	}
	return m.validateTransactionalProgressSQL(migration, direction)
}

// validateManagedTransactionSQL refuses a body that could end or replace the
// transaction Ptah owns. A COMMIT inside the body can make an earlier statement
// durable while a later failure leaves the revision claiming nothing applied.
func (m *Migrator) validateManagedTransactionSQL(
	migration *Migration,
	direction MigrationDirection,
	mode MigrationTxMode,
) error {
	if mode == MigrationTxModeNone || !migration.hasSQLExecutor(direction) {
		return nil
	}
	statements := splitSQLStatementsForConnection(m.conn, migrationSQLForDirection(migration, direction))
	for i, statement := range statements {
		if err := m.refuseUnreadStatement(migration, direction, mode, statement, i+1); err != nil {
			return err
		}
		if !txcontrol.Controls(statement, m.connectionDialect()) {
			continue
		}
		return fmt.Errorf(
			"migration %d cannot run tx-mode %s %s statement %d because it controls transaction state; "+
				"remove the transaction control and let Ptah manage the transaction, or use --runner golang-migrate for a directory that manages its own transactions",
			m.versionText(migration.Version), mode, direction, i+1,
		)
	}
	return nil
}

// refuseUnreadStatement refuses a statement, the 1-based index of a body, that
// runs SQL whose text exists only when it runs (txcontrol.UnreadDynamicSQL).
func (m *Migrator) refuseUnreadStatement(
	migration *Migration,
	direction MigrationDirection,
	mode MigrationTxMode,
	statement string,
	index int,
) error {
	construct := txcontrol.UnreadDynamicSQL(statement, m.connectionDialect())
	if construct == "" {
		return nil
	}
	return fmt.Errorf(
		"migration %d cannot run tx-mode %s %s statement %d because its %s runs SQL that Ptah cannot read, "+
			"which may control transaction state; write the SQL as one literal, or run the file without a "+
			"transaction with -- atlas:txmode none",
		m.versionText(migration.Version), mode, direction, index, construct,
	)
}

// refuseUnreadSQL is [Migrator.refuseUnreadStatement] for every statement of a
// body.
func (m *Migrator) refuseUnreadSQL(migration *Migration, direction MigrationDirection, mode MigrationTxMode) error {
	if !txcontrol.HasBlocks(m.connectionDialect()) || !migration.hasSQLExecutor(direction) {
		return nil
	}
	for i, statement := range splitSQLStatementsForConnection(m.conn, migrationSQLForDirection(migration, direction)) {
		if err := m.refuseUnreadStatement(migration, direction, mode, statement, i+1); err != nil {
			return err
		}
	}
	return nil
}

// refuseUnreadSQLNobodyAllowed is [Migrator.refuseUnreadSQL] for a body that
// runs without a transaction although neither the file nor the run asked for
// that: the engine has none to give (see [Migrator.effectiveTxMode]). A COMMIT
// in SQL that Ptah cannot read keeps the part of the block before it when the
// rest fails, so the author accepts that with an explicit `none`.
func (m *Migrator) refuseUnreadSQLNobodyAllowed(migration *Migration, direction MigrationDirection) error {
	mode, err := m.requestedTxMode(migration, direction)
	if err != nil || mode == MigrationTxModeNone {
		return err
	}
	return m.refuseUnreadSQL(migration, direction, mode)
}
