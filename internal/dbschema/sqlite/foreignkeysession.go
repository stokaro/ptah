package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dbschema/schematx"
	"ptah.run/internal/sqliteforeignkeys"
)

// foreignKeySession is foreign-key enforcement turned off on one connection for
// the duration of one transaction, and turned back on afterwards.
//
// It exists because PRAGMA foreign_keys is silently ignored inside a
// transaction. A rebuild plan carries the pragma as a statement -- the pinned
// community binary emits it, and outside a transaction it works -- but ptah
// applies plans in a transaction by default, where executing it would do
// nothing and the DROP would then fail against a referencing row.
//
// The connection is the load-bearing part. A pragma issued on one pooled
// connection and a BEGIN issued on another never meet, so the pragma and the
// transaction are pinned to the same *sql.Conn for as long as both are alive.
type foreignKeySession struct {
	conn     *sql.Conn
	release  func() error
	restored bool
	// enabled is the value found before the session took over, which is what
	// gets put back. A caller that had enforcement off keeps it off.
	enabled bool
	// legacyAlter is the legacy_alter_table value found before the session
	// took over, 0 or 1. A rebuild plan turns it on around a rename and off
	// after, and a failure between the two would otherwise leave it on for the
	// next user of the connection.
	legacyAlter int
	// schema is the one whose foreign keys are checked, and before is what the
	// check found when the transaction began. A row that had no parent then is
	// not this transaction's.
	schema string
	before foreignKeyViolations
	// enforced follows the foreign-key pragmas the transaction ran. It is the
	// setting SQLite would hold at this point outside a transaction, and guard
	// checks the statements that run while it is on; see
	// [foreignKeySession.execute].
	enforced bool
	guard    foreignKeyGuard
	// refused is the refusal of a statement that ran. Its changes are part of
	// the transaction, which can only be rolled back then.
	refused error
	// ctx belongs to the call that opened the session. Commit and Rollback
	// carry no context of their own, and the verification and the restore both
	// have to run somewhere.
	ctx context.Context
}

// verify refuses the transaction when it left rows without their parent.
//
// The pinned community binary emits no such check: its plan disables
// enforcement, rebuilds, and re-enables, and a rebuild that dropped a
// referenced row leaves the database quietly inconsistent. Running
// PRAGMA foreign_key_check while the transaction can still be rolled back is
// the difference between "the rebuild ran" and "the rebuild ran and every
// reference still resolves". AGENTS.md: matching is the floor.
//
// A row violates the key when no row of the referenced table matches it, which
// says nothing about whether that table exists: a carried key over rows the
// declaration never constrained reports its rows the same way.
func (s *foreignKeySession) verify(tx *sql.Tx) error {
	if s == nil {
		return nil
	}
	if s.refused != nil {
		return fmt.Errorf("sqlite: the transaction holds the changes of a refused statement: %w", s.refused)
	}
	// Asked through the transaction, not through its connection: the rebuild
	// is not committed yet, and only the transaction that wrote it can see it.
	if err := s.guard.remove(s.ctx, tx); err != nil {
		return err
	}
	after, err := readForeignKeyViolations(s.ctx, tx, s.schema)
	if err != nil {
		return err
	}
	if violations := after.since(s.before); len(violations) > 0 {
		return fmt.Errorf("sqlite: the transaction leaves rows that violate a foreign key: %s", strings.Join(violations, ", "))
	}
	return nil
}

// endFile forgets the foreign-key pragmas of the file that just ended, and
// drops what the guard created, so that whatever reads the schema between two
// files finds none of it.
func (s *foreignKeySession) endFile(ctx context.Context, tx *sql.Tx) error {
	if s == nil {
		return nil
	}
	s.enforced = s.enabled
	return s.guard.remove(ctx, tx)
}

// statements returns the statements of sqlText, which execute one at a time so
// that each is checked. A file with a delimiter of its own can hand several
// over as one text. Without a session nothing is checked, and with arguments
// the text is one statement, so both keep it whole.
func (s *foreignKeySession) statements(sqlText string, args []any) []string {
	if s == nil || len(args) > 0 {
		return []string{sqlText}
	}
	if statements := sqlutil.SplitStatementsWithCommentsForDialect(sqlText, platform.SQLite); len(statements) > 1 {
		return statements
	}
	return []string{sqlText}
}

// execute runs run, which executes statement, and refuses the statement when
// it leaves rows without their parent that SQLite would not have left.
//
// Enforcement is off for the whole transaction, also for the statements that
// stand outside the pragma pair, where the author has it on; see
// [foreignKeyGuard].
func (s *foreignKeySession) execute(ctx context.Context, tx *sql.Tx, statement string, run func() error) error {
	if s == nil {
		return run()
	}
	if enabled, ok := sqliteforeignkeys.Setting(statement); ok {
		s.enforced = enabled
		if err := s.guard.remove(ctx, tx); err != nil {
			return err
		}
		return run()
	}
	if !s.enforced {
		return run()
	}
	if err := s.guard.before(ctx, tx, s.schema, statement); err != nil {
		return err
	}
	err := run()
	// A statement with OR FAIL keeps the rows it wrote before it failed.
	s.refused = errors.Join(s.refused, s.guard.after(ctx, tx, statement))
	if err != nil {
		return err
	}
	return s.refused
}

// restore puts enforcement back the way it was found. It runs on a context
// detached from the caller's, for the same reason the drop-all cleanup does:
// an interrupted apply still has to give the connection back usable.
func (s *foreignKeySession) restore() {
	if s == nil || s.restored {
		return
	}
	s.restored = true

	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), sessionRestoreTimeout)
	defer cancel()

	foreignKeys := "PRAGMA foreign_keys = 0"
	if s.enabled {
		foreignKeys = "PRAGMA foreign_keys = 1"
	}
	statements := []string{foreignKeys, fmt.Sprintf("PRAGMA legacy_alter_table = %d", s.legacyAlter)}
	for _, statement := range statements {
		if _, err := s.conn.ExecContext(restoreCtx, statement); err != nil {
			// The connection is now in a state the pool must not hand out: it
			// silently skips foreign-key enforcement, or renames tables
			// without rewriting the views and triggers that name them.
			slog.Error("sqlite: restore connection settings after rebuild", "statement", statement, "error", err)
			discardConn(s.conn)
			break
		}
	}
	if s.release != nil {
		if err := s.release(); err != nil {
			slog.Warn("sqlite: release rebuild connection", "error", err)
		}
	}
}

// BeginTransactionWithoutForeignKeys begins a transaction with foreign-key
// enforcement disabled on its connection, for a plan that rebuilds a table.
//
// SQLite cannot alter a table in place beyond a narrow grammar, so a rebuild
// creates a copy, drops the original and renames the copy over it. The DROP is
// a foreign-key violation the moment another table references the original --
// measured on SQLite 3.51, `FOREIGN KEY constraint failed` -- so SQLite's own
// documented procedure disables enforcement around the sequence.
//
// Before the commit, PRAGMA foreign_key_check must find no violation that was
// not there when the transaction began. Enforcement, and the legacy_alter_table
// setting a rebuild may turn on around its rename, are put back the way they
// were found whether the transaction commits or rolls back.
func (w *Writer) BeginTransactionWithoutForeignKeys(ctx context.Context) (catalog.SchemaTransaction, error) {
	opened := &transactionWriter{beginContext: ctx}
	var begin schematx.Beginner
	if w.db != nil || w.conn != nil {
		begin = func(ctx context.Context) (*sql.Tx, error) { return opened.beginWithoutForeignKeys(ctx, w) }
	}
	return w.transaction(ctx, "transaction with foreign keys disabled", begin, opened)
}

// beginWithoutForeignKeys begins a transaction of writer with foreign keys off
// on its connection, and keeps in w what has to be given back when it ends.
func (w *transactionWriter) beginWithoutForeignKeys(ctx context.Context, writer *Writer) (*sql.Tx, error) {
	conn, release, err := writer.acquireCleanupConnection(ctx)
	if err != nil {
		return nil, fmt.Errorf("sqlite: acquire rebuild connection: %w", err)
	}

	enabled, err := readForeignKeys(ctx, conn)
	if err != nil {
		return nil, errors.Join(err, releaseError(release))
	}
	var legacyAlter int
	if err := conn.QueryRowContext(ctx, "PRAGMA legacy_alter_table").Scan(&legacyAlter); err != nil {
		return nil, errors.Join(fmt.Errorf("sqlite: read legacy_alter_table setting: %w", err), releaseError(release))
	}
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); err != nil {
		return nil, errors.Join(
			fmt.Errorf("sqlite: disable foreign keys for rebuild: %w", err),
			releaseError(release),
		)
	}

	session := &foreignKeySession{
		conn: conn, release: release, enabled: enabled, enforced: enabled,
		legacyAlter: legacyAlter, schema: writer.cleanupSchema(), ctx: ctx,
	}
	// Read before the transaction begins, so it does not start as a reader that
	// SQLite may refuse to let write.
	if session.before, err = readForeignKeyViolations(ctx, conn, session.schema); err != nil {
		session.restore()
		return nil, err
	}
	if problems := describeRows(session.before.rows, "already violate the foreign key to"); len(problems) > 0 {
		slog.WarnContext(ctx, "sqlite: foreign key violations before transaction", "rows", strings.Join(problems, ", "))
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		session.restore()
		return nil, fmt.Errorf("sqlite: begin rebuild transaction: %w", err)
	}
	w.session, w.rename = session, renameSetting{found: legacyAlter, known: true}
	return tx, nil
}

func releaseError(release func() error) error {
	if release == nil {
		return nil
	}
	if err := release(); err != nil {
		return fmt.Errorf("sqlite: release rebuild connection: %w", err)
	}
	return nil
}

// suspendForeignKeys prepares the transaction for statement when statement
// turns foreign-key enforcement off.
//
// SQLite ignores PRAGMA foreign_keys inside a transaction and reports success.
// A table rebuild that starts with it would run with enforcement on, and its
// DROP TABLE would delete the rows of every table that references the rebuilt
// one with ON DELETE CASCADE. A transaction that ran nothing yet has nothing
// to lose, so it is begun again with enforcement off, as
// [Writer.BeginTransactionWithoutForeignKeys] begins it. One that ran a
// statement can no longer honor the pragma, and refuses it.
//
// It runs as part of [transactionWriter.execute], with the transaction locked.
func (w *transactionWriter) suspendForeignKeys(ctx context.Context, open *schematx.Open, statement string) error {
	if w.session != nil || !sqliteforeignkeys.Suspends([]string{statement}) {
		return nil
	}
	var enforced bool
	if err := open.Tx.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&enforced); err != nil {
		return fmt.Errorf("sqlite: read foreign keys setting: %w", err)
	}
	if !enforced {
		return nil
	}
	if w.used || w.owner == nil {
		return errors.New(
			"sqlite: PRAGMA foreign_keys = off has no effect inside a transaction, " +
				"and foreign keys are enforced in this one: run it as the first statement of the transaction, " +
				"or run the statements outside a transaction on one session",
		)
	}
	if err := open.Tx.Rollback(); err != nil {
		return fmt.Errorf("sqlite: begin the transaction again with foreign keys off: %w", err)
	}
	// Nil where the transaction cannot begin again, which leaves it closed.
	var err error
	open.Tx, err = w.beginWithoutForeignKeys(w.beginContext, w.owner)
	return err
}
