package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sessiontx"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
)

const sessionRestoreTimeout = 5 * time.Second

func quoteQualifiedIdent(schema, name string) string {
	return sqlident.Qualified(platform.SQLite, schema, name)
}

// Writer applies schema changes to a SQLite database.
type Writer struct {
	db     sqlrunner.Runner
	conn   *sql.Conn
	schema string
	dryRun bool
	// renameMu guards rename, which a writer pinned to a session keeps for
	// that session; see [Writer.ResetSessionSettings].
	renameMu sync.Mutex
	rename   renameSetting
}

type transactionWriter struct {
	beginContext     context.Context
	canceledRollback bool
	mu               sync.Mutex
	tx               *sql.Tx
	schema           string
	dryRun           bool
	// session is the connection-level state this transaction borrowed, or nil
	// when it borrowed none. It is verified before the commit and given back
	// after the transaction ends, whichever way it ends.
	session *foreignKeySession
	// rename is legacy_alter_table as the connection held it before a
	// statement of this transaction changed it. It is given back before the
	// transaction ends, whichever way it ends, and between migration files.
	rename renameSetting
	// owner is the writer that began this transaction, which begins it again
	// with foreign keys off when its first statement asks for that; see
	// [transactionWriter.suspendForeignKeys]. used reports that a statement ran.
	owner *Writer
	used  bool
}

// NewSQLiteWriter creates a SQLite schema writer.
func NewSQLiteWriter(db *sql.DB, schema string) *Writer {
	if db == nil {
		return NewSQLiteWriterForRunner(nil, schema)
	}
	return NewSQLiteWriterForRunner(db, schema)
}

// NewSQLiteWriterForRunner creates a writer bound to a pool-backed runner.
func NewSQLiteWriterForRunner(runner sqlrunner.Runner, schema string) *Writer {
	return &Writer{db: runner, schema: normalizeSchema(schema)}
}

// NewSQLiteWriterForConnection creates a writer pinned to an existing SQLite
// connection. Use it for connection-local state such as attached databases.
// The caller retains ownership of conn.
func NewSQLiteWriterForConnection(conn *sql.Conn, schema string) *Writer {
	return NewSQLiteWriterForPinnedRunner(
		sqlrunner.NewConn(context.Background(), conn),
		conn,
		schema,
	)
}

// NewSQLiteWriterForPinnedRunner creates a writer bound to runner while
// retaining the underlying session for SQLite connection-local cleanup.
func NewSQLiteWriterForPinnedRunner(
	runner sqlrunner.Runner,
	conn *sql.Conn,
	schema string,
) *Writer {
	return &Writer{
		db:     runner,
		conn:   conn,
		schema: normalizeSchema(schema),
	}
}

// ExecuteSQL executes a standalone SQL statement.
func (w *Writer) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	_, err := w.ExecContext(ctx, sqlExpr, args...)
	if err != nil {
		return fmt.Errorf("sqlite: SQL execution failed: %w\nSQL: %s", err, sqlExpr)
	}
	return nil
}

// ExecContext executes a standalone SQL statement and returns its driver
// result. DatabaseConnection uses this method when a connection-bound writer
// is installed as its active executor.
func (w *Writer) ExecContext(ctx context.Context, sqlExpr string, args ...any) (sql.Result, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return nil, nil
	}
	if w.db == nil && w.conn == nil {
		return nil, fmt.Errorf("no database connection")
	}
	if w.conn != nil {
		w.renameMu.Lock()
		err := w.rename.before(ctx, w.conn, sqlExpr)
		w.renameMu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	return w.execContext(ctx, sqlExpr, args...)
}

// ResetSessionSettings gives the session this writer is pinned to the
// legacy_alter_table value it held before a statement through the writer
// changed it. A migration run that executes files outside a transaction calls
// it after each file, so one file cannot change how the next one renames. A
// writer on a pool holds no session, and the call does nothing there.
func (w *Writer) ResetSessionSettings(ctx context.Context) error {
	if w.dryRun || w.conn == nil {
		return nil
	}
	w.renameMu.Lock()
	defer w.renameMu.Unlock()
	return w.rename.reset(ctx, w.conn)
}

// BeginTransaction starts a transaction and returns a transaction-scoped writer.
func (w *Writer) BeginTransaction(ctx context.Context) (catalog.SchemaTransaction, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would begin transaction")
		return &transactionWriter{schema: w.schema, dryRun: true}, nil
	}
	if w.db == nil && w.conn == nil {
		return nil, fmt.Errorf("no database connection")
	}
	tx, err := w.beginTx(ctx)
	if err != nil {
		return nil, err
	}
	return &transactionWriter{beginContext: ctx, tx: tx, schema: w.schema, owner: w}, nil
}

// ExecuteSQL executes SQL against the transaction. A first statement that turns
// foreign keys off takes effect, and a later one is refused; see
// [transactionWriter.suspendForeignKeys].
func (w *transactionWriter) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	_, err := w.ExecContext(ctx, sqlExpr, args...)
	return err
}

// ExecContext is ExecuteSQL that also returns the driver's result, so a caller
// that writes inside the transaction can count the rows its statement matched.
// A dry run counts zero.
func (w *transactionWriter) ExecContext(ctx context.Context, sqlExpr string, args ...any) (sql.Result, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return driver.RowsAffected(0), nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return nil, fmt.Errorf("transaction is closed")
	}
	if err := w.suspendForeignKeys(ctx, sqlExpr); err != nil {
		return nil, err
	}
	w.used = true
	if err := w.rename.before(ctx, w.tx, sqlExpr); err != nil {
		return nil, err
	}
	// Of a text with several statements, the result is that of the last one.
	var result sql.Result = driver.RowsAffected(0)
	for _, statement := range w.session.statements(sqlExpr, args) {
		err := w.session.execute(ctx, w.tx, statement, func() error {
			ran, err := w.tx.ExecContext(ctx, statement, args...)
			if err != nil {
				return fmt.Errorf("sqlite: SQL execution failed: %w\nSQL: %s", err, statement)
			}
			result = ran
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// ResetSessionSettings gives the connection the legacy_alter_table value it
// held before a statement of this transaction changed it. A migration run that
// applies several files in one transaction calls it after each file, so one
// file cannot change how the next one renames. A file that turned foreign keys
// off and left them so ends there as well, as it does in a transaction of its
// own.
func (w *transactionWriter) ResetSessionSettings(ctx context.Context) error {
	if w.dryRun {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return fmt.Errorf("transaction is closed")
	}
	if err := w.session.endFile(ctx, w.tx); err != nil {
		return err
	}
	return w.rename.reset(ctx, w.tx)
}

// settingContext is the context the transaction gives a setting back on.
// Commit and Rollback carry no context of their own, and the call that began
// the transaction may be canceled by then.
func (w *transactionWriter) settingContext() (context.Context, context.CancelFunc) {
	base := context.Background()
	if w.beginContext != nil {
		base = context.WithoutCancel(w.beginContext)
	}
	return context.WithTimeout(base, sessionRestoreTimeout)
}

// ScanRow reads one row in the transaction into dest, so a caller that writes
// there can read back what it wrote. A query that finds no row returns
// [sql.ErrNoRows], and so does a dry run, which opened no transaction.
func (w *transactionWriter) ScanRow(ctx context.Context, dest []any, query string, args ...any) error {
	if w.dryRun {
		return sql.ErrNoRows
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return fmt.Errorf("transaction is closed")
	}
	return w.tx.QueryRowContext(ctx, query, args...).Scan(dest...)
}

// Commit commits the transaction.
func (w *transactionWriter) Commit() error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would commit transaction")
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return fmt.Errorf("transaction is closed")
	}
	if err := w.session.verify(w.tx); err != nil {
		// The rebuild orphaned a row. Rolling back here rather than returning
		// the error alone is what keeps the refusal meaningful: a caller that
		// only logs a failed commit would otherwise leave the transaction open.
		rollbackErr := w.tx.Rollback()
		w.tx = nil
		w.session.restore()
		if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("sqlite: roll back rebuild transaction: %w", rollbackErr))
		}
		return err
	}
	ctx, cancel := w.settingContext()
	defer cancel()
	if err := w.rename.reset(ctx, w.tx); err != nil {
		// Committed, the connection would go back to the pool renaming tables
		// under the rules the transaction left, so the transaction does not
		// commit.
		rollbackErr := w.tx.Rollback()
		w.tx = nil
		w.session.restore()
		if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("sqlite: roll back transaction: %w", rollbackErr))
		}
		return err
	}
	err := w.tx.Commit()
	w.tx = nil
	w.session.restore()
	return err
}

// Rollback rolls back the transaction.
func (w *transactionWriter) Rollback() error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would rollback transaction")
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return nil
	}
	// The setting is the connection's, and a rollback does not undo it, so it
	// is given back first, while the transaction still holds the connection.
	ctx, cancel := w.settingContext()
	defer cancel()
	resetErr := w.rename.reset(ctx, w.tx)
	err := w.tx.Rollback()
	w.canceledRollback = w.beginContext != nil && w.beginContext.Err() != nil
	w.tx = nil
	w.session.restore()
	return errors.Join(err, resetErr)
}

// IsDryRun reports whether dry-run mode is active.
func (w *transactionWriter) IsDryRun() bool { return w.dryRun }

type cleanupObject struct {
	Name string
	Type string
}

// DropAllTables drops all user tables and views from the configured SQLite schema.
func (w *Writer) DropAllTables(ctx context.Context) (resultErr error) {
	return w.dropAllTables(ctx, false)
}

// ResetObjects lists what a reset of the schema drops, through the query the
// resets run: its tables, virtual tables and views, in the order the reset
// drops them, views first. A trigger or an index is left out, since it goes
// with its table, which is listed. The listing includes the revision table, as
// the realm reset a replay runs does. The objects carry no schema: SQLite has
// one. The scope is PostgreSQL's and is not read.
func (w *Writer) ResetObjects(ctx context.Context, _ dbreset.Scope) ([]dbreset.Object, error) {
	var queryer cleanupQueryer
	switch {
	case w.conn != nil:
		queryer = w.conn
	case w.db != nil:
		queryer = w.db
	default:
		return nil, fmt.Errorf("no database connection")
	}
	listed, err := w.listCleanupObjects(ctx, queryer, true)
	if err != nil {
		return nil, err
	}
	objects := make([]dbreset.Object, 0, len(listed))
	for _, object := range listed {
		objects = append(objects, dbreset.Object{Kind: object.Type, Name: object.Name})
	}
	return objects, nil
}

// DropDatabaseRealm removes every user object from a pinned SQLite main
// database. Replay callers use this stronger contract so revision state cannot
// leak between runs.
func (w *Writer) DropDatabaseRealm(ctx context.Context) error {
	if w.conn == nil {
		return fmt.Errorf("sqlite: database-realm cleanup requires a pinned connection")
	}
	if !strings.EqualFold(w.cleanupSchema(), "main") {
		return fmt.Errorf(
			"sqlite: database-realm cleanup requires schema %q, got %q",
			"main",
			w.cleanupSchema(),
		)
	}
	if err := inspectDatabaseRealm(ctx, w.conn); err != nil {
		return err
	}
	if err := w.dropAllTables(ctx, true); err != nil {
		return err
	}
	return verifyDatabaseRealmEmpty(ctx, w.conn)
}

func (w *Writer) dropAllTables(ctx context.Context, includeRevisionTable bool) error {
	return w.cleanUp(ctx, func(tx *sql.Tx) ([]string, error) {
		objects, err := w.listCleanupObjects(ctx, tx, includeRevisionTable)
		if err != nil {
			return nil, err
		}
		schema := w.cleanupSchema()
		statements := make([]string, 0, len(objects))
		for _, object := range objects {
			statements = append(statements,
				"DROP "+strings.ToUpper(object.Type)+" IF EXISTS "+quoteQualifiedIdent(schema, object.Name))
		}
		return statements, nil
	})
}

// ExecuteCleanup runs statements, the drops of a cleanup that a selection
// narrowed, the way [Writer.DropAllTables] runs its own: in one transaction,
// on a connection whose foreign keys are off.
//
// With foreign keys on, SQLite deletes the rows of a table before it drops
// it. That fires the ON DELETE actions of the tables that reference it, so a
// table the selection keeps would lose rows, and a parent dropped before its
// child would be refused.
func (w *Writer) ExecuteCleanup(ctx context.Context, statements []string) error {
	return w.cleanUp(ctx, func(*sql.Tx) ([]string, error) { return statements, nil })
}

// cleanUp runs the statements list answers with in one transaction, with
// foreign keys off on its connection, and gives the connection its setting
// back afterwards. A failed statement leaves the database as it was.
func (w *Writer) cleanUp(ctx context.Context, list func(*sql.Tx) ([]string, error)) (resultErr error) {
	if w.dryRun {
		return nil
	}
	conn, release, err := w.acquireCleanupConnection(ctx)
	if err != nil {
		return fmt.Errorf("sqlite: acquire cleanup connection: %w", err)
	}
	defer func() {
		closeErr := release()
		if closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
			resultErr = errors.Join(resultErr, fmt.Errorf("sqlite: close cleanup connection: %w", closeErr))
		}
	}()

	if err := refuseCleanupWithTempViews(ctx, conn, w.cleanupSchema()); err != nil {
		return err
	}

	var tx *sql.Tx
	committed := false

	foreignKeys, err := readForeignKeys(ctx, conn)
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil && !committed {
			rollbackErr := tx.Rollback()
			if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
				resultErr = errors.Join(resultErr, fmt.Errorf("sqlite: roll back drop transaction: %w", rollbackErr))
			}
		}

		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sessionRestoreTimeout)
		defer cancel()
		restoreSQL := "PRAGMA foreign_keys = 0"
		if foreignKeys {
			restoreSQL = "PRAGMA foreign_keys = 1"
		}
		if _, restoreErr := conn.ExecContext(cleanupCtx, restoreSQL); restoreErr != nil {
			discardConn(conn)
			resultErr = errors.Join(resultErr, fmt.Errorf("sqlite: restore foreign keys: %w", restoreErr))
		}
	}()
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); err != nil {
		return fmt.Errorf("sqlite: disable foreign keys: %w", err)
	}

	tx, err = sessiontx.Begin(ctx, conn, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin drop transaction: %w", err)
	}
	statements, err := list(tx)
	if err != nil {
		return err
	}
	txWriter := &transactionWriter{beginContext: ctx, tx: tx, schema: w.schema}
	for _, statement := range statements {
		if err := txWriter.ExecuteSQL(ctx, statement); err != nil {
			return fmt.Errorf("sqlite: clean up: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit drop transaction: %w", err)
	}
	committed = true

	return nil
}

// CleanupReferences lists, through q, the foreign keys of tables outside
// dropped that reference a table in dropped, each as the referencing table
// and the referenced one, ordered by both names. SQLite keeps such a key when
// the referenced table goes, and then refuses every write to the table that
// holds it.
func (w *Writer) CleanupReferences(ctx context.Context, q dbreset.Querier, dropped []string) ([]dbreset.Dependent, error) {
	// #nosec G202 -- the schema is an identifier quoted by sqlident.
	query := `SELECT DISTINCT m.name, fk."table"
		FROM ` + sqlident.Quote(platform.SQLite, w.cleanupSchema()) + `.sqlite_schema AS m
		JOIN pragma_foreign_key_list(m.name, ?) AS fk
		WHERE m.type = 'table' AND ` + builtindialects.SQLiteUserTable + `
		ORDER BY m.name, fk."table"`
	rows, err := q.QueryContext(ctx, query, w.cleanupSchema())
	if err != nil {
		return nil, fmt.Errorf("sqlite: read foreign keys: %w", err)
	}
	defer rows.Close()
	var references []dbreset.Dependent
	for rows.Next() {
		var child, parent string
		if err := rows.Scan(&child, &parent); err != nil {
			return nil, fmt.Errorf("sqlite: scan foreign key: %w", err)
		}
		if containsName(dropped, parent) && !containsName(dropped, child) {
			references = append(references, dbreset.Dependent{Source: parent, Kind: "table", Name: child})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate foreign keys: %w", err)
	}
	return references, nil
}

// containsName reports whether names holds name, compared as SQLite compares
// table names, without regard to the case of ASCII letters.
func containsName(names []string, name string) bool {
	return slices.ContainsFunc(names, func(candidate string) bool {
		return sqliteNames.TableIdentityKey(candidate) == sqliteNames.TableIdentityKey(name)
	})
}

func inspectDatabaseRealm(ctx context.Context, conn *sql.Conn) error {
	attachments, err := listAuxiliaryDatabases(ctx, conn)
	if err != nil {
		return err
	}
	if len(attachments) > 0 {
		return fmt.Errorf(
			"sqlite: refusing database-realm cleanup with attached databases: %s",
			strings.Join(attachments, ", "),
		)
	}
	tempObjects, err := listSchemaObjects(ctx, conn, "temp")
	if err != nil {
		return err
	}
	if len(tempObjects) > 0 {
		return fmt.Errorf(
			"sqlite: refusing database-realm cleanup with TEMP objects: %s",
			strings.Join(tempObjects, ", "),
		)
	}
	return nil
}

func verifyDatabaseRealmEmpty(ctx context.Context, conn *sql.Conn) error {
	if err := inspectDatabaseRealm(ctx, conn); err != nil {
		return err
	}
	objects, err := listSchemaObjects(ctx, conn, "main")
	if err != nil {
		return err
	}
	if len(objects) > 0 {
		return fmt.Errorf(
			"sqlite: database-realm cleanup left user objects: %s",
			strings.Join(objects, ", "),
		)
	}
	return nil
}

func listAuxiliaryDatabases(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA database_list")
	if err != nil {
		return nil, fmt.Errorf("sqlite: inspect attached databases: %w", err)
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var sequence int
		var name, filename string
		if err := rows.Scan(&sequence, &name, &filename); err != nil {
			return nil, fmt.Errorf("sqlite: scan attached database: %w", err)
		}
		if !strings.EqualFold(name, "main") && !strings.EqualFold(name, "temp") {
			names = append(names, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate attached databases: %w", err)
	}
	return names, nil
}

func listSchemaObjects(ctx context.Context, conn *sql.Conn, schema string) ([]string, error) {
	// #nosec G202 -- schema is an identifier quoted by sqlident, not an SQL value.
	query := "SELECT type || ':' || name FROM " + quoteQualifiedIdent(schema, "sqlite_schema") + `
		-- Escaped: LIKE reads a bare _ as a single-character wildcard, so
		-- 'sqlite_%' also matches user objects such as sqlitedata. SQLite
		-- reserves the prefix WITH the underscore (stokaro/ptah#1291).
		WHERE ` + builtindialects.SQLiteUserName + `
		ORDER BY type, name
	`
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("sqlite: inspect %s schema objects: %w", schema, err)
	}
	defer rows.Close()

	var objects []string
	for rows.Next() {
		var object string
		if err := rows.Scan(&object); err != nil {
			return nil, fmt.Errorf("sqlite: scan %s schema object: %w", schema, err)
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate %s schema objects: %w", schema, err)
	}
	return objects, nil
}

func refuseCleanupWithTempViews(ctx context.Context, conn *sql.Conn, schema string) error {
	var exists bool
	const query = `SELECT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE type = 'view')`
	if err := conn.QueryRowContext(ctx, query).Scan(&exists); err != nil {
		return fmt.Errorf("sqlite: inspect TEMP views: %w", err)
	}
	if exists {
		return fmt.Errorf(
			"sqlite: refusing to clean schema %q: TEMP views exist on the cleanup connection and may depend on it",
			schema,
		)
	}
	return nil
}

func readForeignKeys(ctx context.Context, conn *sql.Conn) (bool, error) {
	var value bool
	if err := conn.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&value); err != nil {
		return false, fmt.Errorf("sqlite: read foreign keys setting: %w", err)
	}
	return value, nil
}

func normalizeSchema(schema string) string {
	if schema == "" {
		return "main"
	}
	return schema
}

func (w *Writer) execContext(ctx context.Context, sqlExpr string, args ...any) (sql.Result, error) {
	if w.conn != nil {
		return w.conn.ExecContext(ctx, sqlExpr, args...)
	}
	return w.db.ExecContext(ctx, sqlExpr, args...)
}

func (w *Writer) beginTx(ctx context.Context) (*sql.Tx, error) {
	if w.conn != nil {
		return w.conn.BeginTx(ctx, nil)
	}
	return w.db.BeginTx(ctx, nil)
}

func (w *Writer) acquireCleanupConnection(ctx context.Context) (*sql.Conn, func() error, error) {
	if w.conn != nil {
		return w.conn, func() error { return nil }, nil
	}
	if w.db == nil {
		return nil, nil, fmt.Errorf("no database connection")
	}
	connector, ok := w.db.(sqlrunner.Connector)
	if !ok {
		return nil, nil, fmt.Errorf("database runner cannot acquire a cleanup connection")
	}
	conn, err := connector.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return conn, conn.Close, nil
}

func (w *Writer) cleanupSchema() string {
	if strings.TrimSpace(w.schema) == "" {
		return "main"
	}
	return w.schema
}

// cleanupQueryer is the part of a transaction or connection the cleanup
// listing reads through.
type cleanupQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (w *Writer) listCleanupObjects(
	ctx context.Context,
	tx cleanupQueryer,
	includeRevisionTable bool,
) ([]cleanupObject, error) {
	const query = `
		SELECT name, CASE type WHEN 'view' THEN 'view' ELSE 'table' END
		FROM pragma_table_list
		WHERE schema = ?
		  AND type IN ('table', 'view', 'virtual')
		  AND ` + builtindialects.SQLiteUserName + `
		  AND (? OR name NOT IN (` + revisiontable.NativeSQLNames + `))
		ORDER BY CASE type WHEN 'view' THEN 0 ELSE 1 END, name
	`
	rows, err := tx.QueryContext(ctx, query, w.cleanupSchema(), includeRevisionTable)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list schema objects: %w", err)
	}
	defer rows.Close()

	var objects []cleanupObject
	for rows.Next() {
		var object cleanupObject
		if err := rows.Scan(&object.Name, &object.Type); err != nil {
			return nil, fmt.Errorf("sqlite: scan schema object: %w", err)
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate schema objects: %w", err)
	}
	return objects, nil
}

func discardConn(conn *sql.Conn) {
	// Never return a connection with unknown session state to the pool.
	_ = conn.Raw(func(any) error {
		return driver.ErrBadConn
	})
}

// SetDryRun toggles dry-run mode.
func (w *Writer) SetDryRun(dryRun bool) { w.dryRun = dryRun }

// IsDryRun reports whether dry-run mode is active.
func (w *Writer) IsDryRun() bool { return w.dryRun }

// RolledBackByCancellation reports cancellation of the database/sql transaction
// context observed after Rollback. A canceled statement context is insufficient.
func (w *transactionWriter) RolledBackByCancellation() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.canceledRollback
}

// SchemaQueryRunner binds schema and data reads to this live transaction.
func (w *transactionWriter) SchemaQueryRunner() sqlrunner.Runner {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dryRun || w.tx == nil {
		return nil
	}
	return transactionReads{Tx: sqlrunner.NewTx(w.tx), owner: w}
}

// A first PRAGMA can reopen the transaction with foreign keys off. Resolve
// the handle for each query. A closed owner leaves the original closed
// transaction to report sql.ErrTxDone.
type transactionReads struct {
	sqlrunner.Tx
	owner *transactionWriter
}

func (r transactionReads) current() sqlrunner.Tx {
	r.owner.mu.Lock()
	defer r.owner.mu.Unlock()
	if r.owner.tx == nil {
		return r.Tx
	}
	r.owner.used = true
	return sqlrunner.NewTx(r.owner.tx)
}

func (r transactionReads) Query(query string, args ...any) (*sql.Rows, error) {
	return r.current().Query(query, args...)
}
func (r transactionReads) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return r.current().QueryContext(ctx, query, args...)
}
func (r transactionReads) QueryRow(query string, args ...any) *sql.Row {
	return r.current().QueryRow(query, args...)
}
func (r transactionReads) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return r.current().QueryRowContext(ctx, query, args...)
}
func (r transactionReads) Exec(query string, args ...any) (sql.Result, error) {
	return r.current().Exec(query, args...)
}
func (r transactionReads) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return r.current().ExecContext(ctx, query, args...)
}
