package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/mysqlsystemdb"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
)

const (
	sessionRestoreTimeout = 5 * time.Second
	metadataLockPollDelay = 10 * time.Millisecond
)

func quoteIdent(name string) string {
	return sqlident.Quote(platform.MySQL, name)
}

func quoteQualifiedIdent(schema, name string) string {
	return sqlident.Qualified(platform.MySQL, schema, name)
}

// Writer writes schemas to MySQL/MariaDB databases
type Writer struct {
	db            sqlrunner.Runner
	connector     sqlrunner.Connector
	cleanupConn   *sql.Conn
	schema        string
	dialect       string
	serverVersion string
	dryRun        bool
}

// capabilities returns the set the version gates read.
//
// The writer already carries the banner, so it resolves once through
// core/platform/capability rather than comparing numbers in this file. Both
// thresholds this replaces -- information_schema.VIEW_TABLE_USAGE at MySQL
// 8.0.13 and the global SHOW_ROUTINE privilege at 8.0.20 -- are arms of that
// ladder now.
func (w *Writer) capabilities() capability.Capabilities {
	resolved := capability.ResolveServerVersion(w.dialect, w.serverVersion).Capabilities
	if versionIsAmbiguousForPrivileges(w.serverVersion) {
		// A banner this file cannot read to the patch is not evidence that a
		// privilege is absent, and the SHOW_ROUTINE requirement is what proves
		// the metadata read saw everything before a schema is dropped. "8.0"
		// could be 8.0.0 or 8.0.42, and the ladder must resolve it to one arm;
		// demanding the privilege is the direction that refuses with a
		// diagnostic instead of authorizing a drop on a weaker privilege set
		// (stokaro/ptah#1483 hardened this, #916 moved the threshold).
		resolved = resolved.With(capability.ShowRoutinePrivilege, true)
	}
	return resolved
}

// versionIsAmbiguousForPrivileges reports a version string that does not name a
// patch level.
//
// It is not a version comparison -- the thresholds live in the ladder -- it is a
// completeness check on the input, and it belongs here because only the caller
// knows what the missing precision would authorize.
func versionIsAmbiguousForPrivileges(version string) bool {
	head, _, _ := strings.Cut(strings.TrimSpace(version), "-")
	parts := strings.Split(head, ".")
	if len(parts) < 3 {
		return true
	}
	for _, part := range parts[:3] {
		if _, err := strconv.Atoi(part); err != nil {
			return true
		}
	}
	return false
}

type transactionWriter struct {
	beginContext     context.Context
	canceledRollback bool
	mu               sync.Mutex
	tx               *sql.Tx
	schema           string
	// dialect is the engine the connection reached, as [Writer] keeps it.
	dialect string
	dryRun  bool
}

// NewMySQLWriter creates a new MySQL-family schema writer.
func NewMySQLWriter(db *sql.DB, schema, dialect string) *Writer {
	return NewMySQLWriterWithServerVersion(db, schema, dialect, "")
}

// NewMySQLWriterWithServerVersion creates a MySQL-family schema writer using
// server metadata already resolved by the connection layer.
func NewMySQLWriterWithServerVersion(db *sql.DB, schema, dialect, serverVersion string) *Writer {
	if db == nil {
		return newMySQLWriter(nil, nil, nil, schema, dialect, serverVersion)
	}
	return newMySQLWriter(db, db, nil, schema, dialect, serverVersion)
}

// NewMySQLWriterForRunner creates a writer whose ordinary SQL runs on runner
// while multi-session cleanup acquires auxiliary connections from connector.
func NewMySQLWriterForRunner(
	runner sqlrunner.Runner,
	connector sqlrunner.Connector,
	schema,
	dialect,
	serverVersion string,
) *Writer {
	return newMySQLWriter(runner, connector, nil, schema, dialect, serverVersion)
}

// NewMySQLWriterForPinnedRunner creates a writer whose ordinary SQL and
// primary cleanup operations use the pinned session. connector supplies the
// auxiliary sessions needed for the protected view-drop handoff.
func NewMySQLWriterForPinnedRunner(
	runner sqlrunner.Runner,
	connector sqlrunner.Connector,
	cleanupConn *sql.Conn,
	schema,
	dialect,
	serverVersion string,
) *Writer {
	return newMySQLWriter(runner, connector, cleanupConn, schema, dialect, serverVersion)
}

func newMySQLWriter(
	runner sqlrunner.Runner,
	connector sqlrunner.Connector,
	cleanupConn *sql.Conn,
	schema,
	dialect,
	serverVersion string,
) *Writer {
	return &Writer{
		db:            runner,
		connector:     connector,
		cleanupConn:   cleanupConn,
		schema:        schema,
		dialect:       platform.NormalizeDialect(dialect),
		serverVersion: serverVersion,
	}
}

// ExecuteSQL executes a standalone SQL statement. Values
// must be passed via args and referenced through `?` placeholders; the SQL
// string itself should never be assembled with fmt.Sprintf for value
// interpolation. Identifiers (table/column names) cannot be parameterized
// and must be escaped via quoteIdent before being substituted in.
func (w *Writer) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}

	_, err := w.db.ExecContext(ctx, sqlExpr, args...)
	if err != nil {
		if refusal := describeRoutinePrivilegeRefusal(w.dialect, err, sqlExpr); refusal != nil {
			return refusal
		}
		return fmt.Errorf("SQL execution failed: %w\nSQL: %s", err, sqlExpr)
	}
	return nil
}

// BeginTransaction starts a transaction and returns a transaction-scoped
// writer. The parent writer keeps no active transaction state.
func (w *Writer) BeginTransaction(ctx context.Context) (catalog.SchemaTransaction, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would begin transaction")
		return &transactionWriter{schema: w.schema, dialect: w.dialect, dryRun: true}, nil
	}
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}

	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &transactionWriter{beginContext: ctx, tx: tx, schema: w.schema, dialect: w.dialect}, nil
}

// ExecuteSQL executes SQL against the transaction.
func (w *transactionWriter) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return fmt.Errorf("transaction is closed")
	}
	_, err := w.tx.ExecContext(ctx, sqlExpr, args...)
	if err != nil {
		if refusal := describeRoutinePrivilegeRefusal(w.dialect, err, sqlExpr); refusal != nil {
			return refusal
		}
		return fmt.Errorf("SQL execution failed: %w\nSQL: %s", err, sqlExpr)
	}
	return nil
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
	err := w.tx.Commit()
	w.tx = nil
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
	err := w.tx.Rollback()
	w.canceledRollback = w.beginContext != nil && w.beginContext.Err() != nil
	w.tx = nil
	return err
}

// IsDryRun returns whether dry-run mode is enabled.
func (w *transactionWriter) IsDryRun() bool { return w.dryRun }

type cleanupObject struct {
	Name string
	Kind string
}

type cleanupForeignKey struct {
	Table string
	Name  string
}

// DropAllTables drops all user schema objects in the configured database.
func (w *Writer) DropAllTables(ctx context.Context) error {
	return w.engineError(w.withCleanupConnection(ctx, "cleanup", func(conn *sql.Conn) error {
		return w.dropAllTablesOnConnection(ctx, conn)
	}))
}

// engineError puts the server the connection reached, mysql or mariadb, in
// front of err, as the read's snapshot refusal does. The cleanup entry points
// name it once, so nothing below them names an engine.
func (w *Writer) engineError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", w.dialect, err)
}

func (w *Writer) withCleanupConnection(
	ctx context.Context,
	label string,
	use func(*sql.Conn) error,
) (resultErr error) {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	if w.connector == nil {
		return fmt.Errorf("cleanup requires a database connection pool")
	}

	conn := w.cleanupConn
	if conn != nil {
		return use(conn)
	}

	conn, err := acquireAuxiliaryConnection(ctx, w.connector, label)
	if err != nil {
		return err
	}
	defer func() {
		resultErr = errors.Join(resultErr, closeCleanupConnection(conn, label))
	}()
	return use(conn)
}

func (w *Writer) dropAllTablesOnConnection(
	ctx context.Context,
	conn *sql.Conn,
) error {
	schema, err := w.cleanupSchema(ctx, conn)
	if err != nil {
		return err
	}
	serverVersion, err := w.cleanupServerVersion(ctx, conn)
	if err != nil {
		return err
	}
	// The refusal stays scoped to MySQL. MariaDB has no VIEW_TABLE_USAGE at any
	// version, and refusing every MariaDB clean is not what this gate was for:
	// the capability is a fact about a catalog, and which dialect refuses on
	// its absence is a policy that lives here.
	if w.dialect == platform.MySQL && !w.capabilities().Has(capability.CatalogViewDependencies) {
		return fmt.Errorf(
			"refusing to clean database %q: server version %q lacks "+
				"information_schema.VIEW_TABLE_USAGE required for complete external-view dependency checks",
			schema,
			serverVersion,
		)
	}
	if err := requireGlobalMetadataVisibility(
		ctx,
		conn,
		schema,
		w.dialect,
		w.capabilities(),
	); err != nil {
		return err
	}
	return withForeignKeyChecksEnabled(ctx, conn, func() error {
		return w.dropDatabaseObjects(ctx, conn, schema)
	})
}

func (w *Writer) dropDatabaseObjects(ctx context.Context, conn *sql.Conn, schema string) (resultErr error) {
	foreignKeys, err := listInternalForeignKeys(ctx, conn, schema)
	if err != nil {
		return err
	}
	objects, err := listCleanupObjects(ctx, conn, schema)
	if err != nil {
		return err
	}
	groups := groupCleanupObjects(objects)

	// Run dependency checks immediately before the first destructive statement.
	// FOREIGN_KEY_CHECKS remains enabled, so a cross-database foreign key
	// created after this preflight still makes DROP TABLE fail.
	if err := rejectExternalForeignKeys(ctx, conn, schema); err != nil {
		return err
	}
	if err := rejectExternalViews(ctx, conn, schema, w.dialect); err != nil {
		return err
	}
	if err := rejectExternalStoredPrograms(ctx, conn, schema); err != nil {
		return err
	}
	// The view step's connections are reserved before the first lock, so no
	// lock is held while the pool is waited on.
	var connections viewDropConnections
	if len(groups.views) > 0 {
		var err error
		connections, err = w.reserveViewDropConnections(ctx)
		if err != nil {
			return err
		}
		defer func() {
			resultErr = errors.Join(resultErr, connections.close())
		}()
	}
	// How each view and table is locked, and whether one cannot be, is decided
	// before the first drop, so a refusal leaves the database as it was. Decided
	// after the foreign-key drops, a refusal would leave every table in place
	// without its foreign keys.
	locks, err := planCleanupLocks(ctx, conn, schema, groups.views, groups.tables)
	if err != nil {
		return err
	}
	// The plan's last lock stays held into the view step, whose own LOCK TABLES
	// replaces it, since the server releases a session's locks before it takes
	// new ones. So the objects stay WRITE-locked from the plan to the protected
	// DROP VIEW handoff, and the handoff's UNLOCK TABLES is the first after the
	// plan: the one the protected DROP VIEW waits on, after the check for
	// competing metadata-lock waiters. A step that runs without a lock releases
	// it first: the drop of the views the server cannot open, which DROP VIEW
	// under LOCK TABLES refuses, and the foreign-key drops when there is no view.
	if len(locks.groups) > 0 && (len(locks.unopenable) > 0 || len(groups.views) == 0) {
		if err := releaseTableLocks(ctx, conn); err != nil {
			return err
		}
	}
	if err := w.dropUnopenableViews(ctx, conn, schema, locks.unopenable); err != nil {
		return err
	}
	if err := w.dropProtectedViews(ctx, conn, connections, schema, locks.groups, groups.views); err != nil {
		return err
	}
	if err := dropCleanupForeignKeys(ctx, conn, schema, foreignKeys); err != nil {
		return err
	}
	if err := w.dropProtectedObjects(ctx, conn, schema, locks.tableGroups(groups.views)); err != nil {
		return err
	}
	if err := rejectExternalStoredPrograms(ctx, conn, schema); err != nil {
		return err
	}
	return dropRemainingCleanupObjects(ctx, conn, schema, groups.remaining)
}

func withForeignKeyChecksEnabled(
	ctx context.Context,
	conn *sql.Conn,
	use func() error,
) (resultErr error) {
	foreignKeyChecks, err := readForeignKeyChecks(ctx, conn)
	if err != nil {
		return err
	}
	if foreignKeyChecks {
		return use()
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sessionRestoreTimeout)
		defer cancel()
		if _, restoreErr := conn.ExecContext(cleanupCtx, "SET FOREIGN_KEY_CHECKS = 0"); restoreErr != nil {
			discardConn(conn)
			resultErr = errors.Join(resultErr, fmt.Errorf("restore foreign key checks: %w", restoreErr))
		}
	}()
	if _, err := conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS = 1"); err != nil {
		return fmt.Errorf("enable foreign key checks for cleanup: %w", err)
	}
	return use()
}

type cleanupObjectGroups struct {
	views     []string
	tables    []string
	remaining []cleanupObject
}

func groupCleanupObjects(objects []cleanupObject) cleanupObjectGroups {
	var groups cleanupObjectGroups
	for _, object := range objects {
		switch object.Kind {
		case "VIEW":
			groups.views = append(groups.views, object.Name)
		case "TABLE":
			groups.tables = append(groups.tables, object.Name)
		default:
			groups.remaining = append(groups.remaining, object)
		}
	}
	return groups
}

func dropCleanupForeignKeys(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	foreignKeys []cleanupForeignKey,
) error {
	for _, foreignKey := range foreignKeys {
		// #nosec G202 -- schema and catalog identifiers are emitted only through identifier quoting.
		dropSQL := "ALTER TABLE " + quoteQualifiedIdent(schema, foreignKey.Table) +
			" DROP FOREIGN KEY " + quoteIdent(foreignKey.Name)
		if _, err := conn.ExecContext(ctx, dropSQL); err != nil {
			return fmt.Errorf(
				"failed to drop foreign key %s on table %s: SQL execution failed: %w\nSQL: %s",
				foreignKey.Name,
				foreignKey.Table,
				err,
				dropSQL,
			)
		}
	}
	return nil
}

func dropRemainingCleanupObjects(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	objects []cleanupObject,
) error {
	// MySQL DDL implicitly commits, so cleanup deliberately avoids a transaction.
	for _, object := range objects {
		// #nosec G202 -- schema and object.Name are emitted only through identifier quoting.
		dropSQL := "DROP " + object.Kind + " IF EXISTS " + quoteQualifiedIdent(schema, object.Name)
		if _, err := conn.ExecContext(ctx, dropSQL); err != nil {
			return fmt.Errorf("failed to drop %s %s: SQL execution failed: %w\nSQL: %s",
				strings.ToLower(object.Kind), object.Name, err, dropSQL)
		}
	}
	return nil
}

// ResetObjects lists what a reset of the connected database drops, through the
// query both resets run: its tables, including a MariaDB system-versioned
// table, and its views, sequences, stored routines and events, sorted by name
// and kind. A trigger is left out, since it is dropped with its table, which is
// listed. The scope is PostgreSQL's and is not read.
//
// It reads the catalog whatever the writer's dry-run setting, because a caller
// that refuses a database holding one of these has to see them before anything
// is dropped.
func (w *Writer) ResetObjects(ctx context.Context, scope dbreset.Scope) ([]dbreset.Object, error) {
	objects, err := w.resetObjects(ctx, scope)
	return objects, w.engineError(err)
}

func (w *Writer) resetObjects(ctx context.Context, _ dbreset.Scope) ([]dbreset.Object, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	if w.connector == nil {
		return nil, fmt.Errorf("listing what a reset drops requires a database connection pool")
	}
	conn := w.cleanupConn
	if conn == nil {
		acquired, err := acquireAuxiliaryConnection(ctx, w.connector, "reset-listing")
		if err != nil {
			return nil, err
		}
		defer func() { _ = closeCleanupConnection(acquired, "reset-listing") }()
		conn = acquired
	}
	schema, err := w.cleanupSchema(ctx, conn)
	if err != nil {
		return nil, err
	}
	listed, err := listCleanupObjects(ctx, conn, schema)
	if err != nil {
		return nil, err
	}
	objects := make([]dbreset.Object, 0, len(listed))
	for _, object := range listed {
		objects = append(objects, dbreset.Object{Kind: strings.ToLower(object.Kind), Schema: schema, Name: object.Name})
	}
	slices.SortFunc(objects, func(a, b dbreset.Object) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Kind, b.Kind))
	})
	return objects, nil
}

// DropDatabaseRealm drops the selected MySQL/MariaDB database realm and
// verifies that no supported user object remains. On a connection to a whole
// server the realm is every user database; see [Writer.dropServerDatabases].
func (w *Writer) DropDatabaseRealm(ctx context.Context) error {
	if w.dryRun {
		return nil
	}
	return w.engineError(w.withCleanupConnection(ctx, "realm-cleanup", func(conn *sql.Conn) error {
		schema, err := w.selectedDatabase(ctx, conn)
		if err != nil {
			return err
		}
		if schema == "" {
			return dropServerDatabases(ctx, conn)
		}
		if err := rejectProtectedMySQLDatabase(schema); err != nil {
			return err
		}
		if err := w.dropAllTablesOnConnection(ctx, conn); err != nil {
			return err
		}
		return w.verifyDatabaseRealm(ctx, conn)
	}))
}

// selectedDatabase is the database the writer cleans, and "" for a session
// that selected none, which is a whole server. The connection layer gives the
// writer the database of every URL that names one, so a writer with none
// configured reads the session, and only a connection to a whole server
// answers none.
func (w *Writer) selectedDatabase(ctx context.Context, conn *sql.Conn) (string, error) {
	if strings.TrimSpace(w.schema) != "" {
		return w.schema, nil
	}
	var selected sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&selected); err != nil {
		return "", fmt.Errorf("read current database: %w", err)
	}
	return strings.TrimSpace(selected.String), nil
}

// dropServerDatabases empties a whole server a dev run claimed: every user
// database, after every foreign key from one of them into another, and then
// checks that none is left (stokaro/ptah#3789).
//
// The claim refused a server holding any user database, so each one here is
// the run's own, created by its replay. The pinned community binary
// drops the databases in name order, and its cleanup stops, leaving the dev
// server dirty for the next run, when a database another one references
// comes first: error 3730 on MySQL 8.4.11 and 1451 on MariaDB 11.8.9.
//
// It does not ask for the global privileges a one-database cleanup asks for.
// Those prove that no object outside the database refers into it, and at
// this scope there is no outside the session can see: a database it cannot
// see is not one it created, and is not dropped.
func dropServerDatabases(ctx context.Context, conn *sql.Conn) error {
	databases, err := serverUserDatabases(ctx, conn)
	if err != nil {
		return err
	}
	keys, err := serverCrossDatabaseForeignKeys(ctx, conn)
	if err != nil {
		return err
	}
	for _, key := range keys {
		// #nosec G202 -- the database, table and key names are emitted only through identifier quoting.
		statement := "ALTER TABLE " + quoteQualifiedIdent(key[0], key[1]) +
			" DROP FOREIGN KEY " + quoteIdent(key[2])
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("drop foreign key %s.%s.%s between databases: %w", key[0], key[1], key[2], err)
		}
	}
	for _, database := range databases {
		if _, err := conn.ExecContext(ctx, "DROP DATABASE "+quoteIdent(database)); err != nil {
			return fmt.Errorf("drop database %s from the dev server: %w", database, err)
		}
	}
	left, err := serverUserDatabases(ctx, conn)
	if err != nil {
		return err
	}
	if len(left) > 0 {
		return fmt.Errorf("dev server cleanup left %d user databases; first is %s", len(left), left[0])
	}
	return nil
}

// serverUserDatabases lists the user databases the session sees.
func serverUserDatabases(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx, userDatabasesQuery())
	if err != nil {
		return nil, fmt.Errorf("list the dev server's databases: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var databases []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan a dev server database: %w", err)
		}
		databases = append(databases, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the dev server's databases: %w", err)
	}
	return databases, nil
}

// serverCrossDatabaseForeignKeys lists the foreign keys between databases,
// each as database, table and name.
func serverCrossDatabaseForeignKeys(ctx context.Context, conn *sql.Conn) ([][3]string, error) {
	rows, err := conn.QueryContext(ctx, crossDatabaseForeignKeysQuery())
	if err != nil {
		return nil, fmt.Errorf("list foreign keys between the dev server's databases: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var keys [][3]string
	for rows.Next() {
		var key [3]string
		var referenced string
		if err := rows.Scan(&key[0], &key[1], &key[2], &referenced); err != nil {
			return nil, fmt.Errorf("scan a foreign key between databases: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list foreign keys between the dev server's databases: %w", err)
	}
	return keys, nil
}

func rejectProtectedMySQLDatabase(database string) error {
	if mysqlsystemdb.IsMySQLSystemDatabase(database) {
		return fmt.Errorf("refusing to clean protected database %q", database)
	}
	return nil
}

func (w *Writer) verifyDatabaseRealm(ctx context.Context, conn *sql.Conn) error {
	schema, err := w.cleanupSchema(ctx, conn)
	if err != nil {
		return err
	}
	objects, err := listCleanupObjects(ctx, conn, schema)
	if err != nil {
		return err
	}
	if len(objects) > 0 {
		return fmt.Errorf(
			"database-realm cleanup left %d user objects; first residual object is %s %s",
			len(objects),
			strings.ToLower(objects[0].Kind),
			objects[0].Name,
		)
	}
	return nil
}

func (w *Writer) cleanupServerVersion(ctx context.Context, conn *sql.Conn) (string, error) {
	if strings.TrimSpace(w.serverVersion) != "" {
		return w.serverVersion, nil
	}
	var version string
	if err := conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return "", fmt.Errorf("read server version for cleanup: %w", err)
	}
	return version, nil
}

type globalMetadataPrivileges struct {
	selectPrivilege       bool
	dropPrivilege         bool
	alterPrivilege        bool
	alterRoutinePrivilege bool
	eventPrivilege        bool
	lockTablesPrivilege   bool
	processPrivilege      bool
	showViewPrivilege     bool
	showRoutinePrivilege  bool
	triggerPrivilege      bool
}

type globalMetadataRequirements struct {
	names       string
	showView    bool
	showRoutine bool
	trigger     bool
}

func (r globalMetadataRequirements) satisfiedBy(privileges globalMetadataPrivileges) bool {
	return privileges.selectPrivilege &&
		privileges.dropPrivilege &&
		privileges.alterPrivilege &&
		privileges.alterRoutinePrivilege &&
		privileges.eventPrivilege &&
		privileges.lockTablesPrivilege &&
		privileges.processPrivilege &&
		(!r.showView || privileges.showViewPrivilege) &&
		(!r.showRoutine || privileges.showRoutinePrivilege) &&
		(!r.trigger || privileges.triggerPrivilege)
}

func requireGlobalMetadataVisibility(
	ctx context.Context,
	conn *sql.Conn,
	schema,
	dialect string,
	caps capability.Capabilities,
) error {
	requirements := metadataVisibilityRequirements(dialect, caps)
	privileges, err := readGlobalMetadataPrivileges(ctx, conn)
	if err != nil {
		return err
	}
	if !requirements.satisfiedBy(privileges) {
		return fmt.Errorf(
			"refusing to clean database %q: global %s privileges are required "+
				"to prove complete metadata visibility and protect destructive DDL",
			schema,
			requirements.names,
		)
	}
	return rejectPartialPrivilegeRevokes(ctx, conn, schema)
}

func metadataVisibilityRequirements(dialect string, caps capability.Capabilities) globalMetadataRequirements {
	switch platform.NormalizeDialect(dialect) {
	case platform.MariaDB:
		return globalMetadataRequirements{
			names:    "SELECT, DROP, ALTER, ALTER ROUTINE, EVENT, LOCK TABLES, PROCESS, and SHOW VIEW",
			showView: true,
		}
	case platform.MySQL:
		requiresShowRoutine := caps.Has(capability.ShowRoutinePrivilege)
		if requiresShowRoutine {
			return globalMetadataRequirements{
				names:       "SELECT, DROP, ALTER, ALTER ROUTINE, EVENT, LOCK TABLES, PROCESS, SHOW_ROUTINE, and TRIGGER",
				showRoutine: true,
				trigger:     true,
			}
		}
		return globalMetadataRequirements{
			names:   "SELECT, DROP, ALTER, ALTER ROUTINE, EVENT, LOCK TABLES, PROCESS, and TRIGGER",
			trigger: true,
		}
	}
	return globalMetadataRequirements{
		names: "SELECT, DROP, ALTER, ALTER ROUTINE, EVENT, LOCK TABLES, and PROCESS",
	}
}

// readGlobalMetadataPrivileges reads the global privileges of the session's
// own account, which CURRENT_USER() answers as `user@host`, looked up in
// information_schema.user_privileges by [mysqlgrants.Account.Grantee]. Split
// at the first @ rather than the last, 'rvq@x'@'%' is looked up as
// 'rvq'@'x@%', which has no rows, and an account holding ALL PRIVILEGES ON *.*
// is refused: measured on MySQL 8.4.13 and 26.10.0 and on MariaDB 11.8.9 and
// 12.3.3.
func readGlobalMetadataPrivileges(
	ctx context.Context,
	conn *sql.Conn,
) (globalMetadataPrivileges, error) {
	var current string
	if err := conn.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&current); err != nil {
		return globalMetadataPrivileges{}, fmt.Errorf("prove global metadata visibility: %w", err)
	}
	var privileges globalMetadataPrivileges
	if err := conn.QueryRowContext(ctx, `
		SELECT
			COALESCE(MAX(privilege_type = 'SELECT'), 0),
			COALESCE(MAX(privilege_type = 'DROP'), 0),
			COALESCE(MAX(privilege_type = 'ALTER'), 0),
			COALESCE(MAX(privilege_type = 'ALTER ROUTINE'), 0),
			COALESCE(MAX(privilege_type = 'EVENT'), 0),
			COALESCE(MAX(privilege_type = 'LOCK TABLES'), 0),
			COALESCE(MAX(privilege_type = 'PROCESS'), 0),
			COALESCE(MAX(privilege_type = 'SHOW VIEW'), 0),
			COALESCE(MAX(privilege_type = 'SHOW_ROUTINE'), 0),
			COALESCE(MAX(privilege_type = 'TRIGGER'), 0)
		FROM information_schema.user_privileges
		WHERE CAST(grantee AS BINARY) = CAST(? AS BINARY)
		  AND privilege_type IN (
		    'SELECT',
		    'DROP',
		    'ALTER',
		    'ALTER ROUTINE',
		    'EVENT',
		    'LOCK TABLES',
		    'PROCESS',
		    'SHOW VIEW',
		    'SHOW_ROUTINE',
		    'TRIGGER'
		  )
	`, mysqlgrants.SplitAccount(current).Grantee()).Scan(
		&privileges.selectPrivilege,
		&privileges.dropPrivilege,
		&privileges.alterPrivilege,
		&privileges.alterRoutinePrivilege,
		&privileges.eventPrivilege,
		&privileges.lockTablesPrivilege,
		&privileges.processPrivilege,
		&privileges.showViewPrivilege,
		&privileges.showRoutinePrivilege,
		&privileges.triggerPrivilege,
	); err != nil {
		return globalMetadataPrivileges{}, fmt.Errorf("prove global metadata visibility: %w", err)
	}
	return privileges, nil
}

func rejectPartialPrivilegeRevokes(ctx context.Context, conn *sql.Conn, schema string) error {
	rows, err := conn.QueryContext(ctx, "SHOW GRANTS")
	if err != nil {
		return fmt.Errorf("inspect metadata visibility restrictions: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			return fmt.Errorf("scan metadata visibility grant: %w", err)
		}
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(grant)), "REVOKE ") {
			return fmt.Errorf(
				"refusing to clean database %q: partial privilege revokes "+
					"prevent proving complete metadata visibility",
				schema,
			)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate metadata visibility grants: %w", err)
	}
	return nil
}

// dropProtectedViews drops views group by group, each while lockConn holds
// the WRITE lock over its group, which [planCleanupLocks] decided. A group of
// tables alone has nothing to drop here, and the table step locks its tables
// again.
func (w *Writer) dropProtectedViews(
	ctx context.Context,
	lockConn *sql.Conn,
	connections viewDropConnections,
	schema string,
	groups [][]string,
	views []string,
) error {
	if len(views) == 0 {
		return nil
	}
	for _, group := range groups {
		groupViews := slices.DeleteFunc(slices.Clone(group), func(name string) bool {
			return !slices.Contains(views, name)
		})
		if len(groupViews) == 0 {
			continue
		}
		if err := lockCleanupTargets(ctx, lockConn, schema, group, "views and tables"); err != nil {
			return err
		}
		if err := w.handOffViewDrop(ctx, lockConn, connections, schema, groupViews); err != nil {
			return err
		}
	}
	return nil
}

// viewDropConnections are the connections [Writer.handOffViewDrop] runs the
// DROP VIEW on and watches it from, beside the one holding the lock.
type viewDropConnections struct {
	drop    *sql.Conn
	monitor *sql.Conn
}

// reserveViewDropConnections takes the view step's connections from the pool.
func (w *Writer) reserveViewDropConnections(ctx context.Context) (viewDropConnections, error) {
	dropConn, err := acquireAuxiliaryConnection(ctx, w.connector, "view-drop")
	if err != nil {
		return viewDropConnections{}, err
	}
	monitorConn, err := acquireAuxiliaryConnection(ctx, w.connector, "metadata-lock monitor")
	if err != nil {
		return viewDropConnections{}, errors.Join(err, closeCleanupConnection(dropConn, "view-drop"))
	}
	return viewDropConnections{drop: dropConn, monitor: monitorConn}, nil
}

// close returns both connections to the pool.
func (c viewDropConnections) close() error {
	return errors.Join(
		closeCleanupConnection(c.drop, "view-drop"),
		closeCleanupConnection(c.monitor, "metadata-lock monitor"),
	)
}

// handOffViewDrop drops views while lockConn holds the WRITE lock over them
// and releases the lock: the checks run under the lock, and the DROP VIEW is
// queued on connections.drop for the lock lockConn holds before that lock is
// released, so no other session opens a view between the checks and its drop.
// With no views it only releases the lock.
func (w *Writer) handOffViewDrop(
	ctx context.Context,
	lockConn *sql.Conn,
	connections viewDropConnections,
	schema string,
	views []string,
) (resultErr error) {
	locked := true
	defer func() {
		if locked {
			resultErr = errors.Join(resultErr, releaseTableLocks(ctx, lockConn))
		}
	}()
	if len(views) == 0 {
		return nil
	}
	dropConn, monitorConn := connections.drop, connections.monitor

	if err := rejectExternalForeignKeys(ctx, lockConn, schema); err != nil {
		return err
	}
	if err := rejectExternalViews(ctx, lockConn, schema, w.dialect); err != nil {
		return err
	}
	if err := rejectExternalStoredPrograms(ctx, lockConn, schema); err != nil {
		return err
	}

	var dropConnectionID int64
	if err := dropConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&dropConnectionID); err != nil {
		return fmt.Errorf("read view-drop connection ID: %w", err)
	}
	dropSQL := buildDropObjectsSQL(schema, "VIEW", views)
	dropCtx, cancelDrop := context.WithCancel(ctx)
	defer cancelDrop()
	dropDone := make(chan error, 1)
	go func() {
		_, dropErr := dropConn.ExecContext(dropCtx, dropSQL)
		dropDone <- formatDropObjectsError("VIEW", views, dropSQL, dropErr)
	}()

	dropErr, finished, waitErr := waitForOwnedMetadataLock(
		ctx,
		monitorConn,
		dropConnectionID,
		dropDone,
	)
	if waitErr != nil {
		cancelDrop()
		return errors.Join(waitErr, waitForCanceledViewDrop(dropDone))
	}
	if finished {
		unlockErr := releaseTableLocks(ctx, lockConn)
		locked = false
		return errors.Join(dropErr, unlockErr)
	}
	unlockErr := releaseTableLocks(ctx, lockConn)
	locked = false
	if unlockErr != nil {
		cancelDrop()
		return errors.Join(unlockErr, waitForCanceledViewDrop(dropDone))
	}
	return <-dropDone
}

// The error numbers a statement that opens a view the server cannot run is
// answered with.
const (
	// erViewInvalid answers on MySQL and MariaDB when the definition names a
	// table or a column that is gone.
	erViewInvalid = 1356
	// erNoSuchDefiner answers on MySQL when a SQL SECURITY DEFINER view names
	// a definer account that does not exist.
	erNoSuchDefiner = 1449
	// erMissingDefiner answers on MariaDB in the same case.
	erMissingDefiner = 1446
)

// isUnopenableViewError reports whether err says the server cannot open a
// view, which is what LOCK TABLES answers for such a view.
func isUnopenableViewError(err error) bool {
	serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err)
	if !ok {
		return false
	}
	switch serverErr.Number {
	case erViewInvalid, erNoSuchDefiner, erMissingDefiner:
		return true
	default:
		return false
	}
}

// findUnopenableViews splits views into the ones the server cannot open and
// the others, each in their order, and drops nothing.
//
// LOCK TABLES opens every view it names, so one view the server cannot open
// refuses the lock that protects all of them, and the cleanup cannot start.
// A view whose table a migration dropped answers error
// 1356 on MySQL 8.4 and MariaDB 12.3, after `CREATE VIEW v AS SELECT id FROM
// t; DROP TABLE t`. A SQL SECURITY DEFINER view whose definer account does not
// exist answers 1449 on MySQL 26.10 and 1446 on MariaDB 12.3; a migration
// that writes `DEFINER=` for an account the dev server lacks leaves one
// behind. An INVOKER view naming the same account locks. In both cases the
// same error answers `CREATE VIEW other.x AS SELECT * FROM v`, so no view can
// come to read such a view while it is dropped here, outside the handoff. A
// stored program can, since
// the server resolves its body when it runs, so the external-view and
// stored-program checks run again right before the drop. A view that only
// names a function that is gone opens, and the handoff drops it with the
// others.
//
// Each view is asked with the lock the handoff takes, one at a time: that lock
// is the question, and no catalog column answers it. TABLE_COMMENT carries the
// error text for the function case too, which locks.
func findUnopenableViews(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	views []string,
) (unopenable, lockable []string, resultErr error) {
	defer func() {
		resultErr = errors.Join(resultErr, releaseTableLocks(ctx, conn))
	}()
	for _, view := range views {
		_, err := conn.ExecContext(ctx, buildLockTablesSQL(schema, []string{view}))
		switch {
		case err == nil, isMixedEngineLockError(err):
			// A view the server refuses to lock for reading both kinds of
			// table opens; [cleanupLockGroups] decides what happens to it.
			lockable = append(lockable, view)
		case isUnopenableViewError(err):
			unopenable = append(unopenable, view)
		default:
			return nil, nil, fmt.Errorf("lock cleanup view %s: %w", view, err)
		}
	}
	return unopenable, lockable, nil
}

// dropUnopenableViews drops the views [findUnopenableViews] found the server
// cannot open, outside the handoff, after the checks that a view or a stored
// program of another database reads none of them.
func (w *Writer) dropUnopenableViews(ctx context.Context, conn *sql.Conn, schema string, unopenable []string) error {
	if len(unopenable) == 0 {
		return nil
	}
	if err := rejectExternalViews(ctx, conn, schema, w.dialect); err != nil {
		return err
	}
	if err := rejectExternalStoredPrograms(ctx, conn, schema); err != nil {
		return err
	}
	dropSQL := buildDropObjectsSQL(schema, "VIEW", unopenable)
	_, err := conn.ExecContext(ctx, dropSQL)
	return formatDropObjectsError("VIEW", unopenable, dropSQL, err)
}

func waitForOwnedMetadataLock(
	ctx context.Context,
	conn *sql.Conn,
	dropConnectionID int64,
	dropDone <-chan error,
) (dropErr error, finished bool, resultErr error) {
	ticker := time.NewTicker(metadataLockPollDelay)
	defer ticker.Stop()

	for {
		select {
		case dropErr := <-dropDone:
			return dropErr, true, nil
		default:
		}

		var ownedWaiters int
		var otherWaiters int
		if err := conn.QueryRowContext(ctx, `
			SELECT
				COALESCE(SUM(id = ?), 0),
				COALESCE(SUM(id <> ?), 0)
			FROM information_schema.processlist
			WHERE LOWER(COALESCE(state, '')) LIKE '%metadata lock%'
		`, dropConnectionID, dropConnectionID).Scan(&ownedWaiters, &otherWaiters); err != nil {
			return nil, false, fmt.Errorf("inspect metadata-lock waiters: %w", err)
		}
		if otherWaiters > 0 {
			return nil, false, fmt.Errorf(
				"refusing view cleanup: %d competing metadata-lock waiters appeared before the protected DROP VIEW handoff",
				otherWaiters,
			)
		}
		if ownedWaiters == 1 {
			return nil, false, nil
		}

		select {
		case dropErr := <-dropDone:
			return dropErr, true, nil
		case <-ctx.Done():
			return nil, false, fmt.Errorf(
				"wait for protected DROP VIEW metadata lock: %w",
				ctx.Err(),
			)
		case <-ticker.C:
		}
	}
}

func acquireAuxiliaryConnection(
	ctx context.Context,
	connector sqlrunner.Connector,
	label string,
) (*sql.Conn, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, sessionRestoreTimeout)
	defer cancel()
	conn, err := connector.Conn(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("acquire %s connection: %w", label, err)
	}
	return conn, nil
}

func waitForCanceledViewDrop(dropDone <-chan error) error {
	timer := time.NewTimer(sessionRestoreTimeout)
	defer timer.Stop()
	select {
	case err := <-dropDone:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	case <-timer.C:
		return fmt.Errorf("canceled DROP VIEW did not stop within %s", sessionRestoreTimeout)
	}
}

func closeCleanupConnection(conn *sql.Conn, label string) error {
	if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
		return fmt.Errorf("close %s connection: %w", label, err)
	}
	return nil
}

// dropProtectedObjects drops the tables group by group, each while conn holds
// the WRITE lock over its group, which [planCleanupLocks] decided.
func (w *Writer) dropProtectedObjects(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	groups [][]string,
) error {
	for _, group := range groups {
		if err := lockCleanupTargets(ctx, conn, schema, group, "tables"); err != nil {
			return err
		}
		if err := dropLockedTables(ctx, conn, schema, w.dialect, group); err != nil {
			return err
		}
	}
	return nil
}

// dropLockedTables drops names while conn holds the WRITE lock over them, after
// the checks that the lock keeps true until the drop, and releases the lock.
func dropLockedTables(
	ctx context.Context,
	conn *sql.Conn,
	schema, dialect string,
	names []string,
) (resultErr error) {
	defer func() {
		resultErr = errors.Join(resultErr, releaseTableLocks(ctx, conn))
	}()

	if err := rejectExternalForeignKeys(ctx, conn, schema); err != nil {
		return err
	}
	if err := rejectExternalViews(ctx, conn, schema, dialect); err != nil {
		return err
	}
	if err := rejectExternalStoredPrograms(ctx, conn, schema); err != nil {
		return err
	}

	dropSQL := buildDropObjectsSQL(schema, "TABLE", names)
	_, err := conn.ExecContext(ctx, dropSQL)
	return formatDropObjectsError("TABLE", names, dropSQL, err)
}

func buildLockTablesSQL(schema string, names []string) string {
	locks := make([]string, 0, len(names))
	for _, name := range names {
		locks = append(locks, quoteQualifiedIdent(schema, name)+" WRITE")
	}
	return "LOCK TABLES " + strings.Join(locks, ", ")
}

// erGTIDUnsafeNonTransactionalTable answers, on a MySQL server that enforces
// GTID consistency, a WRITE lock over a transactional and a non-transactional
// table in one statement. MariaDB has no such rule.
const erGTIDUnsafeNonTransactionalTable = 1785

// isMixedEngineLockError reports whether err is how the server refuses a
// WRITE lock over both kinds of table.
func isMixedEngineLockError(err error) bool {
	serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err)
	return ok && serverErr.Number == erGTIDUnsafeNonTransactionalTable
}

// lockCleanupTargets takes the WRITE lock over names on conn. what names them
// in the error.
func lockCleanupTargets(ctx context.Context, conn *sql.Conn, schema string, names []string, what string) error {
	if _, err := conn.ExecContext(ctx, buildLockTablesSQL(schema, names)); err != nil {
		return fmt.Errorf("lock cleanup %s: %w", what, err)
	}
	return nil
}

// cleanupLocks is how a cleanup locks the views and tables it drops, decided
// before it drops anything.
type cleanupLocks struct {
	// unopenable are the views the server cannot open, which no lock can name
	// and which are dropped first; see [findUnopenableViews].
	unopenable []string
	// groups are the other views and the tables, split into the groups the
	// server WRITE-locks one at a time.
	groups [][]string
}

// tableGroups are the groups the table step locks: each group without the
// views, which the view step dropped. A group the server locks with its views
// it locks without them too, since the views only add the tables they read.
func (l cleanupLocks) tableGroups(views []string) [][]string {
	var groups [][]string
	for _, group := range l.groups {
		tables := slices.DeleteFunc(slices.Clone(group), func(name string) bool {
			return slices.Contains(views, name)
		})
		if len(tables) > 0 {
			groups = append(groups, tables)
		}
	}
	return groups
}

// planCleanupLocks decides how the cleanup locks views and tables, and refuses
// an object no lock can protect, before the first drop. When it decides, it
// returns holding the lock its last question took, which the caller replaces
// with a LOCK TABLES of its own or releases; when it fails, it holds none. A
// view the server cannot open refuses every lock that names it, so such views
// are found, left out of the groups, and returned to be dropped first.
func planCleanupLocks(ctx context.Context, conn *sql.Conn, schema string, views, tables []string) (cleanupLocks, error) {
	var locks cleanupLocks
	groups, err := cleanupLockGroups(ctx, conn, schema, views, tables)
	if isUnopenableViewError(err) {
		locks.unopenable, views, err = findUnopenableViews(ctx, conn, schema, views)
		if err != nil {
			return cleanupLocks{}, err
		}
		groups, err = cleanupLockGroups(ctx, conn, schema, views, tables)
	}
	if err != nil {
		return cleanupLocks{}, err
	}
	locks.groups = groups
	return locks, nil
}

// cleanupLockGroups splits views and tables into the groups a cleanup step
// locks, checks and drops one after another. When it decides, it returns
// holding the lock its last question took, as [planCleanupLocks] says; when it
// fails, it releases every lock it took.
//
// One group holding every name is what every server locks but a MySQL server
// that enforces GTID consistency, the default on MySQL 26.10. It refuses a
// WRITE lock over a transactional and a non-transactional table in one
// statement (error 1785), and it counts the base tables that a locked view
// brings in. Measured with gtid_mode and enforce_gtid_consistency on, on MySQL
// 26.10.0 and 8.4.13, `LOCK TABLES m WRITE, i WRITE` over a MyISAM and an
// InnoDB table is refused, and each table locks alone; with both off, 8.4.13
// locks them together. A READ lock on the MyISAM table is accepted, but it
// cannot protect the drop: DROP TABLE under LOCK TABLES needs a WRITE lock,
// and a READ lock lets another session open the table and create a view over
// it.
//
// On such a server the tables are first grouped by whether their engine is
// transactional, as information_schema.ENGINES says, and the server is asked
// to lock each such group once. The server still decides: the tables of a
// group it refuses, the tables whose engine the catalog does not classify, and
// every view are placed one name at a time, a name joining the first group the
// server locks with it or starting a group of its own. Asking for every name
// costs a lock per name and group, which the seeded groups spare the tables.
// The caller locks each group and runs the checks before it drops the group's
// objects, so every drop still runs under a WRITE lock taken before the
// checks. A view that reads both kinds of table cannot be WRITE-locked on such
// a server at all, and neither can a table with a trigger that writes a table
// of the other kind, because the lock takes in the tables its triggers use.
// The cleanup refuses such an object instead of dropping it unprotected.
func cleanupLockGroups(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	views, tables []string,
) (groups [][]string, resultErr error) {
	names := slices.Concat(views, tables)
	if len(names) == 0 {
		return nil, nil
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, releaseTableLocks(ctx, conn))
		}
	}()
	what := "tables"
	if len(views) > 0 {
		what = "views and tables"
	}
	switch err := lockCleanupTargets(ctx, conn, schema, names, what); {
	case err == nil:
		return [][]string{names}, nil
	case !isMixedEngineLockError(err):
		return nil, err
	}

	seeds, unclassified, err := seededCleanupTableGroups(ctx, conn, schema, tables)
	if err != nil {
		return nil, err
	}
	var placeOneByOne []string
	for _, seed := range seeds {
		locked, err := tryCleanupLock(ctx, conn, schema, seed)
		if err != nil {
			return nil, err
		}
		if locked {
			groups = append(groups, seed)
			continue
		}
		placeOneByOne = append(placeOneByOne, seed...)
	}
	for _, name := range slices.Concat(views, placeOneByOne, unclassified) {
		placed, err := placeInCleanupLockGroup(ctx, conn, schema, groups, name)
		if err != nil {
			return nil, err
		}
		if placed >= 0 {
			groups[placed] = append(groups[placed], name)
			continue
		}
		alone, err := tryCleanupLock(ctx, conn, schema, []string{name})
		if err != nil {
			return nil, err
		}
		if !alone {
			return nil, fmt.Errorf(
				"refusing to clean database %q: the server enforces GTID consistency, so it refuses one "+
					"WRITE lock over a transactional and a non-transactional table, and %s",
				schema,
				unlockableCleanupObject(schema, name, views),
			)
		}
		groups = append(groups, []string{name})
	}
	return groups, nil
}

// seededCleanupTableGroups groups tables by whether information_schema.ENGINES
// calls their engine transactional, transactional tables first, each group in
// the order of tables. A table the catalog lists with no engine it classifies
// is returned apart, in the same order.
func seededCleanupTableGroups(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	tables []string,
) (seeds [][]string, unclassified []string, resultErr error) {
	if len(tables) == 0 {
		return nil, nil, nil
	}
	rows, err := conn.QueryContext(ctx, cleanupTableEnginesQuery(), mysqlname.BindList(schema, 1)...)
	if err != nil {
		return nil, nil, fmt.Errorf("query cleanup table engines: %w", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, rows.Close())
	}()
	transactional := make(map[string]string, len(tables))
	for rows.Next() {
		var name, transactions string
		if err := rows.Scan(&name, &transactions); err != nil {
			return nil, nil, fmt.Errorf("scan cleanup table engine: %w", err)
		}
		transactional[name] = strings.ToUpper(transactions)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate cleanup table engines: %w", err)
	}
	var yes, no []string
	for _, table := range tables {
		switch transactional[table] {
		case "YES":
			yes = append(yes, table)
		case "NO":
			no = append(no, table)
		default:
			unclassified = append(unclassified, table)
		}
	}
	for _, seed := range [][]string{yes, no} {
		if len(seed) > 0 {
			seeds = append(seeds, seed)
		}
	}
	return seeds, unclassified, nil
}

// cleanupTableEnginesQuery lists the base tables of the bound database with
// what information_schema.ENGINES says about their engine's transactions: YES,
// NO, or empty where the catalog has no row for the engine.
func cleanupTableEnginesQuery() string {
	return `
		SELECT t.table_name, COALESCE(e.transactions, '') AS cleanup_table_engines
		FROM information_schema.tables AS t
		LEFT JOIN information_schema.engines AS e ON e.engine = t.engine
		WHERE ` + mysqlname.SameDatabase("t.table_schema", "?") + `
		  AND t.table_type IN ('BASE TABLE', 'SYSTEM VERSIONED')
	`
}

// unlockableCleanupObject names the object the server does not WRITE-lock even
// alone, and says what the missing lock leaves open. name is a view when views
// holds it, and a table otherwise.
func unlockableCleanupObject(schema, name string, views []string) string {
	quoted := quoteQualifiedIdent(schema, name)
	if slices.Contains(views, name) {
		return "view " + quoted + " reads both; without that lock another session can read the view while it is dropped"
	}
	return "table " + quoted + ", or a trigger on it, uses both kinds of table; without that lock another " +
		"session can open the table between the checks and its drop"
}

// placeInCleanupLockGroup returns the index of the first group the server
// WRITE-locks together with name, or -1 when none does.
func placeInCleanupLockGroup(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
	groups [][]string,
	name string,
) (int, error) {
	for i, group := range groups {
		locked, err := tryCleanupLock(ctx, conn, schema, append(slices.Clone(group), name))
		if err != nil {
			return -1, err
		}
		if locked {
			return i, nil
		}
	}
	return -1, nil
}

// tryCleanupLock reports whether the server takes one WRITE lock over names.
// A refusal for mixing both kinds of table is an answer, not an error.
func tryCleanupLock(ctx context.Context, conn *sql.Conn, schema string, names []string) (bool, error) {
	err := lockCleanupTargets(ctx, conn, schema, names, "objects")
	switch {
	case err == nil:
		return true, nil
	case isMixedEngineLockError(err):
		return false, nil
	default:
		return false, err
	}
}

func buildDropObjectsSQL(schema, kind string, names []string) string {
	qualifiedNames := make([]string, 0, len(names))
	for _, name := range names {
		qualifiedNames = append(qualifiedNames, quoteQualifiedIdent(schema, name))
	}
	return "DROP " + kind + " IF EXISTS " + strings.Join(qualifiedNames, ", ")
}

func releaseTableLocks(ctx context.Context, conn *sql.Conn) error {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sessionRestoreTimeout)
	defer cancel()
	if _, err := conn.ExecContext(unlockCtx, "UNLOCK TABLES"); err != nil {
		discardConn(conn)
		return fmt.Errorf("release cleanup table locks: %w", err)
	}
	return nil
}

func formatDropObjectsError(kind string, names []string, dropSQL string, err error) error {
	if err == nil {
		return nil
	}
	objectLabel := strings.ToLower(kind)
	if len(names) > 1 {
		objectLabel += "s"
	}
	return fmt.Errorf(
		"failed to drop %s %s: SQL execution failed: %w\nSQL: %s",
		objectLabel,
		strings.Join(names, ", "),
		err,
		dropSQL,
	)
}

func (w *Writer) cleanupSchema(ctx context.Context, conn *sql.Conn) (string, error) {
	if strings.TrimSpace(w.schema) != "" {
		return w.schema, nil
	}
	var schema sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil {
		return "", fmt.Errorf("read current database: %w", err)
	}
	if !schema.Valid || strings.TrimSpace(schema.String) == "" {
		return "", fmt.Errorf("cleanup requires a selected database")
	}
	return schema.String, nil
}

func readForeignKeyChecks(ctx context.Context, conn *sql.Conn) (bool, error) {
	var value bool
	if err := conn.QueryRowContext(ctx, "SELECT @@SESSION.FOREIGN_KEY_CHECKS").Scan(&value); err != nil {
		return false, fmt.Errorf("read foreign key checks: %w", err)
	}
	return value, nil
}

func rejectExternalForeignKeys(ctx context.Context, conn *sql.Conn, schema string) error {
	var count int
	if err := conn.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM (
			SELECT DISTINCT constraint_schema, constraint_name
			FROM information_schema.key_column_usage
			WHERE `+mysqlname.SameDatabase("referenced_table_schema", "?")+`
			  AND NOT `+mysqlname.SameDatabase("constraint_schema", "?")+`
		) AS external_foreign_keys
	`, mysqlname.BindList(schema, 2)...).Scan(&count); err != nil {
		return fmt.Errorf("inspect cross-database foreign keys: %w", err)
	}
	if count > 0 {
		return fmt.Errorf("refusing to clean database %q: %d foreign key constraints from other databases reference it", schema, count)
	}
	return nil
}

// internalForeignKeysQuery lists the foreign keys of the bound database whose
// referenced table it names too, one bind per [mysqlname.SameDatabase] predicate.
func internalForeignKeysQuery() string {
	return `
		SELECT table_name, constraint_name
		FROM (
			SELECT DISTINCT table_name, constraint_name
			FROM information_schema.key_column_usage
			WHERE ` + mysqlname.SameDatabase("constraint_schema", "?") + `
			  AND referenced_table_name IS NOT NULL
		) AS internal_foreign_keys
		ORDER BY table_name, constraint_name
	`
}

func listInternalForeignKeys(
	ctx context.Context,
	conn *sql.Conn,
	schema string,
) ([]cleanupForeignKey, error) {
	rows, err := conn.QueryContext(ctx, internalForeignKeysQuery(), mysqlname.BindList(schema, 1)...)
	if err != nil {
		return nil, fmt.Errorf("query internal foreign keys: %w", err)
	}
	defer rows.Close()

	var foreignKeys []cleanupForeignKey
	for rows.Next() {
		var foreignKey cleanupForeignKey
		if err := rows.Scan(&foreignKey.Table, &foreignKey.Name); err != nil {
			return nil, fmt.Errorf("scan internal foreign key: %w", err)
		}
		foreignKeys = append(foreignKeys, foreignKey)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate internal foreign keys: %w", err)
	}

	return foreignKeys, nil
}

func rejectExternalViews(ctx context.Context, conn *sql.Conn, schema, dialect string) error {
	count, err := externalViewCount(ctx, conn, schema, dialect)
	if err != nil {
		return err
	}
	if count > 0 {
		return fmt.Errorf(
			"refusing to clean database %q: %d views from other databases reference it",
			schema,
			count,
		)
	}
	return nil
}

func externalViewCount(ctx context.Context, conn *sql.Conn, schema, dialect string) (int, error) {
	if platform.NormalizeDialect(dialect) == platform.MariaDB {
		return mariaDBExternalViewCount(ctx, conn, schema)
	}
	return mySQLExternalViewCount(ctx, conn, schema)
}

func rejectExternalStoredPrograms(ctx context.Context, conn *sql.Conn, schema string) error {
	var externalSchema string
	var name string
	var kind string
	err := conn.QueryRowContext(ctx, `
		SELECT object_schema, object_name, object_kind
		FROM (
			SELECT
				routine_schema AS object_schema,
				routine_name AS object_name,
				routine_type AS object_kind
			FROM information_schema.routines
			WHERE NOT `+mysqlname.SameDatabase("routine_schema", "?")+`
			  AND routine_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')

			UNION ALL

			SELECT event_schema, event_name, 'EVENT'
			FROM information_schema.events
			WHERE NOT `+mysqlname.SameDatabase("event_schema", "?")+`
			  AND event_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')

			UNION ALL

			SELECT trigger_schema, trigger_name, 'TRIGGER'
			FROM information_schema.triggers
			WHERE NOT `+mysqlname.SameDatabase("trigger_schema", "?")+`
			  AND trigger_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
		) AS external_stored_programs
		ORDER BY object_schema, object_kind, object_name
		LIMIT 1
	`, mysqlname.BindList(schema, 3)...).Scan(&externalSchema, &name, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect external stored programs: %w", err)
	}
	return fmt.Errorf(
		"refusing to clean database %q: external %s %s may reference the cleanup realm",
		schema,
		strings.ToLower(kind),
		quoteQualifiedIdent(externalSchema, name),
	)
}

func mySQLExternalViewCount(ctx context.Context, conn *sql.Conn, schema string) (int, error) {
	var count int
	if err := conn.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM (
			SELECT DISTINCT view_schema, view_name
			FROM information_schema.view_table_usage
			WHERE `+mysqlname.SameDatabase("table_schema", "?")+`
			  AND NOT `+mysqlname.SameDatabase("view_schema", "?")+`
		) AS external_views
	`, mysqlname.BindList(schema, 2)...).Scan(&count); err != nil {
		return 0, fmt.Errorf("inspect cross-database views: %w", err)
	}
	return count, nil
}

// mariaDBExternalViewsQuery counts the views of other databases whose
// definition names an object of the bound database as `schema`.`object`: a
// table, view or sequence, or a stored routine. Its binds are the database,
// [mysqlname.Binds] times for each of three [mysqlname.SameDatabase]
// predicates, then the quoted database and a dot, [mysqlname.Binds] times.
//
// MariaDB has no information_schema.view_table_usage relation. It writes
// every table reference in VIEW_DEFINITION qualified and quoted, and a column
// as `alias`.`column`, so the qualifier alone does not tell a database from
// an alias: the sys view x$ps_digest_95th_percentile_by_avg_us holds `s1`.`cnt`
// and `s2`.`avg_us`, and measured on MariaDB 12.3.3 a search for `s1`. refused
// to clean a database named s1. The object name after the qualifier is what a
// reference to the database names. An alias that matches the database's name
// and a column that matches one of its objects is still counted, which
// refuses a cleanup rather than breaking a view.
func mariaDBExternalViewsQuery() string {
	return `
		SELECT COUNT(*)
		FROM information_schema.views AS external_views
		WHERE NOT ` + mysqlname.SameDatabase("external_views.table_schema", "?") + `
		  AND EXISTS (
			SELECT 1
			FROM (
				SELECT table_name AS object_name
				FROM information_schema.tables
				WHERE ` + mysqlname.SameDatabase("table_schema", "?") + `

				UNION ALL

				SELECT routine_name
				FROM information_schema.routines
				WHERE ` + mysqlname.SameDatabase("routine_schema", "?") + `
			) AS realm_objects
			WHERE ` + mysqlname.ContainsName("external_views.view_definition",
		"CONCAT(?, '`', REPLACE(realm_objects.object_name, '`', '``'), '`')") + `
		  )
	`
}

func mariaDBExternalViewCount(ctx context.Context, conn *sql.Conn, schema string) (int, error) {
	var count int
	binds := append(mysqlname.BindList(schema, 3), mysqlname.BindList(quoteIdent(schema)+".", 1)...)
	if err := conn.QueryRowContext(ctx, mariaDBExternalViewsQuery(), binds...).Scan(&count); err != nil {
		return 0, fmt.Errorf("inspect cross-database views: %w", err)
	}
	return count, nil
}

// cleanupObjectsQuery lists the tables, views, sequences, routines and events
// of the bound database in the order a cleanup drops them.
func cleanupObjectsQuery() string {
	return `
		SELECT object_name, object_kind
		FROM (
			SELECT
				table_name AS object_name,
				CASE table_type
					WHEN 'VIEW' THEN 'VIEW'
					WHEN 'SEQUENCE' THEN 'SEQUENCE'
					ELSE 'TABLE'
				END AS object_kind,
				CASE table_type
					WHEN 'VIEW' THEN 10
					WHEN 'SEQUENCE' THEN 40
					ELSE 30
				END AS priority
			FROM information_schema.tables
			WHERE ` + mysqlname.SameDatabase("table_schema", "?") + `
			  AND table_type IN ('BASE TABLE', 'VIEW', 'SEQUENCE', 'SYSTEM VERSIONED')

			UNION ALL

			SELECT routine_name, routine_type, 20
			FROM information_schema.routines
			WHERE ` + mysqlname.SameDatabase("routine_schema", "?") + `

			UNION ALL

			SELECT event_name, 'EVENT', 0
			FROM information_schema.events
			WHERE ` + mysqlname.SameDatabase("event_schema", "?") + `
		) AS cleanup_objects
		ORDER BY priority, object_kind, object_name
	`
}

func listCleanupObjects(ctx context.Context, conn *sql.Conn, schema string) ([]cleanupObject, error) {
	rows, err := conn.QueryContext(ctx, cleanupObjectsQuery(), mysqlname.BindList(schema, 3)...)
	if err != nil {
		return nil, fmt.Errorf("query schema objects: %w", err)
	}
	defer rows.Close()

	var objects []cleanupObject
	for rows.Next() {
		var object cleanupObject
		if err := rows.Scan(&object.Name, &object.Kind); err != nil {
			return nil, fmt.Errorf("scan schema object: %w", err)
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate schema objects: %w", err)
	}

	return objects, nil
}

func discardConn(conn *sql.Conn) {
	// Never return a connection with unknown session state to the pool.
	_ = conn.Raw(func(any) error {
		return driver.ErrBadConn
	})
}

// isCreateTableStatement checks if a SQL statement is a CREATE TABLE statement
func (w *Writer) isCreateTableStatement(sqlExpr string) bool {
	return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sqlExpr)), "CREATE TABLE")
}

// isCreateIndexStatement checks if a SQL statement is a CREATE INDEX statement
func (w *Writer) isCreateIndexStatement(sqlExpr string) bool {
	return strings.Contains(strings.ToUpper(strings.TrimSpace(sqlExpr)), "CREATE") &&
		strings.Contains(strings.ToUpper(strings.TrimSpace(sqlExpr)), "INDEX")
}

// extractTableNameFromCreateTable extracts table name from CREATE TABLE statement
func (w *Writer) extractTableNameFromCreateTable(sqlExpr string) string {
	// Simple regex to extract table name from "CREATE TABLE tablename ("
	parts := strings.Fields(strings.TrimSpace(sqlExpr))
	if len(parts) >= 3 && strings.ToUpper(parts[0]) == "CREATE" && strings.ToUpper(parts[1]) == "TABLE" {
		return strings.TrimSuffix(parts[2], "(")
	}
	return ""
}

// extractTableNameFromCreateIndex extracts table name from CREATE INDEX statement
func (w *Writer) extractTableNameFromCreateIndex(sqlExpr string) string {
	// Look for "ON tablename" pattern
	parts := strings.Fields(strings.TrimSpace(sqlExpr))
	for i, part := range parts {
		if strings.ToUpper(part) == "ON" && i+1 < len(parts) {
			return strings.TrimSuffix(parts[i+1], "(")
		}
	}
	return ""
}

// SetDryRun enables or disables dry run mode
func (w *Writer) SetDryRun(dryRun bool) {
	w.dryRun = dryRun
}

// IsDryRun returns whether dry run mode is enabled
func (w *Writer) IsDryRun() bool {
	return w.dryRun
}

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
	return sqlrunner.NewTx(w.tx)
}
