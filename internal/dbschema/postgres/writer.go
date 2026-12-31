package postgres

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

	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/pgdefaultacl"
	"ptah.run/internal/pgschemastate"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/serverobjects"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
)

// protectedDatabases are the databases a realm cleanup refuses, by lower-case
// name.
//
// A system database is refused on every server: a template that every later
// CREATE DATABASE copies, or one the server keeps for itself. A default
// database is a user database the server is created with. On a server the
// operator named it is where work that is not the run's tends to live, so it
// is refused there; on a server the run owns it holds nothing else, and is
// cleaned like any other.
type protectedDatabases struct {
	system   []string
	defaults []string
}

// refusal returns why a realm cleanup of database on server is refused, or nil.
func (p protectedDatabases) refusal(database string, server dbreset.Server) error {
	name := strings.ToLower(database)
	if slices.Contains(p.system, name) {
		return fmt.Errorf("refusing to clean protected PostgreSQL-family database %q", database)
	}
	if server != dbreset.OwnedServer && slices.Contains(p.defaults, name) {
		return fmt.Errorf(
			"refusing to clean protected PostgreSQL-family database %q: %w",
			database,
			dbreset.ErrServerDefaultDatabase,
		)
	}
	return nil
}

var protectedPostgresDatabases = protectedDatabases{
	system:   []string{"template0", "template1"},
	defaults: []string{"postgres"},
}

// protectedCockroachDatabases keeps system, which holds the cluster's own
// catalog. defaultdb and postgres are the empty user databases every cluster
// starts with.
var protectedCockroachDatabases = protectedDatabases{
	system:   []string{"system"},
	defaults: []string{"defaultdb", "postgres"},
}

// protectedYugabyteDatabases keeps the templates and system_platform, which a
// YugabyteDB cluster reserves for its own platform tables. yugabyte and
// postgres are the user databases every cluster starts with.
var protectedYugabyteDatabases = protectedDatabases{
	system:   []string{"system_platform", "template0", "template1"},
	defaults: []string{"postgres", "yugabyte"},
}

func quoteIdent(name string) string {
	return sqlident.Quote(platform.Postgres, name)
}

// PostgreSQLWriter writes schemas to PostgreSQL databases
type PostgreSQLWriter struct {
	db     sqlrunner.Runner
	schema string
	// dialect is the member of the PostgreSQL family the writer is for. It
	// decides which schemas a realm cleanup leaves to the server; see
	// [PostgreSQLWriter.systemSchemaDialect]. Empty means the writer was built
	// without one.
	dialect string
	dryRun  bool
	// caps decides whether cleanup may take a transaction. The writer cannot
	// ask the server: the answer has to be known BEFORE the transaction is
	// opened, and on a server that refuses DDL there the probe would be the
	// failure it is trying to avoid. The connection layer already resolves the
	// set, and the reader beside this writer already takes it.
	caps capability.Capabilities
}

type postgresTransactionWriter struct {
	beginContext     context.Context
	canceledRollback bool
	mu               sync.Mutex
	tx               *sql.Tx
	schema           string
	dryRun           bool
}

// NewPostgreSQLWriter creates a new PostgreSQL schema writer
func NewPostgreSQLWriter(db *sql.DB, schema string) *PostgreSQLWriter {
	if db == nil {
		return NewPostgreSQLWriterForRunner(nil, schema)
	}
	return NewPostgreSQLWriterForRunner(db, schema)
}

// NewPostgreSQLWriterForRunner creates a writer bound to a pool or pinned
// database session.
//
// It assumes the server accepts DDL inside a transaction, answers a recursive
// catalog query, and has pg_depend -- which every PostgreSQL-family engine
// except Spanner does. Callers that know the dialect should use
// [NewPostgreSQLWriterForRunnerWithCapabilities].
func NewPostgreSQLWriterForRunner(
	runner sqlrunner.Runner,
	schema string,
) *PostgreSQLWriter {
	return NewPostgreSQLWriterForRunnerWithCapabilities(
		runner, schema, "", capability.Of(map[capability.Capability]bool{
			capability.DDLInsideTransaction: true,
			capability.CatalogRecursiveCTE:  true,
			// pg_depend, for the same reason as the two above: every
			// PostgreSQL-family engine has it except Spanner, and a Spanner
			// caller knows its dialect and passes its own set. Leaving it out
			// made the cleanup query drop its extension-owned-routine filter
			// on every caller that used this constructor, which is most of them
			// (stokaro/ptah#1811).
			capability.CatalogDependencies:      true,
			capability.CatalogDefaultPrivileges: true,
			// format(), likewise: it assembles every DROP the query returns,
			// and only a catalog emulation lacks it.
			capability.PostgresCatalogFunctions: true,
			// The object kinds whose cleanup branches are gated. A caller that
			// does not name its dialect gets the full query, which is what
			// every PostgreSQL-family engine can answer.
			capability.Functions:        true,
			capability.Procedures:       true,
			capability.DomainTypes:      true,
			capability.CompositeTypes:   true,
			capability.RangeTypes:       true,
			capability.RowLevelSecurity: true,
			// pg_inherits, for the same reason: a caller that does not name its
			// dialect gets the full set of checks.
			capability.CatalogPartitions: true,
			// False, and written down rather than left out. A set answers a key
			// or it does not, and Has reports false for both -- so a key this
			// package consults and the set omits reads as a decision nobody
			// made (stokaro/ptah#2315).
			//
			// The decision here is the one stokaro/ptah#1811 measured: Spanner
			// behind PGAdapter refuses `DROP CONSTRAINT IF EXISTS`, and
			// dropping unguarded is safe on this path because the cleanup
			// enumerates from the catalog a moment earlier. See
			// [constraintDropGuard].
			capability.DropConstraintIfExists: false,
		}))
}

// NewPostgreSQLWriterForRunnerWithCapabilities creates a writer that knows what
// the server accepts and which member of the PostgreSQL family it is. An empty
// dialect is a writer that cannot tell; its realm cleanup leaves alone every
// schema a member of the family owns.
func NewPostgreSQLWriterForRunnerWithCapabilities(
	runner sqlrunner.Runner,
	schema, dialect string,
	caps capability.Capabilities,
) *PostgreSQLWriter {
	if schema == "" {
		schema = "public"
	}
	return &PostgreSQLWriter{
		db:      runner,
		schema:  schema,
		dialect: dialect,
		caps:    caps,
	}
}

// ExecuteSQL executes a standalone SQL statement. Values
// must be passed via args and referenced through `$N` placeholders; the SQL
// string itself should never be assembled with fmt.Sprintf for value
// interpolation. Identifiers (table/column names) cannot be parameterized
// and must be escaped via quoteIdent before being substituted in. A role's
// password variable the statement names is written in first, and kept out of
// the error; see [expandPasswords]. A refusal of a collation whose name an
// unquoted spelling folded to lower case says how to keep its case.
func (w *PostgreSQLWriter) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}

	expanded, err := expandPasswords(sqlExpr, rolepassword.Lookup(ctx))
	if err != nil {
		return err
	}
	if _, err := w.db.ExecContext(ctx, expanded.text, args...); err != nil {
		return fmt.Errorf("SQL execution failed: %w\nSQL: %s%s%s", expanded.redact(err), sqlExpr, collationFoldHint(err), grantOptionHint(err, sqlExpr))
	}
	return nil
}

// CheckStatement returns the error ExecuteSQL gives a statement before sending
// it: a role password whose variable is not set, or a password variable named
// anywhere else. It sends nothing, and a dry run refuses nothing.
func (w *PostgreSQLWriter) CheckStatement(ctx context.Context, sqlExpr string) error {
	if w.dryRun {
		return nil
	}
	_, err := expandPasswords(sqlExpr, rolepassword.Lookup(ctx))
	return err
}

// BeginTransaction starts a transaction and returns a transaction-scoped
// writer. The parent writer keeps no active transaction state.
func (w *PostgreSQLWriter) BeginTransaction(ctx context.Context) (catalog.SchemaTransaction, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would begin transaction")
		return &postgresTransactionWriter{schema: w.schema, dryRun: true}, nil
	}
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}

	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &postgresTransactionWriter{beginContext: ctx, tx: tx, schema: w.schema}, nil
}

// ExecuteSQL executes SQL against the transaction, and says how to keep the
// case of a collation name the way [PostgreSQLWriter.ExecuteSQL] does.
func (w *postgresTransactionWriter) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	_, err := w.ExecContext(ctx, sqlExpr, args...)
	return err
}

// ExecContext is ExecuteSQL that also returns the driver's result, so a caller
// that writes inside the transaction can count the rows its statement matched.
// A dry run counts zero.
func (w *postgresTransactionWriter) ExecContext(ctx context.Context, sqlExpr string, args ...any) (sql.Result, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return driver.RowsAffected(0), nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tx == nil {
		return nil, fmt.Errorf("transaction is closed")
	}
	expanded, err := expandPasswords(sqlExpr, rolepassword.Lookup(ctx))
	if err != nil {
		return nil, err
	}
	result, err := w.tx.ExecContext(ctx, expanded.text, args...)
	if err != nil {
		return nil, fmt.Errorf("SQL execution failed: %w\nSQL: %s%s%s", expanded.redact(err), sqlExpr, collationFoldHint(err), grantOptionHint(err, sqlExpr))
	}
	return result, nil
}

// CheckStatement is [PostgreSQLWriter.CheckStatement] for a statement of this
// transaction.
func (w *postgresTransactionWriter) CheckStatement(ctx context.Context, sqlExpr string) error {
	if w.dryRun {
		return nil
	}
	_, err := expandPasswords(sqlExpr, rolepassword.Lookup(ctx))
	return err
}

// SchemaQueryRunner exposes the live transaction to readers and session-state
// statements that must observe the same locked catalog snapshot. Dry-run and
// closed transactions deliberately expose no runner.
func (w *postgresTransactionWriter) SchemaQueryRunner() sqlrunner.Runner {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dryRun || w.tx == nil {
		return nil
	}
	return sqlrunner.NewTx(w.tx)
}

// ScanRow reads one row in the transaction into dest, so a caller that writes
// there can read back what it wrote. A query that finds no row returns
// [sql.ErrNoRows], and so does a dry run, which opened no transaction.
func (w *postgresTransactionWriter) ScanRow(ctx context.Context, dest []any, query string, args ...any) error {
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
func (w *postgresTransactionWriter) Commit() error {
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
func (w *postgresTransactionWriter) Rollback() error {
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
func (w *postgresTransactionWriter) IsDryRun() bool { return w.dryRun }

type postgresCleanupObject struct {
	Kind   string
	Schema string
	Name   string
	// Qualifier is the relation a constraint belongs to, and empty for every
	// other kind. A constraint is dropped through its table, so its own name is
	// not enough to build the statement.
	Qualifier string
	// Statement is the DROP the server assembled. It is empty on a server
	// without format(), where [buildCleanupStatement] assembles it instead.
	Statement string
}

type postgresCleanupCapabilities struct {
	retryFailedDDL bool
	// retryFailedDDLWithoutTransaction is retryFailedDDL for a server that
	// refuses DDL inside one. It is set where the transaction is given up
	// rather than declared per engine, because it answers the same question:
	// whether a refused drop may be attempted again once a later one has
	// removed what it was waiting on.
	retryFailedDDLWithoutTransaction bool
	// cleansOutsideTransaction reports a server whose cleanup runs on one
	// session with no transaction around it.
	//
	// YugabyteDB runs each schema statement in a transaction of its own, even
	// inside a transaction block: on 2026.1.2, with
	// yb_ddl_transaction_block_enabled at its default (off), a CREATE TABLE
	// between BEGIN and ROLLBACK stays. A transaction around the cleanup rolls
	// none of its drops back. What it does hold is a catalog snapshot, and a
	// breaking catalog change by any other session -- a role created anywhere
	// on the server, or a grant in this database -- fails the transaction's
	// next catalog read with SQLSTATE 40001 (MISMATCHED_SCHEMA). A rollback to
	// a savepoint taken before the read fails the same way, so the transaction
	// cannot recover. Outside a transaction block the server retries a
	// statement itself where it can ("even for single statements, which are
	// implicitly considered transactions", YugabyteDB's YSQL transaction
	// retries page), and a change fails only a statement it lands on, which
	// [PostgreSQLWriter.inCleanupSession] starts again from the catalog.
	cleansOutsideTransaction bool
	lockManagedRelations     bool
	inspectPartitionEdges    bool
	inspectDatabaseArtifacts bool
	cleanupLargeObjects      bool
	preservePublicSchema     bool
	// runsEachDDLAlone reports that the session commits the open transaction
	// ahead of each schema statement
	// ([dbreset.AutocommitBeforeDDL.CommitsEachSchemaStatement]), as
	// CockroachDB does while autocommit_before_ddl is on, so each drop of the
	// cleanup runs in a transaction of its own and a refused one fails alone.
	// The cleanup then retries a refused drop without a savepoint.
	//
	// CockroachDB records the tables, views, sequences and functions a
	// routine body names, and a function a table default calls, and refuses
	// a RESTRICT drop of one while something still names it (SQLSTATE
	// 2BP01). Its catalog reports none of these dependencies, so no fixed
	// order of the drops is right: a function that a table default calls
	// goes after that table and before a table the function reads.
	//
	// A savepoint cannot carry the retry: the first DROP commits the
	// transaction and takes the savepoint with it (SQLSTATE 3B001). Nothing
	// rolls back either, so before the first drop the cleanup refuses an
	// object outside its list that depends on one in it
	// ([refuseOutsideCleanupDependents]), and a failure that still comes
	// partway names the drops that ran before it. `SET LOCAL` cannot turn the setting on for the
	// cleanup alone: the transaction it belongs to ends at the first DROP,
	// and with the session's setting off the cleanup's COMMIT then fails with
	// 25P01, after every drop has run.
	runsEachDDLAlone bool
	// autocommitBeforeDDLOff reports a CockroachDB session that runs with
	// autocommit_before_ddl off. The drops share the cleanup's transaction,
	// and the first refused one aborts it, so the cleanup makes one pass,
	// the transaction rolls back on a refusal, and the refusal names the
	// setting. A retry there would answer every later statement with 25P02
	// in place of the refusal.
	autocommitBeforeDDLOff bool
	// readsSchemaOwnership reports that the catalog answers whether the
	// connecting role owns a schema, through pg_has_role, so a realm cleanup
	// can empty in place a kept schema it may not drop; see
	// [schemasNotDroppable]. CockroachDB keeps its public schema in place
	// whoever owns it, and is not asked.
	readsSchemaOwnership bool
	// showDefaultPrivileges reads the default privileges to revoke through
	// SHOW DEFAULT PRIVILEGES rather than pg_default_acl, which is what
	// CockroachDB needs; see [pgdefaultacl.ReadRevokesFromShow].
	showDefaultPrivileges bool
	protectedDatabases    protectedDatabases
	systemExtensions      []string
}

// cleanupConn is the part of a database handle the schema cleanup uses.
//
// Both *sql.Tx and *sql.DB satisfy it, which is the whole point: the cleanup
// runs inside a transaction where the server accepts DDL there, and directly on
// the pool where it does not. Spanner refuses DDL in an explicit transaction --
// `DDL statements are only allowed outside explicit transactions`, SQLSTATE
// 25000 -- so a cleanup that always took one could never finish (#1811).
type cleanupConn interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type postgresCleanupScope struct {
	schemas                []string
	extensionNamespaceJoin string
	systemExtensions       []string
	// realm reports that the cleanup owns the database realm and drops every
	// extension it does not keep. That is what lets it leave each object an
	// extension owns to the extension: removed by the extension's drop, or
	// kept with it. A schema-scoped cleanup refuses a schema that owns an
	// extension instead, so there nothing is left to a drop that never runs.
	realm bool
	// keptDefaultPrivileges are the default privileges the cleanup returns
	// to what they were instead of revoking them; see
	// [PostgreSQLWriter.collectDefaultPrivilegeStatements].
	keptDefaultPrivileges dbreset.DefaultPrivileges
}

func inspectCleanupCapabilities(
	ctx context.Context,
	tx cleanupConn,
) (postgresCleanupCapabilities, error) {
	var version string
	if err := tx.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return postgresCleanupCapabilities{}, fmt.Errorf(
			"failed to inspect PostgreSQL-family cleanup capabilities: %w",
			err,
		)
	}

	version = strings.ToLower(version)
	switch {
	case strings.Contains(version, "cockroachdb"):
		setting, err := dbreset.ReadAutocommitBeforeDDL(ctx, tx)
		if err != nil {
			return postgresCleanupCapabilities{}, fmt.Errorf(
				"failed to inspect CockroachDB cleanup capabilities: %w",
				err,
			)
		}
		return postgresCleanupCapabilities{
			runsEachDDLAlone:       setting.CommitsEachSchemaStatement(),
			autocommitBeforeDDLOff: setting == dbreset.AutocommitBeforeDDLOff,
			preservePublicSchema:   true,
			showDefaultPrivileges:  true,
			protectedDatabases:     protectedCockroachDatabases,
		}, nil
	case strings.Contains(version, "yugabytedb"),
		strings.Contains(version, "yugabyte"),
		strings.Contains(version, "-yb-"):
		return postgresCleanupCapabilities{
			retryFailedDDL:           true,
			cleansOutsideTransaction: true,
			inspectPartitionEdges:    true,
			inspectDatabaseArtifacts: true,
			readsSchemaOwnership:     true,
			protectedDatabases:       protectedYugabyteDatabases,
			systemExtensions:         cleanupSystemExtensions(platform.YugabyteDB),
		}, nil
	default:
		isPostgreSQL := strings.Contains(version, "postgresql")
		return postgresCleanupCapabilities{
			retryFailedDDL:           true,
			lockManagedRelations:     isPostgreSQL,
			inspectPartitionEdges:    true,
			inspectDatabaseArtifacts: isPostgreSQL,
			cleanupLargeObjects:      isPostgreSQL,
			readsSchemaOwnership:     true,
			protectedDatabases:       protectedPostgresDatabases,
			systemExtensions:         cleanupSystemExtensions(platform.Postgres),
		}, nil
	}
}

// cleanupSystemExtensions are the extensions a realm cleanup leaves on a
// server of the dialect: plpgsql, which PostgreSQL and YugabyteDB both install
// in every database, and the ones [serverobjects.Extensions] names, which the
// comparison reads as well. YugabyteDB 2026.1.2 refuses to drop either of its
// own (stokaro/ptah#3693).
func cleanupSystemExtensions(dialect string) []string {
	return keptCleanupExtensions([]string{"plpgsql"}, serverobjects.Extensions(dialect))
}

// defaultPrivilegeRevokeReader reads the default privileges a cleanup revokes.
type defaultPrivilegeRevokeReader func(
	ctx context.Context,
	q pgdefaultacl.Querier,
	schemas []string,
) ([]pgdefaultacl.Revoke, error)

// defaultPrivilegeRevokes picks the read of the default privileges to revoke:
// SHOW DEFAULT PRIVILEGES on CockroachDB, and pg_default_acl elsewhere.
func (c postgresCleanupCapabilities) defaultPrivilegeRevokes() defaultPrivilegeRevokeReader {
	if c.showDefaultPrivileges {
		return pgdefaultacl.ReadRevokesFromShow
	}
	return pgdefaultacl.ReadRevokes
}

// keepsDefaultPrivileges reports whether the cleanup can return default
// privileges to what they were rather than revoke them. It reads them back
// from pg_default_acl, which CockroachDB answers in a shape that cannot be
// read back ([pgdefaultacl.ReadGlobalFromShow]), so a CockroachDB cleanup
// keeps none and a dev database holding one is refused before it is reset.
func (c postgresCleanupCapabilities) keepsDefaultPrivileges() bool {
	return !c.showDefaultPrivileges
}

// globalDefaultPrivilegeResetReader reads the statements that return the global
// default privileges to the built-in ones.
type globalDefaultPrivilegeResetReader func(ctx context.Context, q pgdefaultacl.Querier) ([]pgdefaultacl.Revoke, error)

// globalDefaultPrivilegeResets picks the read of the global default privileges
// a realm cleanup resets: SHOW DEFAULT PRIVILEGES on CockroachDB, and
// pg_default_acl elsewhere.
func (c postgresCleanupCapabilities) globalDefaultPrivilegeResets() globalDefaultPrivilegeResetReader {
	if c.showDefaultPrivileges {
		return pgdefaultacl.ReadGlobalResetsFromShow
	}
	return pgdefaultacl.ReadGlobalResets
}

// withoutTransaction returns the capabilities as they apply on a server that
// refuses DDL inside one.
//
// The two fields move together and in opposite directions, which is the whole
// content of this function: the savepoint goes because there is no transaction
// to roll back inside, and the retry stays because nothing about it needed one.
func (c postgresCleanupCapabilities) withoutTransaction() postgresCleanupCapabilities {
	c.retryFailedDDL = false
	c.retryFailedDDLWithoutTransaction = true
	return c
}

func (c postgresCleanupCapabilities) dropObjects(
	ctx context.Context,
	tx cleanupConn,
	objects []postgresCleanupObject,
) error {
	if c.runsEachDDLAlone {
		if err := refuseOutsideCleanupDependents(ctx, tx, objects); err != nil {
			return err
		}
		indexTables, err := cleanupIndexTables(ctx, tx, objects)
		if err != nil {
			return err
		}
		return dropCleanupObjectsRetrying(ctx, tx, objects, indexTables)
	}
	if c.retryFailedDDL {
		// The retry loop drops each object inside a SAVEPOINT, so it needs a
		// real transaction. The capability is only ever set on the path that
		// opened one; the check is here so a future caller that forgets gets a
		// diagnostic rather than a panic.
		sqlTx, ok := tx.(*sql.Tx)
		if !ok {
			return fmt.Errorf("cleanup retry needs a transaction, which this server does not accept DDL in")
		}
		return dropCleanupObjects(ctx, sqlTx, objects)
	}
	if c.retryFailedDDLWithoutTransaction {
		return dropCleanupObjectsRetrying(ctx, tx, objects, nil)
	}
	err := dropCleanupObjectsOnce(ctx, tx, objects)
	if err != nil && c.autocommitBeforeDDLOff {
		return errors.Join(err, errors.New(
			"the session runs with autocommit_before_ddl off, so the drops share one transaction and a refused "+
				"one cannot be retried; with the setting on, the default from v25, the cleanup retries a refused "+
				"drop once the dependent that holds it up is dropped",
		))
	}
	return err
}

// postgresSchemaCleanupScope is the cleanup of the named schemas, leaving the
// kept extensions in them and every object those extensions own.
func postgresSchemaCleanupScope(schemas, keptExtensions []string) postgresCleanupScope {
	return postgresCleanupScope{
		schemas:                schemas,
		extensionNamespaceJoin: "JOIN managed_namespaces n ON n.oid = e.extnamespace",
		systemExtensions:       keptExtensions,
	}
}

func postgresDatabaseCleanupScope(
	schemas,
	systemExtensions []string,
) postgresCleanupScope {
	return postgresCleanupScope{
		schemas:                schemas,
		extensionNamespaceJoin: "JOIN pg_namespace n ON n.oid = e.extnamespace",
		systemExtensions:       systemExtensions,
		realm:                  true,
	}
}

// postgresSchemaMetadata is a schema's owner, access list and comment, and
// whether the schema exists.
type postgresSchemaMetadata struct {
	exists bool
	state  dbreset.SchemaState
}

type postgresDatabaseCleanupPlan struct {
	capabilities postgresCleanupCapabilities
	rootMetadata postgresSchemaMetadata
	// publicMetadata is what the cleanup records of "public" when it is not
	// the root schema: the owner, grants and comment the cleanup restores if it
	// drops the schema. See [PostgreSQLWriter.executeDatabaseRealmCleanup].
	publicMetadata postgresSchemaMetadata
	// claimed are the schema states the dev database's claim recorded; see
	// [dbreset.Kept]. A schema the cleanup empties in place is returned to its
	// state, and one it drops is created again with it.
	claimed []dbreset.SchemaState
	schemas []string
	objects []postgresCleanupObject
	// keptExtensions are the extensions the cleanup leaves installed: the
	// server's own and the ones the caller asked to keep.
	keptExtensions []string
	// keptDefaultPrivileges are the default privileges the cleanup returns to
	// what they were, narrowed to the ones it owns. The check that the cleanup
	// finished leaves the schemas they are set in to
	// [PostgreSQLWriter.verifyKeptDefaultPrivileges].
	keptDefaultPrivileges dbreset.DefaultPrivileges
	// inPlaceSchemas are the schemas the cleanup empties where they stand
	// instead of dropping and recreating them: one a kept extension is
	// installed in, since DROP SCHEMA is refused while the extension depends
	// on it; a root schema holding a kept default privilege, which recreating
	// it would drop; and a kept schema the connecting role does not own,
	// which DROP SCHEMA refuses to that role (see [schemasNotDroppable]).
	inPlaceSchemas []string
	// notOwned are the in-place schemas the connecting role does not own.
	// The cleanup checks that each still has its claimed state rather than
	// setting it, which only the owner may do.
	notOwned []undroppableSchema
	// untouched are the schemas the cleanup leaves as they are, contents and
	// all. They are not in schemas, and the check that the cleanup finished
	// does not look at them.
	untouched []string
}

// keptExtensionSchemas returns the schemas the named extensions are installed
// in, less the ones the server of dialect owns, sorted. The cleanup empties
// those in place.
func keptExtensionSchemas(ctx context.Context, tx cleanupConn, dialect string, keep []string) ([]string, error) {
	if len(keep) == 0 {
		return nil, nil
	}
	// #nosec G202 -- Only placeholders are built here; the names are bound.
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT n.nspname
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		WHERE e.extname IN (`+postgresPlaceholders(len(keep))+`)
		ORDER BY n.nspname`, stringsToAny(keep)...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the schemas of the kept extensions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var schemas []string
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return nil, fmt.Errorf("failed to scan the schema of a kept extension: %w", err)
		}
		if !pgsystemschema.IsPostgresFamilySystemSchema(dialect, schema) {
			schemas = append(schemas, schema)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the schemas of the kept extensions: %w", err)
	}
	return schemas, nil
}

// keptCleanupExtensions joins the server's own extensions and the caller's,
// sorted and without repeats, which is the set a realm cleanup leaves.
func keptCleanupExtensions(system, keep []string) []string {
	kept := append(slices.Clone(system), keep...)
	slices.Sort(kept)
	return slices.Compact(kept)
}

// ValidateFullCleanup checks the extension boundary before a caller presents
// a full cleanup plan. The writer repeats the check at execution time.
func (w *PostgreSQLWriter) ValidateFullCleanup(ctx context.Context) error {
	return w.rejectSchemaScopedExtensions(ctx, w.db, nil)
}

func (w *PostgreSQLWriter) rejectSchemaScopedExtensions(ctx context.Context, tx cleanupConn, keep []string) error {
	// DROP EXTENSION removes every member regardless of the member's schema.
	// Refuse it here because a schema-scoped cleanup cannot safely own that
	// database-wide operation, even when DROP EXTENSION uses RESTRICT.
	//
	// A kept extension is not dropped, so it is not refused -- as long as the
	// catalog can say which objects it owns, which is how the cleanup leaves
	// them alone.
	if !extensionOwnershipReadable(w.caps) {
		keep = nil
	}
	args := []any{w.schema}
	keptFilter := ""
	if len(keep) > 0 {
		// #nosec G202 -- Only placeholders are built here; the names are bound.
		keptFilter = " AND e.extname NOT IN (" + postgresPlaceholdersFrom(2, len(keep)) + ")"
		args = append(args, stringsToAny(keep)...)
	}
	var count int
	var first string
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(MIN(e.extname), '')
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		WHERE n.nspname = $1`+keptFilter, args...).Scan(&count, &first)
	if err != nil {
		return fmt.Errorf("failed to inspect schema-owned extensions: %w", err)
	}
	if count > 0 {
		return fmt.Errorf(
			"refusing to clean schema %q: extension %q is owned by it; "+
				"schema-scoped cleanup cannot prove that every extension member is confined to the schema",
			w.schema,
			first,
		)
	}
	return nil
}

// collectAllObjects lists the objects a cleanup of scope drops, in the order
// it drops them: the extensions, the foreign keys, the row-security policies,
// the views, the tables and the other relations, the routines, the types and
// the collations, then the default privileges it takes back.
//
// Every relation is dropped with RESTRICT, and a policy holds back each
// relation its expressions read. Two tables whose policies read each other's
// table cannot go first one before the other, and a drop retried after
// another succeeds never gets further. A policy of a managed table goes with
// its table anyway and nothing depends on a policy, so dropping the policies
// first changes what the cleanup removes in no way, and leaves RESTRICT to
// refuse a relation that something outside the cleanup reads.
func (w *PostgreSQLWriter) collectAllObjects(
	ctx context.Context,
	tx cleanupConn,
	scope postgresCleanupScope,
	capabilities postgresCleanupCapabilities,
) ([]postgresCleanupObject, error) {
	if len(scope.schemas) == 0 {
		return nil, nil
	}

	extensionFilter := ""
	args := stringsToAny(scope.schemas)
	if len(scope.systemExtensions) > 0 {
		extensionFilter = "WHERE e.extname NOT IN (" +
			postgresPlaceholdersFrom(len(args)+1, len(scope.systemExtensions)) + ")"
		args = append(args, stringsToAny(scope.systemExtensions)...)
	}
	query := strings.ReplaceAll(`
		WITH {{RECURSIVE}}
		managed_namespaces AS (
			SELECT n.oid, n.nspname
			FROM pg_namespace n
			WHERE {{SCHEMA_PREDICATE}}
		),{{EXTENSION_OWNED_CTE}}
		managed_views AS (
			SELECT c.oid
			FROM pg_class c
			JOIN managed_namespaces n ON n.oid = c.relnamespace
			AND c.relkind IN ('v', 'm')
		),
		view_dependencies AS (
			{{VIEW_DEPENDENCIES}}
		),
		view_depths AS (
			SELECT view.oid, 0 AS depth
			FROM managed_views view
			WHERE NOT EXISTS (
				SELECT 1
				FROM view_dependencies dependency
				WHERE dependency.dependent_oid = view.oid
			)

			{{VIEW_DEPTH_RECURSION}}
		),
		view_order AS (
			SELECT oid, MAX(depth) AS depth
			FROM view_depths
			GROUP BY oid
		),
{{BRANCH_EXTENSION_BEGIN}}		cleanup_objects AS (
			SELECT
				-10 AS priority,
				0 AS dependency_depth,
				'extension'::text AS object_kind,
				n.nspname AS object_schema,
				e.extname AS object_name,
				NULL::text AS object_qualifier,
				{{DROP_EXPR_1}} AS drop_statement
			FROM pg_extension e
			{{EXTENSION_NAMESPACE_JOIN}}
			{{SYSTEM_EXTENSION_FILTER}}{{BRANCH_EXTENSION_END}}

			UNION ALL

			SELECT
				0 AS priority,
				0 AS dependency_depth,
				'constraint'::text AS object_kind,
				n.nspname AS object_schema,
				con.conname AS object_name,
				c.relname,
				{{DROP_EXPR_2}} AS drop_statement
			FROM pg_constraint con
			JOIN pg_class c ON c.oid = con.conrelid
			JOIN managed_namespaces n ON n.oid = c.relnamespace
			WHERE (con.contype = 'f'{{ROUTINE_CHECK}}){{EXTENSION_OWNED_CONSTRAINT_FILTER}}{{ROUTINE_DEFAULTS}}

			UNION ALL

{{BRANCH_POLICY_BEGIN}}			SELECT
				5,
				0,
				'policy'::text,
				n.nspname,
				pol.polname,
				c.relname,
				{{DROP_EXPR_3}}
			FROM pg_policy pol
			JOIN pg_class c ON c.oid = pol.polrelid
			JOIN managed_namespaces n ON n.oid = c.relnamespace{{EXTENSION_OWNED_POLICY_FILTER}}{{BRANCH_POLICY_END}}

			UNION ALL

			SELECT
				CASE c.relkind
					WHEN 'v' THEN 10
					WHEN 'm' THEN 10
					WHEN 'i' THEN 25
					WHEN 'S' THEN 30
					ELSE 20
				END,
				COALESCE(view_order.depth, 0),
				CASE c.relkind
					WHEN 'v' THEN 'view'
					WHEN 'm' THEN 'materialized view'
					WHEN 'i' THEN 'index'
					WHEN 'f' THEN 'foreign table'
					WHEN 'S' THEN 'sequence'
					ELSE 'table'
				END,
				n.nspname,
				c.relname,
				NULL::text,
				{{DROP_EXPR_4}}
			FROM pg_class c
			JOIN managed_namespaces n ON n.oid = c.relnamespace
			LEFT JOIN view_order ON view_order.oid = c.oid
			WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S', 'i'){{EXTENSION_OWNED_RELATION_FILTER}}

			UNION ALL

{{BRANCH_ROUTINE_BEGIN}}			SELECT
				40,
				0,
				CASE p.prokind
					WHEN 'p' THEN 'procedure'
					WHEN 'a' THEN 'aggregate'
					ELSE 'function'
				END,
				n.nspname,
				p.proname,
				NULL::text,
				{{DROP_EXPR_5}}
			FROM pg_proc p
			JOIN managed_namespaces n ON n.oid = p.pronamespace
			WHERE (p.prokind = 'f' OR p.prokind = 'p' OR p.prokind = 'a' OR p.prokind = 'w'){{EXTENSION_OWNED_ROUTINE_FILTER}}{{EXTENSION_OWNED_PROC_FILTER}}{{BRANCH_ROUTINE_END}}

			UNION ALL

{{BRANCH_OPERATOR_BEGIN}}			SELECT
				36,
				0,
				'operator class'::text,
				n.nspname,
				opc.opcname,
				NULL::text,
				{{DROP_EXPR_6}}
			FROM pg_opclass opc
			JOIN pg_am am ON am.oid = opc.opcmethod
			JOIN managed_namespaces n ON n.oid = opc.opcnamespace{{EXTENSION_OWNED_OPCLASS_FILTER}}

			UNION ALL

			SELECT
				37,
				0,
				'operator family'::text,
				n.nspname,
				opf.opfname,
				NULL::text,
				{{DROP_EXPR_7}}
			FROM pg_opfamily opf
			JOIN pg_am am ON am.oid = opf.opfmethod
			JOIN managed_namespaces n ON n.oid = opf.opfnamespace{{EXTENSION_OWNED_OPFAMILY_FILTER}}

			UNION ALL

			SELECT
				38,
				0,
				'operator'::text,
				n.nspname,
				o.oprname,
				NULL::text,
				{{DROP_EXPR_8}}
			FROM pg_operator o
			JOIN managed_namespaces n ON n.oid = o.oprnamespace{{EXTENSION_OWNED_OPERATOR_FILTER}}{{BRANCH_OPERATOR_END}}

			UNION ALL

{{BRANCH_USERTYPE_BEGIN}}			SELECT
				50,
				0,
				'type',
				n.nspname,
				t.typname,
				NULL::text,
				{{DROP_EXPR_9}}
			FROM pg_type t
			JOIN managed_namespaces n ON n.oid = t.typnamespace
			LEFT JOIN pg_class c ON c.oid = t.typrelid
			WHERE (
				t.typtype IN ('e', 'd', 'r')
				OR (t.typtype = 'c' AND c.relkind = 'c')
			  ){{EXTENSION_OWNED_TYPE_FILTER}}{{BRANCH_USERTYPE_END}}

			UNION ALL

{{BRANCH_COLLATION_BEGIN}}			SELECT
				60,
				0,
				'collation',
				n.nspname,
				c.collname,
				NULL::text,
				{{DROP_EXPR_10}}
			FROM pg_collation c
			JOIN managed_namespaces n ON n.oid = c.collnamespace{{EXTENSION_OWNED_COLLATION_FILTER}}{{POSTGRES_EXTRAS}}
		)
{{BRANCH_COLLATION_END}}		SELECT object_kind, object_schema, object_name, object_qualifier, drop_statement
		FROM cleanup_objects
		ORDER BY priority, dependency_depth DESC, object_schema, object_kind, object_name
	`, "{{SCHEMA_PREDICATE}}", postgresSchemaPredicate(len(scope.schemas)))
	query = strings.ReplaceAll(query, "{{EXTENSION_NAMESPACE_JOIN}}", scope.extensionNamespaceJoin)
	query = strings.ReplaceAll(query, "{{SYSTEM_EXTENSION_FILTER}}", extensionFilter)
	query = w.cleanupCatalogQuery(query)
	query = strings.ReplaceAll(
		query, "{{EXTENSION_OWNED_ROUTINE_FILTER}}", extensionOwnedRoutineFilter(w.caps))
	if (scope.realm || len(scope.systemExtensions) > 0) && extensionOwnershipReadable(w.caps) {
		query = withExtensionOwnedFilters(query)
	} else {
		query = withoutExtensionOwnedFilters(query)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query schema objects: %w", err)
	}
	defer rows.Close()
	objects, err := scanCleanupObjects(rows, w.caps)
	if err != nil {
		return nil, err
	}
	// The default privileges are taken back after every drop.
	privileges, err := w.collectDefaultPrivilegeStatements(ctx, tx, scope, capabilities)
	if err != nil {
		return nil, err
	}
	return append(objects, privileges...), nil
}

// scanCleanupObjects reads the objects the cleanup query lists, building the
// statement of each object the query gives none.
func scanCleanupObjects(rows *sql.Rows, caps capability.Capabilities) ([]postgresCleanupObject, error) {
	var objects []postgresCleanupObject
	for rows.Next() {
		var object postgresCleanupObject
		var qualifier, statement sql.NullString
		if err := rows.Scan(&object.Kind, &object.Schema, &object.Name, &qualifier, &statement); err != nil {
			return nil, fmt.Errorf("failed to scan schema object: %w", err)
		}
		object.Qualifier = qualifier.String
		object.Statement = statement.String
		if object.Statement == "" {
			built, err := buildCleanupStatement(object, caps)
			if err != nil {
				return nil, err
			}
			object.Statement = built
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate schema objects: %w", err)
	}
	return objects, nil
}

// collectDefaultPrivilegeStatements returns what a cleanup does to the default
// privileges it owns: a revoke per grantee of each one set in the managed
// schemas, and for a realm cleanup the resets that return each global default
// to the built-in one.
//
// The ones scope.keptDefaultPrivileges names are a dev database's environment
// rather than the run's state, as its extensions are, and they are returned to
// what they were when the database was claimed instead
// ([pgdefaultacl.Reconcile]). Only a grantee whose privileges the run changed
// gets a statement there, so a default the run did not touch is left as it is,
// and so is a grantor the connecting role could not set defaults for. A
// schema-scoped cleanup owns no global default otherwise, and returns the kept
// ones to what they were too, so a global default the run created does not
// outlive it.
func (w *PostgreSQLWriter) collectDefaultPrivilegeStatements(
	ctx context.Context,
	tx cleanupConn,
	scope postgresCleanupScope,
	capabilities postgresCleanupCapabilities,
) ([]postgresCleanupObject, error) {
	kept := keptDefaultPrivilegesIn(scope, capabilities)
	revokes, err := w.collectDefaultPrivilegeRevokes(ctx, tx,
		excludeStrings(scope.schemas, kept.Scope.Schemas), capabilities.defaultPrivilegeRevokes())
	if err != nil {
		return nil, err
	}
	reconciled, err := w.collectDefaultPrivilegeReconciliation(ctx, tx, kept)
	if err != nil {
		return nil, err
	}
	objects := slices.Concat(revokes, reconciled)
	if !scope.realm || kept.Scope.Global {
		return objects, nil
	}
	resets, err := w.collectGlobalDefaultPrivilegeResets(ctx, tx, capabilities.globalDefaultPrivilegeResets())
	if err != nil {
		return nil, err
	}
	return append(objects, resets...), nil
}

// keptDefaultPrivilegesIn narrows the default privileges a cleanup keeps to
// the ones it owns: those set in the schemas it manages, and the global ones.
// A cleanup that cannot read them back keeps none.
func keptDefaultPrivilegesIn(
	scope postgresCleanupScope,
	capabilities postgresCleanupCapabilities,
) dbreset.DefaultPrivileges {
	kept := scope.keptDefaultPrivileges
	if !capabilities.keepsDefaultPrivileges() || kept.Scope.IsZero() {
		return dbreset.DefaultPrivileges{}
	}
	narrowed := dbreset.DefaultPrivileges{Scope: dbreset.DefaultPrivilegeScope{Global: kept.Scope.Global}}
	for _, schema := range kept.Scope.Schemas {
		if slices.Contains(scope.schemas, schema) {
			narrowed.Scope.Schemas = append(narrowed.Scope.Schemas, schema)
		}
	}
	for _, row := range kept.Rows {
		if row.Schema == "" && narrowed.Scope.Global || slices.Contains(narrowed.Scope.Schemas, row.Schema) {
			narrowed.Rows = append(narrowed.Rows, row)
		}
	}
	return narrowed
}

// collectDefaultPrivilegeReconciliation returns the statements that return the
// default privileges kept names to kept.Rows, or nothing on a server whose
// catalog has no pg_default_acl.
func (w *PostgreSQLWriter) collectDefaultPrivilegeReconciliation(
	ctx context.Context,
	tx cleanupConn,
	kept dbreset.DefaultPrivileges,
) ([]postgresCleanupObject, error) {
	if kept.Scope.IsZero() || !w.caps.Has(capability.CatalogDefaultPrivileges) {
		return nil, nil
	}
	current, err := readDefaultPrivilegeRows(ctx, tx, kept.Scope)
	if err != nil {
		return nil, err
	}
	statements := pgdefaultacl.Reconcile(kept.Rows, current)
	objects := make([]postgresCleanupObject, 0, len(statements))
	for _, statement := range statements {
		objects = append(objects, postgresCleanupObject{
			Kind:      defaultPrivilegeKind,
			Schema:    statement.Schema,
			Name:      statement.Name(),
			Statement: statement.Statement,
		})
	}
	return objects, nil
}

// verifyKeptDefaultPrivileges refuses a cleanup that left the default
// privileges it keeps different from what they were when the database was
// claimed.
func (w *PostgreSQLWriter) verifyKeptDefaultPrivileges(
	ctx context.Context,
	tx cleanupConn,
	kept dbreset.DefaultPrivileges,
) error {
	left, err := w.collectDefaultPrivilegeReconciliation(ctx, tx, kept)
	if err != nil {
		return err
	}
	if len(left) > 0 {
		return fmt.Errorf(
			"PostgreSQL cleanup left default privilege %q in schema %q different from what the dev database held when it was claimed",
			left[0].Name, left[0].Schema,
		)
	}
	return nil
}

// The routine kinds are compared with OR rather than IN, and pg_class's are
// not, which looks inconsistent and is measured rather than chosen. Cloud
// Spanner's PostgreSQL interface answers this one branch with `ANY, SOME, and
// IN expressions requiring array casting are not supported` while accepting the
// identical shape against pg_class -- its pg_proc emulation types prokind
// differently. Isolated by running each UNION branch of this query against the
// emulator on its own (stokaro/ptah#1811).

// postgresSchemaPredicate matches the managed namespaces by name.
//
// A single schema is compared with = rather than IN, and not for tidiness.
// Cloud Spanner's PostgreSQL interface answers a parameterized IN with `ANY,
// SOME, and IN expressions requiring array casting are not supported`, measured
// on the emulator through PGAdapter 0.55.2, so the cleanup query could not run
// there at all. Equality says the same thing to every engine and is what a
// one-element IN reduces to (stokaro/ptah#1811).
func postgresSchemaPredicate(count int) string {
	if count == 1 {
		return "n.nspname = $1"
	}
	return "n.nspname IN (" + postgresPlaceholders(count) + ")"
}

func postgresPlaceholders(count int) string {
	return postgresPlaceholdersFrom(1, count)
}

func postgresPlaceholdersFrom(start, count int) string {
	placeholders := make([]string, count)
	for i := range count {
		placeholders[i] = fmt.Sprintf("$%d", start+i)
	}
	return strings.Join(placeholders, ", ")
}

func stringsToAny(values []string) []any {
	args := make([]any, len(values))
	for i := range values {
		args[i] = values[i]
	}
	return args
}

// viewOrderingShape names the two forms the cleanup query takes.
type viewOrderingShape int

const (
	// recursiveViewOrdering walks pg_rewrite so a view is dropped after the
	// views it selects from.
	recursiveViewOrdering viewOrderingShape = iota
	// flatViewOrdering asks neither question, for a server that cannot answer
	// them.
	flatViewOrdering
)

// extensionOwnedRoutineFilter returns the clause that keeps an extension's own
// routines out of the cleanup, or an empty string on a server whose catalog
// cannot answer the question.
//
// The clause reads pg_depend. That relation is exactly what
// capability.CatalogDependencies names, and a MISSING relation cannot be stood
// in for by a constant the way a missing function can -- the statement fails to
// parse before any row is read, so the whole cleanup query dies rather than one
// column coming back null. Measured on the Cloud Spanner emulator through
// PGAdapter 0.55.2: `relation "pg_depend" does not exist` (stokaro/ptah#1811).
//
// Dropping the clause there is safe rather than merely necessary. It exists to
// skip routines an extension owns, and a server with no pg_depend has no
// extension-owned routines to skip: on Spanner's PostgreSQL interface the
// preset already reports no extensions and no user functions, so the filter
// removes nothing it would have removed.
//
// The reader honors this key too (stokaro/ptah#942). Without the same
// treatment on the cleanup path, a scenario that creates a table cannot clean
// up after itself on Spanner even with the transaction half in place.
func extensionOwnedRoutineFilter(caps capability.Capabilities) string {
	if !caps.Has(capability.CatalogDependencies) {
		return ""
	}
	return `
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend d
				WHERE d.classid = 'pg_proc'::regclass
				  AND d.objid = p.oid
				  AND d.deptype = 'i'
			  )`
}

// extensionOwnedCTE names every object an extension owns: its members, and
// what depends on a member internally or automatically, such as a member
// table's indexes, constraints, row type and TOAST table. It is the set a
// realm cleanup leaves to the extension. For an extension it drops, the
// extension's drop removes the set, and statements queued for it separately
// would run after it was gone: a dev database holding timescaledb failed on
// the foreign keys of _timescaledb_catalog (stokaro/ptah#3540). For an
// extension it keeps, dropping any of it is refused while the extension
// stands.
//
// It starts with a newline and ends with a comma so it slots between the CTEs
// around it.
const extensionOwnedCTE = `
		extension_owned(classid, objid) AS (
			SELECT d.classid, d.objid
			FROM pg_depend d
			WHERE d.deptype = 'e'

			UNION

			SELECT d.classid, d.objid
			FROM pg_depend d
			JOIN extension_owned owned
			  ON owned.classid = d.refclassid
			 AND owned.objid = d.refobjid
			WHERE d.deptype IN ('i', 'a')
		),`

// extensionOwnershipReadable reports whether the catalog can answer what an
// extension owns: the closure reads pg_depend and needs a recursive query.
// These are the two keys the recursive view ordering already reads, so a server
// that orders views flat reads no ownership either.
func extensionOwnershipReadable(caps capability.Capabilities) bool {
	return caps.Has(capability.CatalogRecursiveCTE) && caps.Has(capability.CatalogDependencies)
}

// recursiveKeyword returns the keyword a query needs when it carries the
// recursive ownership CTE.
func recursiveKeyword(ownedCTE string) string {
	if ownedCTE == "" {
		return ""
	}
	return "RECURSIVE "
}

// withoutExtensionOwnedFilters empties the cleanup query's ownership
// placeholders, which is the query a schema-scoped cleanup, or a server that
// cannot read ownership, runs.
func withoutExtensionOwnedFilters(query string) string {
	return strings.NewReplacer(
		"{{EXTENSION_OWNED_CTE}}", "",
		"{{EXTENSION_OWNED_CONSTRAINT_FILTER}}", "",
		"{{EXTENSION_OWNED_POLICY_FILTER}}", "",
		"{{EXTENSION_OWNED_RELATION_FILTER}}", "",
		"{{EXTENSION_OWNED_PROC_FILTER}}", "",
		"{{EXTENSION_OWNED_OPCLASS_FILTER}}", "",
		"{{EXTENSION_OWNED_OPFAMILY_FILTER}}", "",
		"{{EXTENSION_OWNED_OPERATOR_FILTER}}", "",
		"{{EXTENSION_OWNED_TYPE_FILTER}}", "",
		"{{EXTENSION_OWNED_COLLATION_FILTER}}", "",
	).Replace(query)
}

// withExtensionOwnedFilters fills the cleanup query's ownership placeholders:
// the CTE, and one clause per branch that keeps what an extension owns out of
// the plan.
func withExtensionOwnedFilters(query string) string {
	return strings.NewReplacer(
		"{{EXTENSION_OWNED_CTE}}", extensionOwnedCTE,
		"{{EXTENSION_OWNED_CONSTRAINT_FILTER}}", notExtensionOwned("AND", "pg_constraint", "con.oid"),
		// A policy goes with its table, so a kept extension's table keeps its
		// policies.
		"{{EXTENSION_OWNED_POLICY_FILTER}}", notExtensionOwned("WHERE", "pg_class", "c.oid"),
		"{{EXTENSION_OWNED_RELATION_FILTER}}", notExtensionOwned("AND", "pg_class", "c.oid"),
		"{{EXTENSION_OWNED_PROC_FILTER}}", notExtensionOwned("AND", "pg_proc", "p.oid"),
		"{{EXTENSION_OWNED_OPCLASS_FILTER}}", notExtensionOwned("WHERE", "pg_opclass", "opc.oid"),
		"{{EXTENSION_OWNED_OPFAMILY_FILTER}}", notExtensionOwned("WHERE", "pg_opfamily", "opf.oid"),
		"{{EXTENSION_OWNED_OPERATOR_FILTER}}", notExtensionOwned("WHERE", "pg_operator", "o.oid"),
		"{{EXTENSION_OWNED_TYPE_FILTER}}", notExtensionOwned("AND", "pg_type", "t.oid"),
		"{{EXTENSION_OWNED_COLLATION_FILTER}}", notExtensionOwned("WHERE", "pg_collation", "c.oid"),
	).Replace(query)
}

// notExtensionOwned returns the clause that leaves out the rows of
// catalogTable whose oid is in the ownership closure.
func notExtensionOwned(keyword, catalogTable, oid string) string {
	return `
			  ` + keyword + ` NOT EXISTS (
				SELECT 1
				FROM extension_owned owned
				WHERE owned.classid = '` + catalogTable + `'::regclass
				  AND owned.objid = ` + oid + `
			  )`
}

// defaultPrivilegeKind is the cleanup object kind of one grantee's default
// privileges, revoked rather than dropped.
const defaultPrivilegeKind = "default privilege"

// collectDefaultPrivilegeRevokes returns one ALTER DEFAULT PRIVILEGES ...
// REVOKE ALL per grantee of each default privilege set in the managed schemas,
// or nothing on a server whose catalog has no pg_default_acl.
//
// The revokes come from [pgdefaultacl.ReadRevokes], which the plan `schema
// clean` prints reads too, so the plan names the statements this runs. It is a
// query of its own rather than a branch of the cleanup query because the ACL
// is exploded in Go: aclexplode answers no rows on CockroachDB v25.4, so a
// branch built on it revokes nothing there (stokaro/ptah#3802).
//
// On CockroachDB they come from [pgdefaultacl.ReadRevokesFromShow] instead.
// v26.2.7 refuses every read of pg_default_acl once a default names a role that
// needs quoting, so a cleanup that read the relation stopped before dropping
// anything; SHOW DEFAULT PRIVILEGES answers on every line (stokaro/ptah#3816).
//
// A server without the relation is not asked, for the reason the cleanup
// query's optional branches give: a missing relation is a parse failure, and a
// server without it has no default privilege to revoke (stokaro/ptah#1811).
func (w *PostgreSQLWriter) collectDefaultPrivilegeRevokes(
	ctx context.Context,
	tx cleanupConn,
	schemas []string,
	read defaultPrivilegeRevokeReader,
) ([]postgresCleanupObject, error) {
	if !w.caps.Has(capability.CatalogDefaultPrivileges) {
		return nil, nil
	}
	revokes, err := read(ctx, tx, schemas)
	if err != nil {
		return nil, err
	}
	objects := make([]postgresCleanupObject, 0, len(revokes))
	for _, revoke := range revokes {
		objects = append(objects, postgresCleanupObject{
			Kind:      defaultPrivilegeKind,
			Schema:    revoke.Schema,
			Name:      revoke.Name(),
			Statement: revoke.Statement,
		})
	}
	return objects, nil
}

// collectGlobalDefaultPrivilegeResets returns the statements that return every
// global default privilege of the database to the built-in one, or nothing on a
// server whose catalog has no pg_default_acl.
//
// A global default is what ALTER DEFAULT PRIVILEGES sets without IN SCHEMA. It
// applies in every schema and belongs to the database rather than to a schema,
// so a cleanup that drops schemas leaves it in place, and a dev database a
// replay set one in would carry it into the next run. Only the realm cleanup,
// which owns the whole database, resets it. They run after the revokes. See
// [pgdefaultacl.ReadGlobalResets] for the statements.
func (w *PostgreSQLWriter) collectGlobalDefaultPrivilegeResets(
	ctx context.Context,
	tx cleanupConn,
	read globalDefaultPrivilegeResetReader,
) ([]postgresCleanupObject, error) {
	if !w.caps.Has(capability.CatalogDefaultPrivileges) {
		return nil, nil
	}
	resets, err := read(ctx, tx)
	if err != nil {
		return nil, err
	}
	objects := make([]postgresCleanupObject, 0, len(resets))
	for _, reset := range resets {
		objects = append(objects, postgresCleanupObject{
			Kind:      defaultPrivilegeKind,
			Name:      reset.Name(),
			Statement: reset.Statement,
		})
	}
	return objects, nil
}

// viewOrderingShapeFor picks the shape a server can answer.
//
// It asks TWO questions, because the recursive shape needs two different things
// and they are separate facts about a server. The walk is spelled `WITH
// RECURSIVE`, which CatalogRecursiveCTE reports, and it joins pg_depend, which
// CatalogDependencies reports. Asking only the first conflates them: a server
// with recursive CTEs and no pg_depend would be handed a query naming a
// relation it does not have, and a missing relation is a parse failure that
// costs the whole cleanup rather than the ordering (stokaro/ptah#1811).
//
// No declared preset is that server today -- Spanner reports neither -- so this
// changes no behavior. It states the dependency the query actually has, instead
// of one that happens to coincide with it.
func viewOrderingShapeFor(caps capability.Capabilities) viewOrderingShape {
	if caps.Has(capability.CatalogRecursiveCTE) && caps.Has(capability.CatalogDependencies) {
		return recursiveViewOrdering
	}
	return flatViewOrdering
}

// flatViewDependencies stands in for the walk, keeping the CTE present and
// type-correct so everything downstream joins against it unchanged while
// pg_rewrite stays out of the query entirely.
const flatViewDependencies = `SELECT c.oid AS dependent_oid, c.oid AS referenced_oid
			FROM pg_class c
			WHERE false`

// realViewDependencies is the pg_rewrite walk that pairs a view with the views
// it selects from. It is only substituted where the server has views at all.
const realViewDependencies = `SELECT DISTINCT
				dependent.oid AS dependent_oid,
				referenced.oid AS referenced_oid
			FROM pg_rewrite rewrite
			JOIN managed_views dependent ON dependent.oid = rewrite.ev_class
			JOIN pg_depend dependency
				ON dependency.classid = 'pg_rewrite'::regclass
			   AND dependency.objid = rewrite.oid
			   AND dependency.refclassid = 'pg_class'::regclass
			JOIN managed_views referenced ON referenced.oid = dependency.refobjid
			WHERE dependent.oid <> referenced.oid`

// A view has a dependency per column and may reach the same view by many
// paths. Keep one edge per pair above and one row per view and depth here.
const viewDepthRecursion = `UNION
			SELECT dependency.dependent_oid, depth.depth + 1
			FROM view_depths depth
			JOIN view_dependencies dependency
				ON dependency.referenced_oid = depth.oid`

// Only an aggregate spells an empty argument list as (*).
const cleanupRoutineArguments = `CASE WHEN p.prokind = 'a' AND p.pronargs = 0 THEN '*'
					   ELSE pg_get_function_identity_arguments(p.oid) END`

// cleanupDropExpressions are the server-side statement builders, one per
// branch of cleanup_objects, in the order the branches appear.
//
// They are templated out of the query rather than written inline so the same
// query can be built without them. Every one is a format() call, and format is
// exactly what a server emulating PostgreSQL's catalog need not have: measured
// on the Cloud Spanner emulator through PGAdapter 0.55.2, the cleanup query
// answers `Postgres function format(text, text) is not supported` and dies
// before a row is read (stokaro/ptah#1811).
var cleanupDropExpressions = []string{
	`format('DROP EXTENSION IF EXISTS %I RESTRICT', e.extname)`,
	`format(
					'ALTER TABLE %I.%I DROP CONSTRAINT IF EXISTS %I RESTRICT',
					n.nspname,
					c.relname,
					con.conname
				)`,
	`format('DROP POLICY IF EXISTS %I ON %I.%I', pol.polname, n.nspname, c.relname)`,
	`format(
					CASE c.relkind
						WHEN 'v' THEN 'DROP VIEW IF EXISTS %I.%I RESTRICT'
						WHEN 'm' THEN 'DROP MATERIALIZED VIEW IF EXISTS %I.%I RESTRICT'
						WHEN 'i' THEN 'DROP INDEX IF EXISTS %I.%I RESTRICT'
						WHEN 'f' THEN 'DROP FOREIGN TABLE IF EXISTS %I.%I RESTRICT'
						WHEN 'S' THEN 'DROP SEQUENCE IF EXISTS %I.%I RESTRICT'
						ELSE 'DROP TABLE IF EXISTS %I.%I RESTRICT'
					END,
					n.nspname,
					c.relname
				)`,
	`format(
					'DROP %s IF EXISTS %I.%I(%s) RESTRICT',
					CASE p.prokind
						WHEN 'p' THEN 'PROCEDURE'
						WHEN 'a' THEN 'AGGREGATE'
						ELSE 'FUNCTION'
					END,
					n.nspname,
					p.proname,
					` + cleanupRoutineArguments + `
				)`,
	`format('DROP OPERATOR CLASS IF EXISTS %I.%I USING %I RESTRICT', n.nspname, opc.opcname, am.amname)`,
	`format('DROP OPERATOR FAMILY IF EXISTS %I.%I USING %I RESTRICT', n.nspname, opf.opfname, am.amname)`,
	`format(
					'DROP OPERATOR IF EXISTS %I.%s(%s, %s) RESTRICT',
					n.nspname,
					o.oprname,
					CASE WHEN o.oprleft = 0 THEN 'NONE' ELSE format_type(o.oprleft, NULL) END,
					CASE WHEN o.oprright = 0 THEN 'NONE' ELSE format_type(o.oprright, NULL) END
				)`,
	`format('DROP TYPE IF EXISTS %I.%I RESTRICT', n.nspname, t.typname)`,
	`format(
					'DROP COLLATION IF EXISTS %I.%I RESTRICT',
					n.nspname,
					c.collname
				)`,
}

// cleanupDropVerbs maps the object_kind the query already reports onto the DROP
// keyword for it.
//
// The kinds are not invented here: the relation branch of cleanup_objects
// already resolves relkind into exactly these words, so the mapping is one to
// one with what the server answers rather than a second opinion about it.
var cleanupDropVerbs = map[string]string{
	"table":             "TABLE",
	"index":             "INDEX",
	"view":              "VIEW",
	"materialized view": "MATERIALIZED VIEW",
	"foreign table":     "FOREIGN TABLE",
	"sequence":          "SEQUENCE",
	"type":              "TYPE",
	"collation":         "COLLATION",
}

// constraintDropGuard is the IF EXISTS a constraint drop carries, or nothing on
// a target that refuses the guard inside ALTER.
//
// The other kinds here keep theirs unconditionally, and the asymmetry is the
// engine's rather than this function's: measured on the Cloud Spanner emulator
// behind PGAdapter 0.55.2, `DROP TABLE IF EXISTS` is accepted while
// `ALTER TABLE ... DROP CONSTRAINT IF EXISTS ... RESTRICT` answers
// `<IF [NOT] EXISTS> is not supported in <ALTER> statement operations`
// (SQLSTATE P0001). The same statement without the guard is accepted.
//
// Dropping unguarded is safe here because the cleanup enumerates the
// constraints it drops from the catalog a moment earlier, so the object exists.
// The guard was protecting against a race this path does not have
// (stokaro/ptah#1811).
func constraintDropGuard(caps capability.Capabilities) string {
	if caps.Has(capability.DropConstraintIfExists) {
		return "IF EXISTS "
	}
	return ""
}

// buildCleanupStatement assembles the DROP a server without format() could not
// assemble for itself.
//
// Identifiers go through sqlident.Quote rather than being concatenated: %I is
// doing real work in the query this replaces, and a relation named `a"b` is
// what it protects against.
//
// An unknown kind is an error rather than a skip. A skipped DROP is a cleanup
// that reports success and leaves the object behind, which is the failure this
// whole path exists to avoid. On the one server that reaches this code the
// unknown branch is unreachable: its preset reports no extensions and no user
// functions, and pg_proc, pg_extension and pg_sequence answer zero rows
// (stokaro/ptah#1811).
func buildCleanupStatement(object postgresCleanupObject, caps capability.Capabilities) (string, error) {
	name := sqlident.Quote(platform.Postgres, object.Schema) + "." + sqlident.Quote(platform.Postgres, object.Name)
	if object.Kind == "extension" {
		// An extension is database-scoped: DROP EXTENSION takes a bare name,
		// and qualifying it with the schema it happens to live in is a syntax
		// error rather than a stricter statement.
		return "DROP EXTENSION IF EXISTS " + sqlident.Quote(platform.Postgres, object.Name) + " RESTRICT", nil
	}
	if object.Kind == "policy" {
		// Nothing depends on a policy, so its drop takes no RESTRICT.
		if object.Qualifier == "" {
			return "", fmt.Errorf("cleanup: policy %q names no table to drop it from", object.Name)
		}
		return "DROP POLICY IF EXISTS " + sqlident.Quote(platform.Postgres, object.Name) + " ON " +
			sqlident.Quote(platform.Postgres, object.Schema) + "." + sqlident.Quote(platform.Postgres, object.Qualifier), nil
	}
	if object.Kind == "default" {
		if object.Qualifier == "" {
			return "", fmt.Errorf("cleanup: column %q names no table to drop its default from", object.Name)
		}
		return "ALTER TABLE " + sqlident.QualifiedIdent(platform.Postgres, object.Schema, object.Qualifier) + " ALTER COLUMN " + sqlident.Quote(platform.Postgres, object.Name) + " DROP DEFAULT", nil
	}
	if object.Kind == "constraint" {
		if object.Qualifier == "" {
			return "", fmt.Errorf("cleanup: constraint %q names no table to drop it from", object.Name)
		}
		table := sqlident.Quote(platform.Postgres, object.Schema) + "." +
			sqlident.Quote(platform.Postgres, object.Qualifier)
		return "ALTER TABLE " + table + " DROP CONSTRAINT " + constraintDropGuard(caps) +
			sqlident.Quote(platform.Postgres, object.Name) + " RESTRICT", nil
	}
	verb, known := cleanupDropVerbs[object.Kind]
	if !known {
		return "", fmt.Errorf(
			"cleanup: no DROP statement is known for %s %q, and skipping it would report a clean database that is not",
			object.Kind, object.Name)
	}
	return "DROP " + verb + " IF EXISTS " + name + " RESTRICT", nil
}

// applyCleanupDropExpressions fills the branch placeholders.
//
// With format available the server assembles each statement, which is what
// every PostgreSQL-family engine has always done. Without it the column comes
// back NULL and [buildCleanupStatement] assembles the same statement in Go from
// the parts the query still selects.
func applyCleanupDropExpressions(query string, assembly dropAssembly) string {
	for i, expr := range cleanupDropExpressions {
		replacement := expr
		if assembly == assembleDropsInGo {
			replacement = "NULL::text"
		}
		query = strings.ReplaceAll(query, fmt.Sprintf("{{DROP_EXPR_%d}}", i+1), replacement)
	}
	return query
}

// cleanupBranchKeys names, per optional UNION branch of the cleanup query, the
// capabilities a server needs before the branch is worth asking.
//
// Dropping a branch is not an optimization. Cloud Spanner's PostgreSQL
// interface answers the full query with `Number of joins exceeds the maximum
// allowed limit of 20`, because its emulation expands every catalog reference
// into joins of its own, so a query that asks about six catalogs cannot run
// there at all. Measured on the emulator through PGAdapter 0.55.2
// (stokaro/ptah#1811).
//
// It is also safe rather than merely necessary: a server whose preset reports
// no extensions has no extensions to drop, so the branch removes nothing it
// would have removed. Spanner reports false for every key below and true only
// for views, which is why the two branches that stay are the ones that can
// return rows.
// The extension and collation branches are not gated, because neither has a
// key. The registry has no capability for extensions or collations, so gating those
// on a name that does not exist would read false for EVERY dialect and delete
// the branch on real PostgreSQL too -- which is what this nearly did. The
// policy branch reads pg_policy under the key the reader reads it under.
var cleanupBranchKeys = map[string][]capability.Capability{
	"POLICY":  {capability.RowLevelSecurity},
	"ROUTINE": {capability.Functions, capability.Procedures},
	// An operator, and the operator classes and families that group
	// operators, call user functions, so a server without them has none to
	// drop.
	"OPERATOR": {capability.Functions},
	"USERTYPE": {capability.DomainTypes, capability.CompositeTypes, capability.RangeTypes},
}

// applyCleanupBranches keeps the optional branches a server can answer and
// removes the rest, along with the UNION ALL that joined them.
func applyCleanupBranches(query string, caps capability.Capabilities) string {
	for _, name := range []string{"EXTENSION", "COLLATION"} {
		query = strings.ReplaceAll(query, "{{BRANCH_"+name+"_BEGIN}}", "")
		query = strings.ReplaceAll(query, "{{BRANCH_"+name+"_END}}", "")
	}
	for name, keys := range cleanupBranchKeys {
		begin, end := "{{BRANCH_"+name+"_BEGIN}}", "{{BRANCH_"+name+"_END}}"
		if anyCapability(caps, keys) {
			query = strings.ReplaceAll(query, begin, "")
			query = strings.ReplaceAll(query, end, "")
			continue
		}
		query = removeCleanupBranch(query, begin, end)
	}
	return query
}

func anyCapability(caps capability.Capabilities, keys []capability.Capability) bool {
	return slices.ContainsFunc(keys, caps.Has)
}

// removeCleanupBranch cuts one marked branch out, taking the UNION ALL on
// whichever side keeps the remaining branches joined.
func removeCleanupBranch(query, begin, end string) string {
	i, j := strings.Index(query, begin), strings.Index(query, end)
	if i < 0 || j < 0 {
		return query
	}
	before, after := query[:i], query[j+len(end):]
	if trimmed, cut := strings.CutSuffix(strings.TrimRight(before, " \t\n"), "UNION ALL"); cut {
		return trimmed + after
	}
	if trimmed, cut := strings.CutPrefix(strings.TrimLeft(after, " \t\n"), "UNION ALL"); cut {
		return before + trimmed
	}
	return before + after
}

// dropAssembly names which side builds the DROP statements.
type dropAssembly int

const (
	// assembleDropsOnServer lets format() do it, as every PostgreSQL-family
	// engine has always done.
	assembleDropsOnServer dropAssembly = iota
	// assembleDropsInGo is for a server whose catalog emulation has no
	// format(); the query returns the parts and buildCleanupStatement joins
	// them.
	assembleDropsInGo
)

// dropAssemblyFor picks the side that can do the work.
func dropAssemblyFor(caps capability.Capabilities) dropAssembly {
	if caps.Has(capability.PostgresCatalogFunctions) {
		return assembleDropsOnServer
	}
	return assembleDropsInGo
}

// applyViewOrderingShape fills the three placeholders that decide whether the
// cleanup query orders nested views recursively.
//
// The recursion exists only to drop a view after the views it selects from. A
// server with no views has nothing to order, and asking for the recursion there
// is not free: Cloud Spanner's PostgreSQL interface rewrites a catalog
// reference by prepending its own `WITH pg_class AS (...)`, which produces two
// WITH clauses and a syntax error when the query already opened with `WITH
// RECURSIVE`. Measured on the pinned emulator, `WITH RECURSIVE m AS (SELECT
// relname FROM pg_class) ...` fails while the same query without RECURSIVE
// succeeds (#1811).
//
// The stubs keep the CTEs present and type-correct so everything downstream
// joins against them unchanged, and keep pg_rewrite and pg_depend out of the
// query entirely on a server that has no views to describe.
func applyViewOrderingShape(query string, shape viewOrderingShape) string {
	if shape == flatViewOrdering {
		query = strings.ReplaceAll(query, "{{RECURSIVE}}", "")
		query = strings.ReplaceAll(query, "{{VIEW_DEPENDENCIES}}", flatViewDependencies)
		return strings.ReplaceAll(query, "{{VIEW_DEPTH_RECURSION}}", "")
	}
	recursive := "RECURSIVE"
	query = strings.ReplaceAll(query, "{{RECURSIVE}}", recursive)
	query = strings.ReplaceAll(query, "{{VIEW_DEPENDENCIES}}", realViewDependencies)
	return strings.ReplaceAll(query, "{{VIEW_DEPTH_RECURSION}}", viewDepthRecursion)
}

func (w *PostgreSQLWriter) lockManagedRelations(
	ctx context.Context,
	tx cleanupConn,
	objects []postgresCleanupObject,
) error {
	relations := make([]string, 0, len(objects))
	for _, object := range objects {
		// PostgreSQL rejects LOCK TABLE on foreign tables. DROP FOREIGN TABLE takes its own lock.
		if object.Kind == "table" {
			relations = append(relations, quoteIdent(object.Schema)+"."+quoteIdent(object.Name))
		}
	}
	if len(relations) == 0 {
		return nil
	}

	// Identifiers come from the catalog snapshot and are quoted individually;
	// LOCK TABLE does not support identifier bind parameters.
	// #nosec G202 -- LOCK TABLE cannot bind the individually quoted catalog identifiers.
	statement := "LOCK TABLE " + strings.Join(relations, ", ") + " IN ACCESS EXCLUSIVE MODE"
	if _, err := tx.ExecContext(ctx, statement); err != nil {
		return fmt.Errorf("failed to lock managed relations before cleanup: %w", err)
	}
	return nil
}

func (w *PostgreSQLWriter) rejectCrossSchemaPartitionEdges(ctx context.Context, tx cleanupConn) error {
	var parentSchema string
	var parentName string
	var childSchema string
	var childName string
	err := tx.QueryRowContext(ctx, `
		SELECT
			parent_namespace.nspname,
			parent.relname,
			child_namespace.nspname,
			child.relname
		FROM pg_inherits inheritance
		JOIN pg_class parent ON parent.oid = inheritance.inhparent
		JOIN pg_namespace parent_namespace ON parent_namespace.oid = parent.relnamespace
		JOIN pg_class child ON child.oid = inheritance.inhrelid
		JOIN pg_namespace child_namespace ON child_namespace.oid = child.relnamespace
		WHERE child.relispartition
		  AND (
			(parent_namespace.nspname = $1 AND child_namespace.nspname <> $1)
			OR (child_namespace.nspname = $1 AND parent_namespace.nspname <> $1)
		  )
		ORDER BY parent_namespace.nspname, parent.relname, child_namespace.nspname, child.relname
		LIMIT 1
	`, w.schema).Scan(&parentSchema, &parentName, &childSchema, &childName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to inspect partition relationships: %w", err)
	}

	return fmt.Errorf(
		"refusing to clean schema %q: partition %q.%q is attached to "+
			"partitioned table %q.%q across the schema boundary",
		w.schema,
		childSchema,
		childName,
		parentSchema,
		parentName,
	)
}

// tryDropCleanupObject drops one object inside a savepoint, so a refused drop
// rolls back to where it started and the transaction goes on.
//
// The savepoint, the drop and the release travel in one round trip, and a
// refused drop costs one more for the rollback. A statement sent without
// arguments takes the simple query protocol, which carries several statements
// in one message and stops at the first that fails. The cleanup sends one drop
// per object in the realm, so round trips are what it costs over a slow link:
// measured on a schema of 697 objects over a 21 ms link, the realm cleanup took
// 52 s with the three statements sent apart and 28 s with them together.
func tryDropCleanupObject(
	ctx context.Context,
	tx *sql.Tx,
	object postgresCleanupObject,
) (dropErr, controlErr error) {
	dropErr, controlErr = execInSavepoint(ctx, tx, object.Statement)
	if dropErr != nil {
		dropErr = fmt.Errorf("SQL execution failed: %w\nSQL: %s", dropErr, object.Statement)
	}
	return dropErr, controlErr
}

// execInSavepoint runs statement, which the cleanup assembled from the catalog,
// between a savepoint and its release, in one round trip. A refused statement
// is statementErr and rolls back to the savepoint, so the transaction goes on
// unless controlErr reports that the rollback failed.
func execInSavepoint(ctx context.Context, tx *sql.Tx, statement string) (statementErr, controlErr error) {
	const savepoint = "ptah_cleanup_object"

	// #nosec G202 -- statement is a DROP or a restore the catalog queries assembled from quoted identifiers and definitions, and the savepoint name is a constant.
	attempt := "SAVEPOINT " + savepoint + ";\n" + statement + ";\nRELEASE SAVEPOINT " + savepoint
	if _, err := tx.ExecContext(ctx, attempt); err != nil {
		if _, rollbackErr := tx.ExecContext(ctx,
			"ROLLBACK TO SAVEPOINT "+savepoint+";\nRELEASE SAVEPOINT "+savepoint,
		); rollbackErr != nil {
			controlErr = fmt.Errorf("failed to roll back cleanup savepoint: %w", rollbackErr)
		}
		return err, controlErr
	}
	return nil, nil
}

func dropCleanupObjectsOnce(
	ctx context.Context,
	tx cleanupConn,
	objects []postgresCleanupObject,
) error {
	for _, object := range objects {
		if _, err := tx.ExecContext(ctx, object.Statement); err != nil {
			return fmt.Errorf(
				"failed to drop %s %s: SQL execution failed: %w\nSQL: %s",
				object.Kind,
				object.Name,
				err,
				object.Statement,
			)
		}
	}
	return nil
}

func dropCleanupObjects(
	ctx context.Context,
	tx *sql.Tx,
	objects []postgresCleanupObject,
) error {
	// RESTRICT remains the final authority for every drop. Savepoints let a
	// later internal dependent disappear before its dependency is retried,
	// while an external or unknown dependency eventually stops all progress
	// and causes the outer transaction to roll back.
	return retryCleanupObjects(ctx, objects, func(object postgresCleanupObject) (dropErr, controlErr error) {
		return tryDropCleanupObject(ctx, tx, object)
	})
}

// dropCleanupObjectsRetrying is [dropCleanupObjects] for a server that refuses
// DDL inside a transaction.
//
// The savepoint is what did not survive the transaction, not the retry.
// [PostgreSQLWriter.dropSchemaObjectsWithoutTransaction] dropped both together
// because the loop was written around one, and outside a transaction there is
// nothing for a savepoint to protect: a refused statement leaves no poisoned
// state to roll back to, so the next object is simply attempted.
//
// Losing the retry there had a cost, and it is the one this function exists to
// pay back. A single ordered pass has to get dependency order right the first
// time, and on the Cloud Spanner emulator through PGAdapter 0.55.2 it cannot:
// `DROP TABLE` answers `Cannot drop table dfp with indices: dfp_uq`
// (SQLSTATE 0A000), so a table has to be attempted again after its index is
// gone (stokaro/ptah#1901).
//
// Each drop the server accepts stays committed, so the error that ends the
// cleanup names every drop that ran before it. indexTables names the table of
// each index the cleanup lists, where the caller read it: an index whose table
// the cleanup has dropped went with that table, so its drop, which IF EXISTS
// would accept and which would drop nothing, is not sent and not named.
func dropCleanupObjectsRetrying(
	ctx context.Context,
	conn cleanupConn,
	objects []postgresCleanupObject,
	indexTables map[cleanupKey]cleanupKey,
) error {
	var dropped []postgresCleanupObject
	droppedTables := make(map[cleanupKey]bool)
	err := retryCleanupObjects(ctx, objects, func(object postgresCleanupObject) (dropErr, controlErr error) {
		key := cleanupKey{relationFamily, object.Schema, object.Name}
		if table, ok := indexTables[key]; ok && object.Kind == "index" && droppedTables[table] {
			return nil, nil
		}
		if _, err := conn.ExecContext(ctx, object.Statement); err != nil {
			return fmt.Errorf("SQL execution failed: %w\nSQL: %s", err, object.Statement), nil
		}
		dropped = append(dropped, object)
		if object.Kind == "table" && object.Qualifier == "" {
			droppedTables[key] = true
		}
		return nil, nil
	})
	if err != nil {
		return errors.Join(err, fmt.Errorf(
			"the server commits each drop as it runs; dropped before the failure: %s",
			droppedCleanupObjects(dropped),
		))
	}
	return nil
}

// cleanupIndexTablesQuery asks which table each index of the schemas named
// belongs to.
const cleanupIndexTablesQuery = `
	SELECT n.nspname, i.relname, t.relname
	FROM pg_index x
	JOIN pg_class i ON i.oid = x.indexrelid
	JOIN pg_class t ON t.oid = x.indrelid
	JOIN pg_namespace n ON n.oid = t.relnamespace
	WHERE n.nspname IN (%s)`

// cleanupIndexTables reads, through q, the table of each index among objects,
// keyed and valued as relations. It answers nil when objects list no index.
func cleanupIndexTables(
	ctx context.Context,
	q cleanupConn,
	objects []postgresCleanupObject,
) (map[cleanupKey]cleanupKey, error) {
	var schemas []string
	for _, object := range objects {
		if object.Kind == "index" && !slices.Contains(schemas, object.Schema) {
			schemas = append(schemas, object.Schema)
		}
	}
	if len(schemas) == 0 {
		return nil, nil
	}
	placeholders := make([]string, 0, len(schemas))
	args := make([]any, 0, len(schemas))
	for i, schema := range schemas {
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
		args = append(args, schema)
	}
	rows, err := q.QueryContext(ctx, fmt.Sprintf(cleanupIndexTablesQuery, strings.Join(placeholders, ", ")), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the tables of the cleanup's indexes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	tables := make(map[cleanupKey]cleanupKey)
	for rows.Next() {
		var schema, index, table string
		if err := rows.Scan(&schema, &index, &table); err != nil {
			return nil, fmt.Errorf("failed to read the tables of the cleanup's indexes: %w", err)
		}
		tables[cleanupKey{relationFamily, schema, index}] = cleanupKey{relationFamily, schema, table}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the tables of the cleanup's indexes: %w", err)
	}
	return tables, nil
}

// droppedCleanupObjects names the objects of dropped in the order they were
// dropped, or says that there are none.
func droppedCleanupObjects(dropped []postgresCleanupObject) string {
	if len(dropped) == 0 {
		return "nothing"
	}
	names := make([]string, 0, len(dropped))
	for _, object := range dropped {
		names = append(names, cleanupObjectName(object))
	}
	return strings.Join(names, ", ")
}

// cleanupObjectName spells object for a diagnostic: its kind and its
// schema-qualified name, and the relation a constraint belongs to.
func cleanupObjectName(object postgresCleanupObject) string {
	name := fmt.Sprintf("%s %q.%q", object.Kind, object.Schema, object.Name)
	if object.Qualifier != "" {
		name += fmt.Sprintf(" on %q.%q", object.Schema, object.Qualifier)
	}
	return name
}

// retryCleanupObjects runs attempt over the objects, round after round, for as
// long as a round removes at least one of them.
//
// The stopping rule is progress rather than a count: a round that drops nothing
// cannot be improved on by running it again, and returning the round's first
// failure names an object that genuinely has a dependency this cleanup does not
// own. A round that drops something may have freed a later one, so the rest are
// tried again.
func retryCleanupObjects(
	ctx context.Context,
	objects []postgresCleanupObject,
	attempt func(postgresCleanupObject) (dropErr, controlErr error),
) error {
	pending := objects
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		remaining := make([]postgresCleanupObject, 0, len(pending))
		var firstDropErr error

		for _, object := range pending {
			dropErr, controlErr := attempt(object)
			if controlErr != nil {
				return fmt.Errorf(
					"failed to drop %s %s: %w",
					object.Kind,
					object.Name,
					errors.Join(dropErr, controlErr),
				)
			}
			if dropErr != nil {
				if firstDropErr == nil {
					firstDropErr = fmt.Errorf("failed to drop %s %s: %w", object.Kind, object.Name, dropErr)
				}
				remaining = append(remaining, object)
			}
		}

		if len(remaining) == 0 {
			return nil
		}
		if len(remaining) == len(pending) {
			return firstDropErr
		}
		pending = remaining
	}
	return nil
}

// DropAllTables drops all user objects in the configured database schema.
func (w *PostgreSQLWriter) DropAllTables(ctx context.Context) error {
	return w.dropSchemaObjects(ctx, dbreset.Kept{})
}

// DropAllTablesKeeping is DropAllTables that leaves kept in place.
//
// kept.Extensions stay installed in the schema, together with every object
// they own. An extension the schema holds and the caller did not name is
// refused, as DropAllTables refuses every one: dropping an extension removes
// its members wherever they are, which a cleanup of one schema cannot own. A
// server whose catalog cannot say what an extension owns refuses the named
// ones too.
//
// kept.DefaultPrivileges are returned to what they were, the global ones
// included; see [PostgreSQLWriter.collectDefaultPrivilegeStatements].
// kept.Schemas and kept.SchemaStates are not read: the schemas beside this
// one are left to [PostgreSQLWriter.DropSchemasAddedSince], and the schema
// states to a realm cleanup.
//
// A dev database is the caller, as for [PostgreSQLWriter.DropDatabaseRealmKeeping]:
// an extension it held before the run is its environment, and the pinned
// community binary applies a plan against a dev database that has one.
func (w *PostgreSQLWriter) DropAllTablesKeeping(ctx context.Context, kept dbreset.Kept) error {
	if kept.StartingPoint != nil {
		return w.returnToStartingPoint(ctx, kept)
	}
	return w.dropSchemaObjects(ctx, kept)
}

// DropSchemasAddedSince drops, with everything in them, the user schemas the
// database holds beside the configured one that kept.Schemas does not name.
// It is the second half of the cleanup of a dev database whose URL pins one
// schema, after [PostgreSQLWriter.DropAllTablesKeeping] empties that schema:
// kept.Schemas are the other schemas the claim found, so a schema missing
// from them is one the run created. A rehearsal creates one when the state it
// recreates names an object in another schema, as a policy that calls
// auth.uid() does, and without this drop the next run through the same dev
// database refuses with `schema "auth" already exists`.
//
// An extension installed in such a schema is dropped with it unless
// kept.Extensions names it; the schema did not exist at the claim, so the
// extension is the run's. Every object is dropped with RESTRICT, so one that
// something in a kept schema still depends on refuses the cleanup by name.
func (w *PostgreSQLWriter) DropSchemasAddedSince(ctx context.Context, kept dbreset.Kept) error {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	if !w.caps.Has(capability.DDLInsideTransaction) {
		capabilities, err := inspectCleanupCapabilities(ctx, w.db)
		if err != nil {
			return err
		}
		return w.dropSchemasAddedSince(ctx, w.db, kept, capabilities.withoutTransaction())
	}
	return w.inCleanupSession(ctx, func(tx cleanupConn, capabilities postgresCleanupCapabilities) error {
		return w.dropSchemasAddedSince(ctx, tx, kept, capabilities)
	})
}

// dropSchemasAddedSince is [PostgreSQLWriter.DropSchemasAddedSince] over tx,
// with the capabilities as they apply there.
func (w *PostgreSQLWriter) dropSchemasAddedSince(
	ctx context.Context,
	tx cleanupConn,
	kept dbreset.Kept,
	capabilities postgresCleanupCapabilities,
) error {
	schemas, err := collectCleanupSchemas(ctx, tx, w.systemSchemaDialect(), w.caps)
	if err != nil {
		return err
	}
	added := excludeStrings(excludeString(schemas, w.schema), kept.Schemas)
	if len(added) == 0 {
		return nil
	}
	scope := postgresSchemaCleanupScope(added, keptCleanupExtensions(capabilities.systemExtensions, kept.Extensions))
	objects, err := w.collectAllObjects(ctx, tx, scope, capabilities)
	if err != nil {
		return err
	}
	if err := capabilities.dropObjects(ctx, tx, objects); err != nil {
		return fmt.Errorf("refusing to drop the schemas the run created beside %q: %w", w.schema, err)
	}
	return dropPostgresUserSchemas(ctx, tx, added)
}

// DropDatabaseRealm removes every user schema and recreates the configured
// root schema. CockroachDB's immutable public schema is preserved in place,
// but its user objects are removed and verified like every other realm object.
// It drops every user extension; [PostgreSQLWriter.DropDatabaseRealmKeeping]
// leaves named ones in place.
func (w *PostgreSQLWriter) DropDatabaseRealm(ctx context.Context) error {
	return w.DropDatabaseRealmKeeping(ctx, dbreset.Kept{})
}

// DropDatabaseRealmKeeping is DropDatabaseRealm that leaves kept in place.
//
// kept.Extensions stay installed, together with every object they own: their
// schemas, their member tables and routines, and what those carry, such as a
// member table's indexes. The check that the cleanup finished accepts exactly
// those. A dev database is the caller: the extensions it held before a replay
// are its environment rather than the replay's state. Dropped, they took with
// them a type a migration used without creating it, and TimescaleDB, created
// again in the same session by the replay's first migration, answered `schema
// "_timescaledb_functions" does not exist` (stokaro/ptah#3542).
//
// kept.Schemas are left as they are: neither they nor anything in them is
// dropped, and the check that the cleanup finished does not look at them. The
// configured root schema is emptied whatever the list says; "public" is kept
// when the list names it and the root is another schema. A dev database whose
// URL pins one schema is the caller. The clean check judges that schema alone,
// and the pinned community binary leaves the other schemas of the database as
// they were, tables included; a cleanup of the whole realm dropped them.
//
// kept.DefaultPrivileges are returned to what they were; see
// [PostgreSQLWriter.collectDefaultPrivilegeStatements]. A root schema holding
// one is emptied in place rather than dropped and recreated, since recreating
// it would drop every default set in it, and setting them again needs the
// rights of each grantor.
//
// kept.SchemaStates are what the root schema and "public" held at the claim.
// A schema the cleanup drops is created again with its state, and one it
// empties in place is returned to it, so what a run changed on the schema
// itself -- its owner, a privilege, its comment -- does not reach the next
// run. A schema the claim recorded nothing for is created again as it was
// when the cleanup started. A kept schema the connecting role does not own,
// which it may not drop, is emptied in place and checked against its state
// rather than set to it; see [schemasNotDroppable] for that case and the one
// the cleanup refuses.
//
// kept.Server says whose server the database is on. A cleanup on a
// [dbreset.NamedServer], the zero value, refuses the server's default user
// database; one on a [dbreset.OwnedServer] cleans it too. A template or a
// system database is refused on either.
func (w *PostgreSQLWriter) DropDatabaseRealmKeeping(ctx context.Context, kept dbreset.Kept) error {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	if pgsystemschema.IsPostgresFamilySystemSchema(w.systemSchemaDialect(), w.schema) {
		return fmt.Errorf(
			"refusing to clean PostgreSQL database realm with system root schema %q",
			w.schema,
		)
	}
	if kept.StartingPoint != nil {
		return w.returnToStartingPoint(ctx, kept)
	}
	return w.dropDatabaseRealm(ctx, kept)
}

// SchemaStates reads the owner, access list and comment of the schemas a
// realm cleanup keeps: the configured root schema and "public", whichever of
// them exist. A dev database's claim records them, and every cleanup of the
// run returns the schemas to them; see [dbreset.Kept].
//
// It reads nothing, and answers no states, on a connection without
// [capability.PostgresCatalogFunctions], whose catalog has PostgreSQL's shape
// but not its functions. The Spanner emulator behind PGAdapter 0.56.1 answers
// pg_get_userbyid with SQLSTATE 42883, so without this check the claim fails
// there on a dev database it takes on every other engine.
func (w *PostgreSQLWriter) SchemaStates(ctx context.Context) ([]dbreset.SchemaState, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	if !w.caps.Has(capability.PostgresCatalogFunctions) {
		return nil, nil
	}
	var states []dbreset.SchemaState
	for _, schema := range slices.Compact([]string{w.schema, "public"}) {
		metadata, err := capturePostgresSchemaMetadata(ctx, w.db, schema)
		if err != nil {
			return nil, err
		}
		if metadata.exists {
			states = append(states, metadata.state)
		}
	}
	return states, nil
}

// DefaultPrivilegeBaseline reads the default privileges scope names, for a
// reset that keeps them to return them to: the rows set IN SCHEMA one of
// scope.Schemas, and with scope.Global the global ones.
//
// It keeps nothing, and answers the zero value, on a server with no
// pg_default_acl and on CockroachDB, whose catalog cannot be read back that way
// (see [postgresCleanupCapabilities.keepsDefaultPrivileges]). [ResetObjects]
// then lists those default privileges as a reset takes them away, so a dev
// database holding one is refused before it is reset.
func (w *PostgreSQLWriter) DefaultPrivilegeBaseline(
	ctx context.Context,
	scope dbreset.DefaultPrivilegeScope,
) (dbreset.DefaultPrivileges, error) {
	if w.db == nil {
		return dbreset.DefaultPrivileges{}, fmt.Errorf("no database connection")
	}
	if scope.IsZero() || !w.caps.Has(capability.CatalogDefaultPrivileges) {
		return dbreset.DefaultPrivileges{}, nil
	}
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return dbreset.DefaultPrivileges{}, err
	}
	if !capabilities.keepsDefaultPrivileges() {
		return dbreset.DefaultPrivileges{}, nil
	}
	rows, err := readDefaultPrivilegeRows(ctx, w.db, scope)
	if err != nil {
		return dbreset.DefaultPrivileges{}, fmt.Errorf("read the dev database's default privileges: %w", err)
	}
	return dbreset.DefaultPrivileges{Scope: scope, Rows: rows}, nil
}

// readDefaultPrivilegeRows reads the pg_default_acl rows scope names: those
// set in its schemas, and the global ones when it says so.
func readDefaultPrivilegeRows(
	ctx context.Context,
	q pgdefaultacl.Querier,
	scope dbreset.DefaultPrivilegeScope,
) ([]pgdefaultacl.Row, error) {
	rows, err := pgdefaultacl.ReadRows(ctx, q, scope.Schemas)
	if err != nil || !scope.Global {
		return rows, err
	}
	global, err := pgdefaultacl.ReadGlobalRows(ctx, q)
	if err != nil {
		return nil, err
	}
	return append(global, rows...), nil
}

// ResetObjects lists what a reset of schemas drops, keeping keptExtensions and
// everything they own: tables, views, sequences, routines, types, collations
// and foreign tables, the default privileges it revokes, and the global
// default privileges the realm cleanup returns to the built-in ones, sorted by
// schema, name and kind. The default privileges scope.KeptDefaultPrivileges
// names are not listed where this server can keep them: a reset returns them
// to what they are now, which takes nothing away. A constraint, an index or
// a row-security policy is left out, since it is dropped with the relation it
// belongs to, which is listed. Where the realm cleanup removes large objects, which is PostgreSQL
// itself, the lowest one is listed last, whatever the schemas: a replay of a
// dev database whose URL pins one schema still resets the realm, and removes
// them.
//
// The list is the reset's own, read without dropping anything, so a caller
// that refuses a database holding one of them refuses exactly what the reset
// would remove. An object the reset does not list, such as a text search
// configuration, is not dropped: the realm cleanup then fails to drop its
// schema, and its error names the object, in the server's words.
func (w *PostgreSQLWriter) ResetObjects(ctx context.Context, scope dbreset.Scope) ([]dbreset.Object, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return nil, err
	}
	// The default privileges the claim keeps are its baseline, read now, so
	// the reset returns them to what they already are and lists none of them.
	kept, err := w.DefaultPrivilegeBaseline(ctx, scope.KeptDefaultPrivileges)
	if err != nil {
		return nil, err
	}
	cleanupScope := postgresSchemaCleanupScope(scope.Schemas, scope.KeptExtensions)
	cleanupScope.keptDefaultPrivileges = kept
	collected, err := w.collectAllObjects(ctx, w.db, cleanupScope, capabilities)
	if err != nil {
		return nil, err
	}
	// The global default privileges go with the realm cleanup, whatever the
	// schemas: they belong to the database rather than to a schema, and a
	// replay of a dev database whose URL pins one schema still resets them.
	// Kept ones are returned to what they were instead, which they are.
	if !kept.Scope.Global {
		resets, err := w.collectGlobalDefaultPrivilegeResets(ctx, w.db, capabilities.globalDefaultPrivilegeResets())
		if err != nil {
			return nil, err
		}
		collected = append(collected, resets...)
	}
	objects := make([]dbreset.Object, 0, len(collected))
	for _, object := range collected {
		if object.Kind == "constraint" || object.Kind == "index" || object.Kind == "policy" {
			continue
		}
		objects = append(objects, dbreset.Object{Kind: object.Kind, Schema: object.Schema, Name: object.Name})
	}
	slices.SortFunc(objects, func(a, b dbreset.Object) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Kind, b.Kind))
	})
	// A global reset is two statements for one grantee, a revoke and a grant
	// back, and lists once.
	objects = slices.Compact(objects)
	// The large objects go in the realm cleanup's transaction. A server that
	// refuses DDL inside one never gets that far, and the Spanner interface,
	// which reports itself as PostgreSQL 14.1, has no pg_largeobject_metadata
	// to read.
	if !capabilities.cleanupLargeObjects || !w.caps.Has(capability.DDLInsideTransaction) {
		return objects, nil
	}
	var oid uint32
	err = w.db.QueryRowContext(ctx, `SELECT oid FROM pg_largeobject_metadata ORDER BY oid LIMIT 1`).Scan(&oid)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return objects, nil
	case err != nil:
		return nil, fmt.Errorf("failed to list PostgreSQL large objects: %w", err)
	}
	return append(objects, dbreset.Object{Kind: "large object", Name: strconv.FormatUint(uint64(oid), 10)}), nil
}

// UserSchemas returns the database's user schemas, sorted: every schema but
// the server's own and those an extension owns. It is the list a realm
// cleanup empties, and what a caller reads to name the schemas it keeps with
// [PostgreSQLWriter.DropDatabaseRealmKeeping].
func (w *PostgreSQLWriter) UserSchemas(ctx context.Context) ([]string, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	return collectCleanupSchemas(ctx, w.db, w.systemSchemaDialect(), w.caps)
}

// InstalledExtensions returns the extensions installed in the database, sorted
// by name. It is what a caller records before a run in order to keep it with
// [PostgreSQLWriter.DropDatabaseRealmKeeping]. A server whose catalog has no
// pg_depend has no extension machinery to report, and returns none.
func (w *PostgreSQLWriter) InstalledExtensions(ctx context.Context) ([]string, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	if !w.caps.Has(capability.CatalogDependencies) {
		return nil, nil
	}
	rows, err := w.db.QueryContext(ctx, "SELECT extname FROM pg_extension ORDER BY extname")
	if err != nil {
		return nil, fmt.Errorf("failed to list PostgreSQL extensions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("failed to scan PostgreSQL extension: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to list PostgreSQL extensions: %w", err)
	}
	return names, nil
}

func rejectProtectedPostgresDatabase(
	ctx context.Context,
	tx cleanupConn,
	protected protectedDatabases,
	server dbreset.Server,
) error {
	var database string
	if err := tx.QueryRowContext(ctx, "SELECT current_database()").Scan(&database); err != nil {
		return fmt.Errorf("failed to inspect current PostgreSQL database for cleanup: %w", err)
	}
	return protected.refusal(database, server)
}

// databaseScopedArtifactsQuery lists the database-scoped objects that dropping
// a schema does not remove, by kind and name, sorted. A realm cleanup drops
// the publications among them that the run created and refuses any other; see
// [settleDatabaseScopedArtifacts]. An object an extension owns
// is not counted, since dropping the extension removes it, and neither is one
// the server made at initdb: an OID below 16384, PostgreSQL's
// FirstNormalObjectId, is assigned only while initdb builds the template, and
// every later object gets one at or above it. YugabyteDB 2026.1 creates the
// foreign server yb_global_views_server that way, with OID 13543, in every
// database, and counted, it refuses every cleanup on that line
// (stokaro/ptah#3693).
//
// User mappings are read through the view pg_user_mappings rather than the
// catalog pg_user_mapping: only a superuser may read the catalog, so a dev
// database claimed by an ordinary role fails the whole query with SQLSTATE
// 42501, while the view shows every mapping to every role and hides only the
// options. For the same reason a subscription is not filtered by OID:
// PostgreSQL 13 grants an ordinary role a fixed list of pg_subscription
// columns that leaves out oid, and initdb creates no subscription for the
// filter to leave out.
const databaseScopedArtifactsQuery = `
		WITH database_scoped_artifacts AS (
			SELECT
				'publication'::text AS object_kind,
				publication.pubname AS object_name
			FROM pg_publication publication
			WHERE publication.oid >= 16384

			UNION ALL
			SELECT
				'subscription',
				subscription.subname
			FROM pg_subscription subscription
			WHERE subscription.subdbid = (
				SELECT database.oid
				FROM pg_database database
				WHERE database.datname = current_database()
			)

			UNION ALL
			SELECT
				'logical replication slot',
				slot.slot_name
			FROM pg_replication_slots slot
			WHERE slot.slot_type = 'logical'
			  AND slot.datoid = (
				SELECT database.oid
				FROM pg_database database
				WHERE database.datname = current_database()
			  )

			UNION ALL
			SELECT
				'event trigger',
				event_trigger.evtname
			FROM pg_event_trigger event_trigger
			WHERE event_trigger.oid >= 16384
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend dependency
				WHERE dependency.classid = 'pg_event_trigger'::regclass
				  AND dependency.objid = event_trigger.oid
				  AND dependency.deptype = 'e'
			)

			UNION ALL
			SELECT
				'foreign-data wrapper',
				wrapper.fdwname
			FROM pg_foreign_data_wrapper wrapper
			WHERE wrapper.oid >= 16384
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend dependency
				WHERE dependency.classid = 'pg_foreign_data_wrapper'::regclass
				  AND dependency.objid = wrapper.oid
				  AND dependency.deptype = 'e'
			)

			UNION ALL
			SELECT
				'foreign server',
				server.srvname
			FROM pg_foreign_server server
			WHERE server.oid >= 16384
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend dependency
				WHERE dependency.classid = 'pg_foreign_server'::regclass
				  AND dependency.objid = server.oid
				  AND dependency.deptype = 'e'
			)

			UNION ALL
			SELECT
				'user mapping',
				format(
					'%s@%s',
					COALESCE(role.rolname, 'PUBLIC'),
					mapping.srvname
				)
			FROM pg_user_mappings mapping
			LEFT JOIN pg_roles role ON role.oid = mapping.umuser
			WHERE mapping.umid >= 16384
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend dependency
				WHERE dependency.classid = 'pg_user_mapping'::regclass
				  AND dependency.objid = mapping.umid
				  AND dependency.deptype = 'e'
			)
		)
		SELECT object_kind, object_name
		FROM database_scoped_artifacts
		ORDER BY object_kind, object_name
	`

// DatabaseScopedArtifacts lists the database-scoped objects the database
// holds that a realm cleanup cannot remove: an event trigger, a publication, a
// subscription, a logical replication slot, a foreign-data wrapper, a foreign
// server or a user mapping, none of them an extension's, by kind and name. A
// dev database's claim records them, and its realm cleanups leave them alone;
// see [dbreset.Kept]. A server whose cleanup does not look for them answers
// none.
func (w *PostgreSQLWriter) DatabaseScopedArtifacts(ctx context.Context) ([]dbreset.Object, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return nil, err
	}
	if !w.readsDatabaseArtifacts(capabilities) {
		return nil, nil
	}
	return readDatabaseScopedArtifacts(ctx, w.db)
}

// ReadsDatabaseScopedArtifacts reports whether the server answers the query
// [PostgreSQLWriter.DatabaseScopedArtifacts] runs. Where it does not, the list
// is empty however many publications the database holds, and no cleanup reads
// them; see [PostgreSQLWriter.readsDatabaseArtifacts].
func (w *PostgreSQLWriter) ReadsDatabaseScopedArtifacts(ctx context.Context) (bool, error) {
	if w.db == nil {
		return false, fmt.Errorf("no database connection")
	}
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return false, err
	}
	return w.readsDatabaseArtifacts(capabilities), nil
}

// readsDatabaseArtifacts reports whether the server answers
// [databaseScopedArtifactsQuery]. The version string alone cannot say: Cloud
// Spanner's PostgreSQL interface reports `PostgreSQL 14.1` and has neither
// pg_publication nor pg_depend, which the query joins, so a claim on it failed
// with `relation "pg_publication" does not exist`. Its capability set is the
// one that knows, as it does for the cleanup query's other catalog joins.
func (w *PostgreSQLWriter) readsDatabaseArtifacts(capabilities postgresCleanupCapabilities) bool {
	return capabilities.inspectDatabaseArtifacts && w.caps.Has(capability.CatalogDependencies)
}

// readDatabaseScopedArtifacts runs [databaseScopedArtifactsQuery].
func readDatabaseScopedArtifacts(ctx context.Context, q cleanupConn) ([]dbreset.Object, error) {
	rows, err := q.QueryContext(ctx, databaseScopedArtifactsQuery)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect PostgreSQL database-scoped artifacts: %w", err)
	}
	defer rows.Close()
	var artifacts []dbreset.Object
	for rows.Next() {
		var artifact dbreset.Object
		if err := rows.Scan(&artifact.Kind, &artifact.Name); err != nil {
			return nil, fmt.Errorf("failed to scan PostgreSQL database-scoped artifact: %w", err)
		}
		artifacts = append(artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to inspect PostgreSQL database-scoped artifacts: %w", err)
	}
	return artifacts, nil
}

// settleDatabaseScopedArtifacts refuses a realm cleanup while the database
// holds a database-scoped object the cleanup cannot remove and kept does not
// name, and then drops each publication the run created. An object kept names
// was there when the dev database was claimed, so it is the dev database's
// environment rather than the run's: the pinned community binary uses such a
// database and leaves it, and the Supabase image ships six event triggers and
// a publication (stokaro/ptah#4055). One the run created is refused, since the
// cleanup cannot take it away, except a publication, which it can: see
// [dropPublicationsOutside]. A publication is the run's only where the claim
// listed the database's objects; a kept set that recorded none cannot tell
// the run's publication from a Supabase or Debezium one, so every publication
// it does not name is refused. The refusal comes first, so a refused cleanup
// changes nothing.
func settleDatabaseScopedArtifacts(ctx context.Context, tx cleanupConn, kept dbreset.Kept) error {
	artifacts, err := readDatabaseScopedArtifacts(ctx, tx)
	if err != nil {
		return err
	}
	for _, artifact := range artifacts {
		droppable := artifact.Kind == "publication" && kept.ArtifactsRecorded
		if !droppable && !slices.Contains(kept.Artifacts, artifact) {
			return fmt.Errorf(
				"refusing to clean PostgreSQL database realm with unsupported database-scoped %s %q",
				artifact.Kind,
				artifact.Name,
			)
		}
	}
	if !kept.ArtifactsRecorded {
		return nil
	}
	return dropPublicationsOutside(ctx, tx, artifacts, kept.Artifacts)
}

// DropPublicationsAddedSince drops each publication the database holds that
// kept does not name. It is the part of a cleanup of the one schema a URL pinned
// that reaches past the schema, as [PostgreSQLWriter.DropSchemasAddedSince]
// is: kept is what the claim found, and a publication missing from it is the
// run's. It drops none where kept recorded no claim, and none on a server
// whose cleanup does not read the database-scoped objects.
func (w *PostgreSQLWriter) DropPublicationsAddedSince(ctx context.Context, kept dbreset.Kept) error {
	if w.dryRun || !kept.ArtifactsRecorded {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return err
	}
	if !w.readsDatabaseArtifacts(capabilities) {
		return nil
	}
	artifacts, err := readDatabaseScopedArtifacts(ctx, w.db)
	if err != nil {
		return err
	}
	return dropPublicationsOutside(ctx, w.db, artifacts, kept.Artifacts)
}

// dropPublicationsOutside drops each publication of artifacts that kept does
// not name. One kept names was there when the dev database was claimed and
// stays, as every other object of the dev database's environment does. Any
// other is the run's: the replay of a desired schema that declares a
// publication creates it, and left in place it fails the next replay's
// CREATE PUBLICATION with `publication "p" already exists`. No object depends
// on a publication, so the drop takes nothing else with it, and a table the
// publication names stays.
//
// The drop says IF EXISTS, as every other drop of a cleanup does. On a server
// whose cleanup runs outside a transaction, an attempt can follow one whose
// DROP PUBLICATION committed though its client saw SQLSTATE 40001, and a read
// that lists the publication before that commit lands would otherwise fail
// the attempt on a publication that is gone. [restorePostgresSchema] meets
// the same shape on CREATE SCHEMA.
func dropPublicationsOutside(ctx context.Context, q cleanupConn, artifacts, kept []dbreset.Object) error {
	for _, artifact := range artifacts {
		if artifact.Kind != "publication" || slices.Contains(kept, artifact) {
			continue
		}
		if _, err := q.ExecContext(ctx, "DROP PUBLICATION IF EXISTS "+quoteIdent(artifact.Name)); err != nil {
			return fmt.Errorf("drop publication %q, which the run created: %w", artifact.Name, err)
		}
	}
	return nil
}

// verifyKeptDatabaseScopedArtifacts refuses a realm cleanup that finds an
// artifact kept names gone. The cleanup does not drop one, so the run did, and
// the cleanup cannot create it again: committed, the next claim would take a
// dev database that lost part of its environment without saying so.
func verifyKeptDatabaseScopedArtifacts(ctx context.Context, tx cleanupConn, kept []dbreset.Object) error {
	if len(kept) == 0 {
		return nil
	}
	artifacts, err := readDatabaseScopedArtifacts(ctx, tx)
	if err != nil {
		return err
	}
	for _, artifact := range kept {
		if !slices.Contains(artifacts, artifact) {
			return fmt.Errorf(
				"PostgreSQL database realm cleanup found the dev database's %s %q gone; "+
					"it was there when the run took the database, and the cleanup cannot create it again",
				artifact.Kind,
				artifact.Name,
			)
		}
	}
	return nil
}

func cleanupPostgresLargeObjects(ctx context.Context, tx cleanupConn) error {
	if _, err := tx.ExecContext(ctx, `
		SELECT lo_unlink(oid)
		FROM pg_largeobject_metadata
		ORDER BY oid
	`); err != nil {
		return fmt.Errorf("failed to remove PostgreSQL large objects: %w", err)
	}
	return nil
}

func verifyPostgresLargeObjects(ctx context.Context, tx cleanupConn) error {
	var oid uint32
	err := tx.QueryRowContext(ctx, `
		SELECT oid
		FROM pg_largeobject_metadata
		ORDER BY oid
		LIMIT 1
	`).Scan(&oid)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to verify PostgreSQL large object cleanup: %w", err)
	}
	return fmt.Errorf("PostgreSQL database realm cleanup left residual large object %d", oid)
}

func (w *PostgreSQLWriter) dropSchemaObjects(ctx context.Context, kept dbreset.Kept) error {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}

	// A server that refuses DDL inside an explicit transaction gets the cleanup
	// run directly on the pool. That trades atomicity away -- a cleanup that
	// fails halfway leaves objects behind -- which is acceptable for the
	// scratch database this drops and is the only way the run can finish at all
	// (#1811). Every other PostgreSQL-family engine keeps the transaction.
	if !w.caps.Has(capability.DDLInsideTransaction) {
		return w.dropSchemaObjectsWithoutTransaction(ctx, kept)
	}
	return w.inCleanupSession(ctx, func(sqlTx cleanupConn, capabilities postgresCleanupCapabilities) error {
		return w.cleanSchemaObjects(ctx, sqlTx, kept, capabilities)
	})
}

// cleanSchemaObjects is [PostgreSQLWriter.dropSchemaObjects] over sqlTx, with
// the capabilities as they apply there.
func (w *PostgreSQLWriter) cleanSchemaObjects(
	ctx context.Context,
	sqlTx cleanupConn,
	kept dbreset.Kept,
	capabilities postgresCleanupCapabilities,
) error {
	// A dev claim inventories the entire database before rehearsal. The
	// cleanup catalog excludes that inventory and drops additions in
	// this schema with RESTRICT, after their dependent tables.
	if !kept.ExtensionsRecorded || !extensionOwnershipReadable(w.caps) {
		if err := w.rejectSchemaScopedExtensions(ctx, sqlTx, kept.Extensions); err != nil {
			return err
		}
	}
	scope := w.schemaCleanupScope(kept)
	objects, err := w.collectAllObjects(ctx, sqlTx, scope, capabilities)
	if err != nil {
		return err
	}
	if capabilities.lockManagedRelations {
		if err := w.lockManagedRelations(ctx, sqlTx, objects); err != nil {
			return err
		}
	}
	if capabilities.inspectPartitionEdges && w.caps.Has(capability.CatalogPartitions) {
		if err := w.rejectCrossSchemaPartitionEdges(ctx, sqlTx); err != nil {
			return err
		}
	}

	dropErr := capabilities.dropObjects(ctx, sqlTx, objects)
	if dropErr != nil {
		return fmt.Errorf("refusing to clean schema %q: %w", w.schema, dropErr)
	}
	return w.verifyKeptDefaultPrivileges(ctx, sqlTx, keptDefaultPrivilegesIn(scope, capabilities))
}

// dropSchemaObjectsWithoutTransaction is dropSchemaObjects for a server that
// refuses DDL inside one.
//
// The SAVEPOINT and the relation lock are dropped with the transaction rather
// than carried into it: both are transaction constructs, and pretending
// otherwise would either error or silently do nothing. What survives is
// RESTRICT, which is the authority on dependency order either way, so an object
// that cannot be dropped still fails loudly instead of being skipped.
//
// The retry survives too. Written around a savepoint it would be given up with
// one, leaving this path a single ordered pass that has to get dependency order
// right the first time -- see [dropCleanupObjectsRetrying] for the server that
// shows it cannot.
func (w *PostgreSQLWriter) dropSchemaObjectsWithoutTransaction(ctx context.Context, kept dbreset.Kept) error {
	capabilities, err := inspectCleanupCapabilities(ctx, w.db)
	if err != nil {
		return err
	}
	capabilities = capabilities.withoutTransaction()
	if err := w.rejectSchemaScopedExtensions(ctx, w.db, kept.Extensions); err != nil {
		return err
	}
	scope := w.schemaCleanupScope(kept)
	objects, err := w.collectAllObjects(ctx, w.db, scope, capabilities)
	if err != nil {
		return err
	}
	if capabilities.inspectPartitionEdges && w.caps.Has(capability.CatalogPartitions) {
		if err := w.rejectCrossSchemaPartitionEdges(ctx, w.db); err != nil {
			return err
		}
	}
	if err := capabilities.dropObjects(ctx, w.db, objects); err != nil {
		return fmt.Errorf("refusing to clean schema %q: %w", w.schema, err)
	}
	return w.verifyKeptDefaultPrivileges(ctx, w.db, keptDefaultPrivilegesIn(scope, capabilities))
}

// schemaCleanupScope is the cleanup of the configured schema, keeping kept's
// extensions and default privileges.
func (w *PostgreSQLWriter) schemaCleanupScope(kept dbreset.Kept) postgresCleanupScope {
	scope := postgresSchemaCleanupScope([]string{w.schema}, kept.Extensions)
	scope.keptDefaultPrivileges = kept.DefaultPrivileges
	return scope
}

func (w *PostgreSQLWriter) dropDatabaseRealm(ctx context.Context, kept dbreset.Kept) error {
	var progress realmCleanupProgress
	return w.inCleanupSession(ctx, func(conn cleanupConn, capabilities postgresCleanupCapabilities) error {
		return w.cleanDatabaseRealm(ctx, conn, kept, &progress, capabilities)
	})
}

// realmCleanupProgress is what the attempts of one realm cleanup carry from
// one to the next. Each attempt reads the catalog afresh, but the catalog a
// later attempt reads is the one an earlier attempt left: a schema it dropped
// and did not bring back is absent, and one it created in part reads as the
// part it got to. So what a schema held when the cleanup began, and whether
// the cleanup dropped "public", come from the attempt that saw them.
type realmCleanupProgress struct {
	// read holds the state of each kept schema the claim recorded nothing for,
	// as the first attempt that found the schema read it.
	read []dbreset.SchemaState
	// publicDropped reports that an attempt set out to drop "public", which is
	// not the root schema. Whether or not its drop ran, the cleanup brings
	// "public" back: a later attempt finds it absent, or finds it and drops it
	// again.
	publicDropped bool
}

// cleanupAttempts bounds the attempts [PostgreSQLWriter.inCleanupSession]
// makes on a server that runs its cleanup outside a transaction, and
// cleanupRetryDelay is the wait before the second, doubled before each one
// after it.
const (
	cleanupAttempts   = 5
	cleanupRetryDelay = 100 * time.Millisecond
)

// inCleanupSession runs clean on one session, with the capabilities the server
// reports: inside a transaction it commits when clean succeeds and rolls back
// otherwise, or, on a server whose cleanup runs outside one
// ([postgresCleanupCapabilities.cleansOutsideTransaction]), on the session
// itself, with the capabilities as they apply there. The session is one of
// the pool's when the writer holds a pool, so that no statement of the
// cleanup lands on another, and the writer's own runner otherwise.
//
// On a server whose cleanup runs outside a transaction, an attempt that fails
// with SQLSTATE 40001, or whose restore finds a schema absent
// ([errRestoredSchemaAbsent]), is made again, up to [cleanupAttempts] in all,
// after a wait that doubles from [cleanupRetryDelay]. Outside a transaction block
// YugabyteDB 2026.1.2 still fails a statement with 40001 (MISMATCHED_SCHEMA)
// when another session changes the catalog under it, a drop as well as a
// catalog read, and its YSQL transaction retries page says the correct way to
// handle 40001 "is with a retry loop with exponential backoff"
// (https://docs.yugabyte.com/stable/develop/learn/transactions/transactions-retries-ysql/).
// A drop is never sent again on its own: each attempt reads the catalog
// afresh and plans only what is left, and what an earlier attempt dropped
// stays dropped, since that server commits each drop as it runs. A server
// that holds its cleanup in a transaction makes one attempt.
func (w *PostgreSQLWriter) inCleanupSession(
	ctx context.Context,
	clean func(conn cleanupConn, capabilities postgresCleanupCapabilities) error,
) error {
	delay := cleanupRetryDelay
	for attempt := 1; ; attempt++ {
		retries, err := w.cleanupAttempt(ctx, clean)
		if err == nil || !retries || !retriesCleanupAttempt(err) {
			return err
		}
		if attempt == cleanupAttempts {
			return fmt.Errorf("%w; the cleanup gave up after %d attempts", err, cleanupAttempts)
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// retriesCleanupAttempt reports whether a cleanup attempt that failed with err
// is made again: err carries SQLSTATE 40001, or [errRestoredSchemaAbsent].
func retriesCleanupAttempt(err error) bool {
	serverErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && serverErr.Code == "40001" || errors.Is(err, errRestoredSchemaAbsent)
}

// cleanupAttempt is one attempt of [PostgreSQLWriter.inCleanupSession]. It
// reports whether the server's cleanup runs outside a transaction, which is
// where a failed attempt may be made again; a server it could not ask reports
// false.
func (w *PostgreSQLWriter) cleanupAttempt(
	ctx context.Context,
	clean func(conn cleanupConn, capabilities postgresCleanupCapabilities) error,
) (retries bool, resultErr error) {
	session := w.db
	if connector, ok := w.db.(sqlrunner.Connector); ok {
		conn, err := connector.Conn(ctx)
		if err != nil {
			return false, fmt.Errorf("failed to open a cleanup session: %w", err)
		}
		defer func() {
			if closeErr := conn.Close(); closeErr != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("failed to close the cleanup session: %w", closeErr))
			}
		}()
		session = sqlrunner.NewConn(ctx, conn)
	}
	capabilities, err := inspectCleanupCapabilities(ctx, session)
	if err != nil {
		return false, err
	}
	if capabilities.cleansOutsideTransaction {
		return true, clean(session, capabilities.withoutTransaction())
	}
	sqlTx, err := session.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer func() {
		finishPostgresCleanupTransaction(sqlTx, &resultErr)
	}()
	if err := clean(sqlTx, capabilities); err != nil {
		return false, err
	}
	if err := sqlTx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit transaction: %w", err)
	}
	return false, nil
}

// cleanDatabaseRealm plans, runs and verifies a realm cleanup over conn.
func (w *PostgreSQLWriter) cleanDatabaseRealm(
	ctx context.Context,
	conn cleanupConn,
	kept dbreset.Kept,
	progress *realmCleanupProgress,
	capabilities postgresCleanupCapabilities,
) error {
	plan, err := w.planDatabaseRealmCleanup(ctx, conn, kept, progress, capabilities)
	if err != nil {
		return err
	}
	preservedSchemas, err := w.executeDatabaseRealmCleanup(ctx, conn, plan, progress)
	if err != nil {
		return err
	}
	if err := verifyCompletedPostgresDatabaseCleanup(
		ctx, conn, preservedSchemas, plan, w.systemSchemaDialect(), w.caps,
	); err != nil {
		return err
	}
	if err := w.verifyKeptDefaultPrivileges(ctx, conn, plan.keptDefaultPrivileges); err != nil {
		return err
	}
	if w.readsDatabaseArtifacts(plan.capabilities) {
		if err := verifyKeptDatabaseScopedArtifacts(ctx, conn, kept.Artifacts); err != nil {
			return err
		}
	}
	return nil
}

func finishPostgresCleanupTransaction(tx *sql.Tx, resultErr *error) {
	rollbackErr := tx.Rollback()
	if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
		*resultErr = errors.Join(*resultErr, fmt.Errorf("failed to roll back transaction: %w", rollbackErr))
	}
}

func (w *PostgreSQLWriter) planDatabaseRealmCleanup(
	ctx context.Context,
	tx cleanupConn,
	kept dbreset.Kept,
	progress *realmCleanupProgress,
	capabilities postgresCleanupCapabilities,
) (postgresDatabaseCleanupPlan, error) {
	keep, untouched := kept.Extensions, kept.Schemas
	if err := rejectProtectedPostgresDatabase(ctx, tx, capabilities.protectedDatabases, kept.Server); err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	if w.readsDatabaseArtifacts(capabilities) {
		if err := settleDatabaseScopedArtifacts(ctx, tx, kept); err != nil {
			return postgresDatabaseCleanupPlan{}, err
		}
	}
	rootMetadata, err := recordedPostgresSchemaMetadata(ctx, tx, kept.SchemaStates, progress, w.schema)
	if err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	var publicMetadata postgresSchemaMetadata
	if w.schema != "public" {
		publicMetadata, err = recordedPostgresSchemaMetadata(ctx, tx, kept.SchemaStates, progress, "public")
		if err != nil {
			return postgresDatabaseCleanupPlan{}, err
		}
	}
	schemas, err := collectCleanupSchemas(ctx, tx, w.systemSchemaDialect(), w.caps)
	if err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	untouched = untouchedCleanupSchemas(untouched, w.schema)
	for _, schema := range untouched {
		schemas = excludeString(schemas, schema)
	}
	keptExtensions := keptCleanupExtensions(capabilities.systemExtensions, keep)
	inPlaceSchemas, err := keptExtensionSchemas(ctx, tx, w.systemSchemaDialect(), keep)
	if err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	// A kept extension's schema is emptied in place only when the cleanup
	// would otherwise drop it. A schema kept whole beside a pinned one is left
	// alone, so it is not the cleanup's to preserve: expected among the
	// schemas the cleanup recreated, it failed every cleanup of a database
	// that installs an extension there, as the Supabase image installs
	// uuid-ossp in `extensions` (stokaro/ptah#4055).
	inPlaceSchemas = slices.DeleteFunc(inPlaceSchemas, func(schema string) bool {
		return !slices.Contains(schemas, schema)
	})
	scope := postgresDatabaseCleanupScope(schemas, keptExtensions)
	scope.keptDefaultPrivileges = kept.DefaultPrivileges
	keptDefaults := keptDefaultPrivilegesIn(scope, capabilities)
	if slices.ContainsFunc(keptDefaults.Rows, func(row pgdefaultacl.Row) bool { return row.Schema == w.schema }) {
		inPlaceSchemas = appendUniqueString(inPlaceSchemas, w.schema)
	}
	notOwned, err := w.notOwnedRealmSchemas(ctx, tx, capabilities, schemas)
	if err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	for _, schema := range notOwned {
		inPlaceSchemas = appendUniqueString(inPlaceSchemas, schema.name)
	}
	objects, err := w.collectAllObjects(ctx, tx, scope, capabilities)
	if err != nil {
		return postgresDatabaseCleanupPlan{}, err
	}
	if capabilities.lockManagedRelations {
		if err := w.lockManagedRelations(ctx, tx, objects); err != nil {
			return postgresDatabaseCleanupPlan{}, err
		}
	}
	return postgresDatabaseCleanupPlan{
		capabilities:          capabilities,
		rootMetadata:          rootMetadata,
		publicMetadata:        publicMetadata,
		claimed:               kept.SchemaStates,
		schemas:               schemas,
		objects:               objects,
		keptExtensions:        keptExtensions,
		keptDefaultPrivileges: keptDefaults,
		inPlaceSchemas:        inPlaceSchemas,
		notOwned:              notOwned,
		untouched:             untouched,
	}, nil
}

// untouchedCleanupSchemas is the caller's list of schemas a realm cleanup
// leaves alone, less the root schema, which a realm cleanup empties whatever
// it is asked. "public" stays on the list when the caller put it there: with
// another schema pinned, it is outside the run's scope like any other schema,
// and emptying it would drop tables the dev database held before the run.
func untouchedCleanupSchemas(untouched []string, root string) []string {
	var kept []string
	for _, schema := range untouched {
		if schema == root || slices.Contains(kept, schema) {
			continue
		}
		kept = append(kept, schema)
	}
	return kept
}

func (w *PostgreSQLWriter) executeDatabaseRealmCleanup(
	ctx context.Context,
	tx cleanupConn,
	plan postgresDatabaseCleanupPlan,
	progress *realmCleanupProgress,
) ([]string, error) {
	dropErr := plan.capabilities.dropObjects(ctx, tx, plan.objects)
	if dropErr != nil {
		return nil, fmt.Errorf("refusing to clean PostgreSQL database realm: %w", dropErr)
	}
	if plan.capabilities.cleanupLargeObjects {
		if err := cleanupPostgresLargeObjects(ctx, tx); err != nil {
			return nil, err
		}
	}

	preservedSchemas := []string{w.schema}
	droppableSchemas := plan.schemas
	inPlace := slices.Clone(plan.inPlaceSchemas)
	if plan.capabilities.preservePublicSchema && !slices.Contains(plan.untouched, "public") {
		inPlace = appendUniqueString(inPlace, "public")
	}
	for _, schema := range inPlace {
		preservedSchemas = appendUniqueString(preservedSchemas, schema)
		droppableSchemas = excludeString(droppableSchemas, schema)
	}
	if w.schema != "public" && slices.Contains(droppableSchemas, "public") {
		progress.publicDropped = true
	}
	if err := dropPostgresUserSchemas(ctx, tx, droppableSchemas); err != nil {
		return nil, err
	}
	if !slices.Contains(inPlace, w.schema) {
		if err := restorePostgresSchema(ctx, tx, plan.capabilities, w.schema, plan.rootMetadata); err != nil {
			return nil, err
		}
	}
	// A schema emptied in place keeps what the run changed on it unless it is
	// returned to its claimed state, as one dropped is created again with it.
	// One the connecting role does not own is checked instead: GRANT and
	// REVOKE by a role that holds no grant option warn rather than fail, so
	// returned by that role the schema would read as returned and keep the
	// change.
	for _, schema := range inPlace {
		if position := slices.IndexFunc(plan.notOwned, func(unowned undroppableSchema) bool {
			return unowned.name == schema
		}); position >= 0 {
			if err := verifyUnownedPostgresSchema(ctx, tx, plan.claimed, schema, plan.notOwned[position].owner); err != nil {
				return nil, err
			}
			continue
		}
		if err := returnPostgresSchema(ctx, tx, plan.claimed, schema); err != nil {
			return nil, err
		}
	}
	// "public" comes back even when it is not the root schema.
	//
	// A connection reporting "public" unconditionally makes it the root on
	// every run, so dropping it and restoring it above is one step. With the
	// root following the dev URL's search_path, selecting any other schema
	// leaves "public" dropped and never restored -- and a migration that writes
	// `public.users` then fails with `schema "public" does not exist`, which is
	// the same shape of damage moved to the other schema.
	//
	// Emptying it is the point of a realm cleanup; removing it is not. Every
	// PostgreSQL database is created with it, and DDL that names no schema
	// resolves there for any caller who did not select another one.
	//
	// Only a "public" this cleanup dropped comes back: one that did not exist
	// was never the caller's, the root is restored above with its owner and
	// grants, and one emptied in place was never dropped. An earlier attempt
	// counts: one that dropped "public" and failed before it came back leaves
	// it absent, so this attempt finds nothing of it to drop.
	//
	// It comes back with the owner, grants and comment the plan recorded, as the
	// root does. Recreated bare, it was owned by the connecting role and held no
	// grant, so PUBLIC lost USAGE on it: every role created afterwards found no
	// usable schema in its default search path, and a connection as that role
	// failed with `database URL selects schema ""` (stokaro/ptah#3657).
	if progress.publicDropped {
		if err := restorePostgresSchema(ctx, tx, plan.capabilities, "public", plan.publicMetadata); err != nil {
			return nil, err
		}
		preservedSchemas = appendUniqueString(preservedSchemas, "public")
	}
	return preservedSchemas, nil
}

func verifyCompletedPostgresDatabaseCleanup(
	ctx context.Context,
	tx cleanupConn,
	preservedSchemas []string,
	plan postgresDatabaseCleanupPlan,
	dialect string,
	caps capability.Capabilities,
) error {
	if err := verifyPostgresDatabaseRealm(
		ctx,
		tx,
		preservedSchemas,
		plan.untouched,
		plan.keptExtensions,
		plan.keptDefaultPrivileges.Scope.Schemas,
		dialect,
		caps,
	); err != nil {
		return err
	}
	if plan.capabilities.cleanupLargeObjects {
		if err := verifyPostgresLargeObjects(ctx, tx); err != nil {
			return err
		}
	}
	return nil
}

// collectCleanupSchemas returns the schemas a realm cleanup empties and drops
// one object at a time: the user schemas, less those an extension owns. It
// selects them with the predicate a realm read of dialect describes with
// ([pgsystemschema.PostgresDescribedSchemasPredicate]), so the cleanup, the
// reader and the clean gate leave out the same schemas: the server's own, as
// the dialect's descriptor states them, and an extension's.
//
// An extension's schema is the extension's. A kept extension keeps it, and
// DROP EXTENSION takes a dropped extension's schemas and everything in them.
// Queued separately, a statement that names the schema itself runs after the
// schema is gone and fails on it, which IF EXISTS cannot cover: the revoke of
// a default grant in the schema is one. The check that a cleanup finished
// reads the same list, and answers for extension schemas through the
// extensions that own them.
//
// The predicate reads pg_depend only where [capability.CatalogDependencies]
// says the catalog has it, like the other extension filters of this cleanup.
func collectCleanupSchemas(
	ctx context.Context, tx cleanupConn, dialect string, caps capability.Capabilities,
) ([]string, error) {
	return queryUserSchemas(ctx, tx, `
		SELECT n.nspname
		FROM pg_namespace n
		WHERE `+pgsystemschema.PostgresDescribedSchemasPredicate(dialect, caps)+`
		ORDER BY n.nspname`)
}

// notOwnedRealmSchemas returns the schemas a realm cleanup keeps, of the ones
// it would drop and create again, that the connecting role may not drop; see
// [schemasNotDroppable]. It refuses one the role holds a grant option on. A
// server whose catalog cannot answer is not asked, and answers none.
func (w *PostgreSQLWriter) notOwnedRealmSchemas(
	ctx context.Context,
	tx cleanupConn,
	capabilities postgresCleanupCapabilities,
	schemas []string,
) ([]undroppableSchema, error) {
	if !capabilities.readsSchemaOwnership || !w.caps.Has(capability.PostgresCatalogFunctions) {
		return nil, nil
	}
	recreated := slices.DeleteFunc(slices.Compact([]string{w.schema, "public"}), func(schema string) bool {
		return !slices.Contains(schemas, schema)
	})
	notDroppable, err := schemasNotDroppable(ctx, tx, recreated)
	if err != nil {
		return nil, err
	}
	for _, schema := range notDroppable {
		if schema.grantable {
			return nil, fmt.Errorf(
				"refusing to clean PostgreSQL database realm: schema %q is owned by %q, not by the connecting "+
					"role, and the role holds a grant option on it; the cleanup cannot drop the schema or take back "+
					"what a run grants on it, so connect as %q or revoke the grant option",
				schema.name, schema.owner, schema.owner,
			)
		}
	}
	return notDroppable, nil
}

// schemasNotDroppable returns which of schemas the connecting role may not
// drop, sorted: those it does not own, directly or through a role whose
// privileges it has. A superuser owns every schema in this sense.
//
// A realm cleanup keeps the root schema and "public", and empties one of them
// in place when this lists it, then checks that it still has the owner,
// privileges and comment the claim recorded. Dropped and created again, it failed every
// cleanup: on PostgreSQL 13 and 14 the bootstrap superuser owns "public" in
// every new database, also one created with OWNER, so an ordinary role that
// owns a dev database is refused `must be owner of schema public` (SQLSTATE
// 42501). PostgreSQL 15 gives "public" to pg_database_owner, which the
// database owner holds, and lists nothing here.
//
// Emptying in place needs no right the drop did not. The objects in the
// schema are the run's, since the claim judged the realm clean, so the role
// owns them. A role that does not own the schema cannot change its owner or
// comment, and can change its privileges only through a grant option, which
// each listed schema reports: the cleanup refuses a schema the role holds one
// on before it drops anything, since the first cleanup of a run comes before
// the run's first statement, and it could not take back what a run grants
// there.
func schemasNotDroppable(ctx context.Context, tx cleanupConn, schemas []string) ([]undroppableSchema, error) {
	if len(schemas) == 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT
			n.nspname,
			pg_get_userbyid(n.nspowner),
			has_schema_privilege(n.oid, 'USAGE WITH GRANT OPTION')
				OR has_schema_privilege(n.oid, 'CREATE WITH GRANT OPTION')
		FROM pg_namespace n
		WHERE n.nspname IN (`+postgresPlaceholders(len(schemas))+`)
		  AND NOT pg_has_role(n.nspowner, 'USAGE')
		ORDER BY n.nspname`, stringsToAny(schemas)...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the owners of PostgreSQL schemas %q: %w", schemas, err)
	}
	defer rows.Close()

	var listed []undroppableSchema
	for rows.Next() {
		var schema undroppableSchema
		if err := rows.Scan(&schema.name, &schema.owner, &schema.grantable); err != nil {
			return nil, fmt.Errorf("failed to scan the owner of a PostgreSQL schema: %w", err)
		}
		listed = append(listed, schema)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate the owners of PostgreSQL schemas %q: %w", schemas, err)
	}
	return listed, nil
}

// undroppableSchema is a schema the connecting role may not drop; see
// [schemasNotDroppable].
type undroppableSchema struct {
	name  string
	owner string
	// grantable reports that the connecting role holds a grant option on the
	// schema, directly or through a role whose privileges it has.
	grantable bool
}

func queryUserSchemas(ctx context.Context, tx cleanupConn, query string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query PostgreSQL user schemas: %w", err)
	}
	defer rows.Close()

	var schemas []string
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return nil, fmt.Errorf("failed to scan PostgreSQL user schema: %w", err)
		}
		schemas = append(schemas, schema)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate PostgreSQL user schemas: %w", err)
	}
	return schemas, nil
}

// recordedPostgresSchemaMetadata is [claimedPostgresSchemaMetadata] over the
// claim and the states an earlier attempt of the same cleanup read, and keeps
// in progress a state it reads, so every later attempt restores the schema as
// the first one found it. An attempt after one that dropped the schema and
// failed before it came back finds no schema, and one after an attempt that
// created it and failed before its grants finds the schema without them.
// Read from the catalog, either state would come back in place of the one the
// cleanup began with: owned by the connecting role and holding no grant, so
// PUBLIC loses USAGE on "public" (stokaro/ptah#3657).
func recordedPostgresSchemaMetadata(
	ctx context.Context,
	q cleanupConn,
	claimed []dbreset.SchemaState,
	progress *realmCleanupProgress,
	schema string,
) (postgresSchemaMetadata, error) {
	known := slices.Concat(claimed, progress.read)
	if slices.ContainsFunc(known, func(state dbreset.SchemaState) bool { return state.Name == schema }) {
		return claimedPostgresSchemaMetadata(ctx, q, known, schema)
	}
	metadata, err := capturePostgresSchemaMetadata(ctx, q, schema)
	if err != nil {
		return postgresSchemaMetadata{}, err
	}
	if metadata.exists {
		progress.read = append(progress.read, metadata.state)
	}
	return metadata, nil
}

// claimedPostgresSchemaMetadata is schema as the dev database's claim recorded
// it in claimed, and as it is now when the claim recorded nothing for it: a
// cleanup with no claim behind it, or a schema the claim did not find.
func claimedPostgresSchemaMetadata(
	ctx context.Context,
	q cleanupConn,
	claimed []dbreset.SchemaState,
	schema string,
) (postgresSchemaMetadata, error) {
	if position := slices.IndexFunc(claimed, func(state dbreset.SchemaState) bool { return state.Name == schema }); position >= 0 {
		return postgresSchemaMetadata{exists: true, state: claimed[position]}, nil
	}
	return capturePostgresSchemaMetadata(ctx, q, schema)
}

func capturePostgresSchemaMetadata(
	ctx context.Context,
	q cleanupConn,
	schema string,
) (postgresSchemaMetadata, error) {
	state := dbreset.SchemaState{Name: schema}
	err := q.QueryRowContext(ctx, `
		SELECT
			pg_get_userbyid(n.nspowner),
			n.nspacl IS NULL,
			COALESCE(obj_description(n.oid, 'pg_namespace'), '')
		FROM pg_namespace n
		WHERE n.nspname = $1
	`, schema).Scan(
		&state.Owner,
		&state.DefaultAccess,
		&state.Comment,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return postgresSchemaMetadata{}, nil
	}
	if err != nil {
		return postgresSchemaMetadata{}, fmt.Errorf(
			"failed to capture schema %q metadata: %w",
			schema,
			err,
		)
	}
	if state.DefaultAccess {
		return postgresSchemaMetadata{exists: true, state: state}, nil
	}

	rows, err := q.QueryContext(ctx, `
		SELECT
			CASE acl.grantee
				WHEN 0 THEN 'PUBLIC'
				ELSE pg_get_userbyid(acl.grantee)
			END,
			acl.privilege_type,
			acl.is_grantable
		FROM pg_namespace n
		CROSS JOIN LATERAL aclexplode(n.nspacl) acl
		WHERE n.nspname = $1
		ORDER BY 1, 2, 3
	`, schema)
	if err != nil {
		return postgresSchemaMetadata{}, fmt.Errorf(
			"failed to capture schema %q privileges: %w",
			schema,
			err,
		)
	}
	defer rows.Close()

	for rows.Next() {
		var privilege dbreset.SchemaPrivilege
		if err := rows.Scan(&privilege.Grantee, &privilege.Privilege, &privilege.GrantOption); err != nil {
			return postgresSchemaMetadata{}, fmt.Errorf(
				"failed to scan root schema %q privilege: %w",
				schema,
				err,
			)
		}
		state.Privileges = append(state.Privileges, privilege)
	}
	if err := rows.Err(); err != nil {
		return postgresSchemaMetadata{}, fmt.Errorf(
			"failed to iterate root schema %q privileges: %w",
			schema,
			err,
		)
	}
	if err := validatePostgresSchemaPrivileges(state.Privileges); err != nil {
		return postgresSchemaMetadata{}, err
	}
	return postgresSchemaMetadata{exists: true, state: state}, nil
}

func dropPostgresUserSchemas(ctx context.Context, tx cleanupConn, schemas []string) error {
	for _, schema := range schemas {
		// Schema names come from pg_namespace and are quoted as identifiers;
		// PostgreSQL-family DDL does not support identifier bind parameters.
		// #nosec G202 -- The catalog identifier is quoted through sqlident.
		statement := "DROP SCHEMA IF EXISTS " + quoteIdent(schema) + " RESTRICT"
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf(
				"failed to drop user schema %q from PostgreSQL database realm%s: %w",
				schema,
				schemaDependents(err),
				err,
			)
		}
	}
	return nil
}

// schemaDependents names what kept a schema from being dropped, in the
// server's words, or returns nothing when the server gave none.
//
// A schema is dropped with RESTRICT once the objects the cleanup lists are
// gone, so what remains is an object it does not list, such as a text search
// configuration. The server's error says only that "other objects depend on
// it"; the detail it sends beside the error names them, `text search
// configuration keep_ts depends on schema public`.
func schemaDependents(err error) string {
	var serverErr *pgconn.PgError
	if !errors.As(err, &serverErr) || serverErr.Detail == "" {
		return ""
	}
	return " (" + strings.ReplaceAll(serverErr.Detail, "\n", "; ") + ")"
}

// errRestoredSchemaAbsent is wrapped by a restore that finds no schema in the
// catalog once its statements ran; see [restorePostgresSchema].
var errRestoredSchemaAbsent = errors.New("the catalog lists no such schema after the restore")

// restorePostgresSchema gives schema, which the cleanup dropped or did not
// find, the owner, access list and comment metadata records. metadata that
// records no schema asks for a bare one.
//
// Inside a transaction the cleanup makes one attempt, and the schema is
// created as its plan says. On a server whose cleanup runs outside one
// ([postgresCleanupCapabilities.cleansOutsideTransaction]), the session's
// statements and the catalog can disagree about the schema. Measured on
// YugabyteDB 2026.1.2, each with another session changing the catalog:
//
//   - DROP SCHEMA "public" succeeded and the catalog still listed it, and the
//     next run used it, so the schema had stayed;
//   - CREATE SCHEMA "public" failed with 42P06 (`schema "public" already
//     exists`) right after the session dropped it, while the catalog listed no
//     such schema, and the next run found it absent;
//   - CREATE SCHEMA committed though its client saw SQLSTATE 40001.
//
// So the restore decides from the catalog. A schema the catalog lists is
// returned to metadata, a bare one being left as it is. An absent one is
// created, and the catalog is read again after the CREATE SCHEMA, whether it
// succeeded or failed with 42P06. A schema the catalog lists after a 42P06 is
// returned to metadata. A schema it still does not list fails the attempt
// with [errRestoredSchemaAbsent], which [PostgreSQLWriter.inCleanupSession]
// makes again as it does one that failed with 40001, and the cleanup fails
// when no attempt brings the schema back. Inside a transaction no read could
// follow 42P06, since the failed statement aborts the transaction.
//
// Whichever path the restore takes, the attempt ends in
// [verifyPostgresDatabaseRealm], which fails the cleanup when the catalog does
// not list a schema the cleanup kept or restored. So the cleanup does not
// succeed without one, whatever the restore's statements reported.
func restorePostgresSchema(
	ctx context.Context,
	tx cleanupConn,
	capabilities postgresCleanupCapabilities,
	schema string,
	metadata postgresSchemaMetadata,
) error {
	if !capabilities.cleansOutsideTransaction {
		return createPostgresSchema(ctx, tx, schema, metadata)
	}
	current, err := capturePostgresSchemaMetadata(ctx, tx, schema)
	if err != nil {
		return err
	}
	if !current.exists {
		createErr := createPostgresSchema(ctx, tx, schema, metadata)
		if createErr != nil && !isDuplicateSchema(createErr) {
			return createErr
		}
		if current, err = capturePostgresSchemaMetadata(ctx, tx, schema); err != nil {
			return err
		}
		if !current.exists {
			return fmt.Errorf("restore schema %q: %w", schema, errors.Join(errRestoredSchemaAbsent, createErr))
		}
		if createErr == nil {
			return nil
		}
	}
	if !metadata.exists {
		return nil
	}
	for _, statement := range pgschemastate.Return(metadata.state, current.state) {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to return schema %q to its recorded state: %w", schema, err)
		}
	}
	return nil
}

// createPostgresSchema creates schema with the owner, access list and comment
// metadata records, or bare where it records no schema.
func createPostgresSchema(
	ctx context.Context,
	tx cleanupConn,
	schema string,
	metadata postgresSchemaMetadata,
) error {
	// #nosec G202 -- The schema identifier is quoted through sqlident.
	statements := []string{"CREATE SCHEMA " + quoteIdent(schema)}
	if metadata.exists {
		statements = pgschemastate.Create(metadata.state)
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to recreate schema %q: %w", schema, err)
		}
	}
	return nil
}

// isDuplicateSchema reports whether err carries SQLSTATE 42P06
// (duplicate_schema).
func isDuplicateSchema(err error) bool {
	serverErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && serverErr.Code == "42P06"
}

// returnPostgresSchema gives schema, which a cleanup emptied in place, the
// owner, access list and comment claimed records for it. A schema the claim
// recorded nothing for is left as it is.
func returnPostgresSchema(ctx context.Context, tx cleanupConn, claimed []dbreset.SchemaState, schema string) error {
	position := slices.IndexFunc(claimed, func(state dbreset.SchemaState) bool { return state.Name == schema })
	if position < 0 {
		return nil
	}
	current, err := capturePostgresSchemaMetadata(ctx, tx, schema)
	if err != nil {
		return err
	}
	for _, statement := range pgschemastate.Return(claimed[position], current.state) {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to return schema %q to its claimed state: %w", schema, err)
		}
	}
	return nil
}

// verifyUnownedPostgresSchema checks that schema, which a cleanup emptied in
// place and the connecting role does not own, has the owner, access list and
// comment claimed records for it. A schema the claim recorded nothing for is
// not checked.
func verifyUnownedPostgresSchema(
	ctx context.Context,
	tx cleanupConn,
	claimed []dbreset.SchemaState,
	schema, owner string,
) error {
	position := slices.IndexFunc(claimed, func(state dbreset.SchemaState) bool { return state.Name == schema })
	if position < 0 {
		return nil
	}
	current, err := capturePostgresSchemaMetadata(ctx, tx, schema)
	if err != nil {
		return err
	}
	if restore := pgschemastate.Return(claimed[position], current.state); len(restore) > 0 {
		return fmt.Errorf(
			"PostgreSQL database realm cleanup cannot return schema %q to its claimed state: "+
				"%q owns it, not the connecting role; as %q or a superuser, run: %s",
			schema, owner, owner, strings.Join(restore, "; "),
		)
	}
	return nil
}

func validatePostgresSchemaPrivileges(privileges []dbreset.SchemaPrivilege) error {
	for _, privilege := range privileges {
		if privilege.Privilege != "CREATE" && privilege.Privilege != "USAGE" {
			return fmt.Errorf(
				"refusing to restore unsupported PostgreSQL schema privilege %q",
				privilege.Privilege,
			)
		}
	}
	return nil
}

func verifyPostgresDatabaseRealm(
	ctx context.Context,
	tx cleanupConn,
	preservedSchemas,
	untouchedSchemas,
	keptExtensions,
	keptDefaultPrivilegeSchemas []string,
	dialect string,
	caps capability.Capabilities,
) error {
	// A schema an extension owns is checked through the extension: the
	// extension check below refuses any extension the cleanup was not asked to
	// keep, and a dropped extension takes its schemas with it.
	schemas, err := collectCleanupSchemas(ctx, tx, dialect, caps)
	if err != nil {
		return err
	}
	expected := make(map[string]struct{}, len(preservedSchemas))
	for _, schema := range preservedSchemas {
		expected[schema] = struct{}{}
	}
	for _, schema := range schemas {
		if slices.Contains(untouchedSchemas, schema) {
			continue
		}
		if _, ok := expected[schema]; !ok {
			return fmt.Errorf(
				"PostgreSQL database realm cleanup left residual user schema %q",
				schema,
			)
		}
		delete(expected, schema)
	}
	for schema := range expected {
		return fmt.Errorf(
			"PostgreSQL database realm cleanup did not recreate preserved schema %q",
			schema,
		)
	}
	if err := verifyPostgresUserExtensions(ctx, tx, keptExtensions); err != nil {
		return err
	}

	query, args := residualObjectsQuery(preservedSchemas, keptExtensions, keptDefaultPrivilegeSchemas, caps)
	var kind string
	var schema string
	var name string
	err = tx.QueryRowContext(ctx, query, args...).Scan(
		&kind,
		&schema,
		&name,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to verify PostgreSQL database realm cleanup: %w", err)
	}
	return fmt.Errorf(
		"PostgreSQL database realm cleanup left residual %s %q.%q",
		kind,
		schema,
		name,
	)
}

// residualObjectsQuery lists what is left in the preserved schemas after a
// realm cleanup, less what a kept extension owns. The kept extensions' own
// rows are left out by name; their members, and what those carry, through
// [extensionOwnedCTE]. The default privileges set in keptDefaultPrivilegeSchemas
// are left out too: the cleanup returns them to what they were, and
// [PostgreSQLWriter.verifyKeptDefaultPrivileges] checks that it did.
func residualObjectsQuery(
	preservedSchemas,
	keptExtensions,
	keptDefaultPrivilegeSchemas []string,
	caps capability.Capabilities,
) (string, []any) {
	args := stringsToAny(preservedSchemas)
	keptFilter := ""
	if len(keptExtensions) > 0 {
		keptFilter = "\n\t\t\tWHERE e.extname NOT IN (" +
			postgresPlaceholdersFrom(len(args)+1, len(keptExtensions)) + ")"
		args = append(args, stringsToAny(keptExtensions)...)
	}
	keptDefaultFilter := ""
	if len(keptDefaultPrivilegeSchemas) > 0 {
		keptDefaultFilter = "\n\t\t\tWHERE n.nspname NOT IN (" +
			postgresPlaceholdersFrom(len(args)+1, len(keptDefaultPrivilegeSchemas)) + ")"
		args = append(args, stringsToAny(keptDefaultPrivilegeSchemas)...)
	}
	ownedCTE, ownedFilter := "", ""
	if extensionOwnershipReadable(caps) {
		ownedCTE = extensionOwnedCTE
		ownedFilter = `
		WHERE NOT EXISTS (
			SELECT 1
			FROM extension_owned owned
			WHERE owned.classid = residual.classid
			  AND owned.objid = residual.objid
		)`
	}
	query := strings.NewReplacer(
		"{{SCHEMA_PLACEHOLDERS}}", postgresPlaceholders(len(preservedSchemas)),
		"{{KEPT_EXTENSION_FILTER}}", keptFilter,
		"{{KEPT_DEFAULT_PRIVILEGE_FILTER}}", keptDefaultFilter,
		"{{EXTENSION_OWNED_CTE}}", ownedCTE,
		"{{RECURSIVE}}", recursiveKeyword(ownedCTE),
		"{{EXTENSION_OWNED_FILTER}}", ownedFilter,
	).Replace(`
		WITH {{RECURSIVE}}managed_namespaces AS (
			SELECT n.oid, n.nspname
			FROM pg_namespace n
			WHERE n.nspname IN ({{SCHEMA_PLACEHOLDERS}})
		),{{EXTENSION_OWNED_CTE}}
		residual_objects AS (
			SELECT 'relation'::text AS object_kind, 'pg_class'::regclass AS classid, c.oid AS objid,
				n.nspname, c.relname
			FROM pg_class c
			JOIN managed_namespaces n ON n.oid = c.relnamespace

			UNION ALL
			SELECT 'routine', 'pg_proc'::regclass, p.oid, n.nspname, p.proname
			FROM pg_proc p
			JOIN managed_namespaces n ON n.oid = p.pronamespace

			UNION ALL
			SELECT 'type', 'pg_type'::regclass, t.oid, n.nspname, t.typname
			FROM pg_type t
			JOIN managed_namespaces n ON n.oid = t.typnamespace

			UNION ALL
			SELECT 'collation', 'pg_collation'::regclass, c.oid, n.nspname, c.collname
			FROM pg_collation c
			JOIN managed_namespaces n ON n.oid = c.collnamespace

			UNION ALL
			SELECT 'conversion', 'pg_conversion'::regclass, c.oid, n.nspname, c.conname
			FROM pg_conversion c
			JOIN managed_namespaces n ON n.oid = c.connamespace

			UNION ALL
			SELECT 'operator', 'pg_operator'::regclass, o.oid, n.nspname, o.oprname
			FROM pg_operator o
			JOIN managed_namespaces n ON n.oid = o.oprnamespace

			UNION ALL
			SELECT 'operator class', 'pg_opclass'::regclass, o.oid, n.nspname, o.opcname
			FROM pg_opclass o
			JOIN managed_namespaces n ON n.oid = o.opcnamespace

			UNION ALL
			SELECT 'operator family', 'pg_opfamily'::regclass, o.oid, n.nspname, o.opfname
			FROM pg_opfamily o
			JOIN managed_namespaces n ON n.oid = o.opfnamespace

			UNION ALL
			SELECT 'text search configuration', 'pg_ts_config'::regclass, c.oid, n.nspname, c.cfgname
			FROM pg_ts_config c
			JOIN managed_namespaces n ON n.oid = c.cfgnamespace

			UNION ALL
			SELECT 'text search dictionary', 'pg_ts_dict'::regclass, d.oid, n.nspname, d.dictname
			FROM pg_ts_dict d
			JOIN managed_namespaces n ON n.oid = d.dictnamespace

			UNION ALL
			SELECT 'text search parser', 'pg_ts_parser'::regclass, p.oid, n.nspname, p.prsname
			FROM pg_ts_parser p
			JOIN managed_namespaces n ON n.oid = p.prsnamespace

			UNION ALL
			SELECT 'text search template', 'pg_ts_template'::regclass, t.oid, n.nspname, t.tmplname
			FROM pg_ts_template t
			JOIN managed_namespaces n ON n.oid = t.tmplnamespace

			UNION ALL
			SELECT 'extension', 'pg_extension'::regclass, e.oid, n.nspname, e.extname
			FROM pg_extension e
			JOIN managed_namespaces n ON n.oid = e.extnamespace{{KEPT_EXTENSION_FILTER}}

			UNION ALL
			SELECT 'default privilege', 'pg_default_acl'::regclass, d.oid, n.nspname, d.oid::text
			FROM pg_default_acl d
			JOIN managed_namespaces n ON n.oid = d.defaclnamespace{{KEPT_DEFAULT_PRIVILEGE_FILTER}}
		)
		SELECT object_kind, nspname, relname
		FROM residual_objects residual{{EXTENSION_OWNED_FILTER}}
		ORDER BY object_kind, nspname, relname
		LIMIT 1
	`)
	return query, args
}

func verifyPostgresUserExtensions(
	ctx context.Context,
	tx cleanupConn,
	systemExtensions []string,
) error {
	query := "SELECT e.extname FROM pg_extension e"
	var args []any
	if len(systemExtensions) > 0 {
		query += " WHERE e.extname NOT IN (" + postgresPlaceholders(len(systemExtensions)) + ")"
		args = stringsToAny(systemExtensions)
	}
	query += " ORDER BY e.extname LIMIT 1"

	var extension string
	err := tx.QueryRowContext(ctx, query, args...).Scan(&extension)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to verify PostgreSQL user extension cleanup: %w", err)
	}
	return fmt.Errorf(
		"PostgreSQL database realm cleanup left residual user extension %q",
		extension,
	)
}

// systemSchemaDialect is the dialect whose system schemas the writer leaves to
// the server: its own, or [pgsystemschema.AnyMember] for a writer built
// without one, which cannot tell which member of the family it is connected
// to.
func (w *PostgreSQLWriter) systemSchemaDialect() string {
	if w.dialect == "" {
		return pgsystemschema.AnyMember
	}
	return w.dialect
}

func appendUniqueString(values []string, value string) []string {
	if slices.Contains(values, value) {
		return values
	}
	return append(values, value)
}

func excludeString(values []string, excluded string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value != excluded {
			result = append(result, value)
		}
	}
	return result
}

func excludeStrings(values, excluded []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		if !slices.Contains(excluded, value) {
			result = append(result, value)
		}
	}
	return result
}

// SetDryRun enables or disables dry run mode
func (w *PostgreSQLWriter) SetDryRun(dryRun bool) {
	w.dryRun = dryRun
}

// IsDryRun returns whether dry run mode is enabled
func (w *PostgreSQLWriter) IsDryRun() bool {
	return w.dryRun
}

// RolledBackByCancellation reports cancellation of the database/sql transaction
// context observed after Rollback. A canceled statement context is insufficient.
func (w *postgresTransactionWriter) RolledBackByCancellation() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.canceledRollback
}

// A routine can read the same table whose default or CHECK calls it.
// Remove only those expressions that depend on a managed routine. A
// reference from outside the cleanup scope still blocks a RESTRICT drop.
func applyRoutineDependencies(query string, caps capability.Capabilities) string {
	var checks, defaults string
	if caps.Has(capability.CatalogDependencies) && anyCapability(caps, cleanupBranchKeys["ROUTINE"]) {
		const callsRoutine = `EXISTS (
SELECT 1 FROM pg_depend d
JOIN pg_proc p ON p.oid = d.refobjid
JOIN managed_namespaces mn ON mn.oid = p.pronamespace
WHERE d.classid = '%s'::regclass AND d.objid = %s.oid
AND d.refclassid = 'pg_proc'::regclass
)`
		checks = ` OR (con.contype = 'c' AND con.conislocal AND ` + fmt.Sprintf(callsRoutine, "pg_constraint", "con") + `)`
		defaults = `
UNION ALL
SELECT 1, 0, 'default'::text, n.nspname, a.attname, c.relname, NULL::text
FROM pg_catalog.pg_attrdef ad
JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum
JOIN pg_class c ON c.oid = ad.adrelid
JOIN managed_namespaces n ON n.oid = c.relnamespace
WHERE a.attgenerated = '' AND ` + fmt.Sprintf(callsRoutine, "pg_attrdef", "ad") + "{{EXTENSION_OWNED_RELATION_FILTER}}"
	}
	return strings.NewReplacer("{{ROUTINE_CHECK}}", checks, "{{ROUTINE_DEFAULTS}}", defaults).Replace(query)
}

// CleanupScope lists the schema this writer cleans and the other user
// schemas a full cleanup leaves alone.
func (w *PostgreSQLWriter) CleanupScope(ctx context.Context) (string, []string, error) {
	if w.CleanupCatalog() == nil {
		return "", nil, nil
	}
	names, err := collectCleanupSchemas(ctx, w.db, w.dialect, w.caps)
	if err != nil {
		return "", nil, err
	}
	return w.schema, excludeString(names, w.schema), nil
}

func (w *PostgreSQLWriter) cleanupCatalogQuery(query string) string {
	query = applyRoutineDependencies(query, w.caps)
	query = applyViewOrderingShape(query, viewOrderingShapeFor(w.caps))
	query = applyCleanupDropExpressions(query, dropAssemblyFor(w.caps))
	query = applyCleanupBranches(query, w.caps)
	var extras string
	if w.CleanupCatalog() != nil {
		extras = ` UNION ALL SELECT priority,0,kind,nspname,name,NULL::text,statement FROM (` + extraCleanupObjects + `) extra`
	}
	query = strings.ReplaceAll(query, "{{POSTGRES_EXTRAS}}", extras)
	return query
}
