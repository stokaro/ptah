package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/chgrants"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/chpolicy"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
)

func quoteIdent(name string) string {
	return sqlident.Quote(platform.ClickHouse, name)
}

func quoteQualifiedIdent(database, name string) string {
	return sqlident.Qualified(platform.ClickHouse, database, name)
}

// Writer applies schema changes to a ClickHouse server.
//
// ClickHouse does not provide cross-statement transactions in the way the
// other dialects Ptah supports do (experimental transactions exist only
// against MergeTree-family tables and require explicit opt-in), so the
// Begin/Commit/Rollback methods are deliberate no-ops. ExecuteSQL still
// records dry-run output unchanged, so callers using DRY_RUN see the same
// shape of trace they get from the other dialects.
type Writer struct {
	db     sqlrunner.Runner
	schema string
	dryRun bool
	// caps is the capability set resolved for the connected server. It decides
	// whether the realm cleanup can prove complete catalog visibility; see
	// validateDatabaseRealmTarget.
	caps capability.Capabilities
}

type transactionWriter struct {
	writer *Writer
}

type databaseRealmObjectKind uint8

const (
	databaseRealmObjectUnknown databaseRealmObjectKind = iota
	databaseRealmObjectView
	databaseRealmObjectMaterializedView
	databaseRealmObjectLiveView
	databaseRealmObjectWindowView
	databaseRealmObjectDictionary
	databaseRealmObjectTable
)

type databaseRealmObject struct {
	name      string
	engine    string
	createSQL string
	kind      databaseRealmObjectKind
}

const databaseRealmObjectsQuery = `
	SELECT name, engine, create_table_query
	FROM system.tables
	WHERE database = ?
	  AND is_temporary = 0
	ORDER BY name
`

const databaseRealmEngineQuery = `
	SELECT engine
	FROM system.databases
	WHERE name = ?
`

const databaseRealmVersionQuery = `SELECT version()`

const databaseRealmTemporaryObjectsQuery = `
	SELECT name
	FROM system.tables
	WHERE is_temporary = 1
	ORDER BY name
`

const databaseRealmGlobalPrivilegesQuery = `
	CHECK GRANT SHOW DATABASES, SHOW TABLES ON *.*
`

// ClickHouse does not expose dependency metadata for ordinary views. Fail
// closed when another user database contains an object capable of referencing
// the cleanup realm, because proving that object independent would require
// parsing its engine or SELECT sub-language.
const databaseRealmExternalDependenciesQuery = `
	SELECT database, name, engine
	FROM system.tables
	WHERE database != ?
	  AND database NOT IN (
	    'INFORMATION_SCHEMA',
	    '_temporary_and_external_tables',
	    'information_schema',
	    'system'
	  )
	  AND engine IN (
	    'Buffer',
	    'Dictionary',
	    'Distributed',
	    'LiveView',
	    'MaterializedView',
	    'Merge',
	    'View',
	    'WindowView'
	  )
	ORDER BY database, name
	LIMIT 1
`

var databaseRealmCleanupEngines = []string{
	"Atomic",
	"Lazy",
	"Memory",
	"Ordinary",
}

var protectedClickHouseDatabases = []string{
	"INFORMATION_SCHEMA",
	"_temporary_and_external_tables",
	"information_schema",
	"system",
}

// NewClickHouseWriter constructs a Writer.
func NewClickHouseWriter(db *sql.DB, schema string) *Writer {
	return NewClickHouseWriterForRunner(db, schema)
}

// NewClickHouseWriterForRunner constructs a writer bound to a pool or pinned
// database session.
func NewClickHouseWriterForRunner(runner sqlrunner.Runner, schema string) *Writer {
	return NewClickHouseWriterForRunnerWithCapabilities(runner, schema, capability.Capabilities{})
}

// NewClickHouseWriterForRunnerWithCapabilities builds a writer whose
// realm-cleanup gate reads the capability set the connected server resolved to,
// rather than parsing the banner a second time.
//
// A nil set is not a refusal and not a default: the writer resolves one from the
// server's own banner through the SHARED resolver when it needs the answer. That
// is what stokaro/ptah#916 item 3 asks for -- the threshold lives in
// core/platform/capability and nowhere else -- while a caller that already
// resolved the set is spared reading the banner twice.
func NewClickHouseWriterForRunnerWithCapabilities(
	runner sqlrunner.Runner,
	schema string,
	caps capability.Capabilities,
) *Writer {
	return &Writer{db: runner, schema: schema, caps: caps}
}

// ExecuteSQL executes a SQL statement against the ClickHouse server. Values
// must be passed via args and referenced through `?` placeholders;
// clickhouse-go/v2 binds them as native driver parameters. The SQL string
// itself should never be assembled with fmt.Sprintf for value interpolation.
// Identifiers (table/column names) cannot be parameterized and must be
// escaped via quoteIdent before being substituted in.
//
// A value of a named collection stands in the statement as a reference to an
// environment variable, and is written in its place here and nowhere before;
// see [ptah.run/internal/chnamedcollection].
//
// Unlike the PostgreSQL / MySQL writers, ClickHouse runs each statement
// standalone (see the package doc for why transactions are no-ops here),
// so ExecuteSQL goes straight to db.ExecContext rather than to a held
// *sql.Tx.
func (w *Writer) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	if w.dryRun {
		slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	sent, err := chnamedcollection.Expand(sqlExpr, rolepassword.Lookup(ctx))
	if err != nil {
		return err
	}
	if chpolicy.Distributed(sqlExpr) {
		if err := w.executeDistributed(ctx, sent.Text, args...); err != nil {
			return withoutSecrets(ctx, fmt.Errorf("clickhouse: ON CLUSTER outcome is unknown or partial: %w", err), sent)
		}
		return nil
	}
	if _, err := w.db.ExecContext(ctx, sent.Text, args...); err != nil {
		return withoutSecrets(ctx, fmt.Errorf("clickhouse: SQL execution failed: %w\nSQL: %s", err, sqlExpr), sent)
	}
	return nil
}

// CheckStatement returns the error ExecuteSQL gives a statement before sending
// it: a value of a named collection whose variable is not set, or a variable
// named anywhere else. It sends nothing, and a dry run refuses nothing.
func (w *Writer) CheckStatement(ctx context.Context, sqlExpr string) error {
	if w.dryRun {
		return nil
	}
	_, err := chnamedcollection.Expand(sqlExpr, rolepassword.Lookup(ctx))
	return err
}

// BeginTransaction is a no-op for ClickHouse. Multi-statement transactions
// are experimental and require explicit opt-in per session; the migration
// engine has no protection model that depends on them, so this is left
// as a no-op rather than silently enabling experimental flags.
func (w *Writer) BeginTransaction(_ context.Context) (catalog.SchemaTransaction, error) {
	if w.dryRun {
		slog.Info("[DRY RUN] Would begin transaction (no-op on ClickHouse)")
	}
	return &transactionWriter{writer: w}, nil
}

// ExecuteSQL executes SQL through the underlying ClickHouse writer.
func (w *transactionWriter) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	return w.writer.ExecuteSQL(ctx, sqlExpr, args...)
}

// CheckStatement is [Writer.CheckStatement] for a statement of this
// transaction.
func (w *transactionWriter) CheckStatement(ctx context.Context, sqlExpr string) error {
	return w.writer.CheckStatement(ctx, sqlExpr)
}

// Commit is a no-op for ClickHouse — see BeginTransaction.
func (w *transactionWriter) Commit() error {
	if w.writer.dryRun {
		slog.Info("[DRY RUN] Would commit transaction (no-op on ClickHouse)")
	}
	return nil
}

// Rollback is a no-op for ClickHouse — see BeginTransaction.
func (w *transactionWriter) Rollback() error {
	if w.writer.dryRun {
		slog.Info("[DRY RUN] Would rollback transaction (no-op on ClickHouse)")
	}
	return nil
}

// IsDryRun reports whether dry-run mode is active.
func (w *transactionWriter) IsDryRun() bool { return w.writer.IsDryRun() }

// cleanupObjectsQuery lists every persistent object of a database that
// DropAllTables destroys, whatever its engine, with what decides how and when
// it is dropped: the engine and the creation statement say whether it is a
// view, a dictionary or a table, and the loading dependents name the objects
// the server refuses to keep without it. Both pinned lines, 24.10 and 26.11,
// carry the two loading_dependent columns. An empty database parameter stands
// for the connection's current database, which DropAllTables cleans. Which
// table is the storage of a materialized view is read apart
// ([readViewStorageObjects]).
const cleanupObjectsQuery = `
	SELECT database, name, engine, create_table_query,
	       loading_dependent_database, loading_dependent_table
	FROM system.tables
	WHERE database = if(? = '', currentDatabase(), ?)
	  AND is_temporary = 0
	ORDER BY name
`

// cleanupDropTail ends every drop of a cleanup: SYNC, so the drop returns
// once the data is gone, and the descriptor's drop settings, which lift the
// limits on the size of a dropped table and partition that a server's
// configuration can set below what a replay wrote.
func cleanupDropTail() string {
	described, _ := platform.Lookup(platform.ClickHouse)
	return described.Cleanup.DropTail()
}

// cleanupObject is one row of [cleanupObjectsQuery].
type cleanupObject struct {
	database  string
	name      string
	statement string
	// kind is the cleanup plan's name for the object's kind: view,
	// materialized_view, dictionary or table.
	kind     string
	priority int
	// owner is the materialized view whose storage table this is, and empty
	// for every other object.
	owner      string
	dependents []string
}

// DropAllTables drops every view, dictionary and table in the connection's
// current database, whatever its engine. Uses DROP … SYNC so subsequent CREATE
// statements don't race against the async drop.
//
// Every caller replays DDL into the database afterwards -- the shadow replay
// in migration/generator, the dev-database cleanup in internal/atlasschema,
// `migrations baseline --shadow-db`, checkpoints, `db drop-all` and the
// integration harness -- so an object left standing is not a smaller
// destructive scope but a reset that does not reset. Measured on 26.11 and
// 24.10, a Merge, Buffer, Null, Set, Join, EmbeddedRocksDB, GenerateRandom,
// URL, File and Distributed table, a dictionary and a table of the Dictionary
// engine all stand in system.tables beside the MergeTree family, and a replay
// that creates one of them again fails with "already exists".
//
// The order is the server's. Measured on both lines, a dictionary refuses
// DROP TABLE (code 520) and takes DROP DICTIONARY, and DROP refuses an object
// another object needs to load (code 630, HAVE_DEPENDENT_OBJECTS): the table a
// dictionary reads, the dictionary a Dictionary-engine table reads, and the
// dictionary a table's DEFAULT calls with dictGet. So an object is dropped
// after every object of the database that system.tables names as its loading
// dependent ([cleanupDropOrder]). A Merge, Buffer or Distributed table and a
// plain view do not hold the table they read, and drop in any order.
//
// Within that order views go first, and as whole objects, after one table: the
// storage table a materialized view owns ([storagePriority]), the table whose
// UUID the view's statement names, or ".inner.<the view's name>" in a database
// that gives tables no UUID ([viewStorageOwners]). 24.10 drops that table
// under the server's max_table_size_to_drop when DROP VIEW drops it, whatever
// the statement's SETTINGS say, and so does 26.11 in an Ordinary or a Memory
// database: there DROP VIEW of a view holding a row fails with code 359 on
// ".inner.<name>" on both lines. Dropped first, the storage leaves the view in
// system.tables, and measured on server 26.7.3.19 a SELECT from the view then
// fails with "Table ... does not exist. (UNKNOWN_TABLE)"; the DROP VIEW that
// follows removes it. A view created with TO <table> owns no storage,
// whatever its target is called, and neither does a table that took the name
// of a storage renamed away: each is a table, dropped after the views. Measured
// on 24.10 and 26.11, with the renamed storage dropped first, DROP VIEW leaves
// the table that holds the storage's former name. Where the storage was moved
// to another database, the cleanup cannot drop it first, and that table is
// dropped with the storage tables instead ([formerStorageTables]).
//
// The cleanup catalog's plan, which a scoped cleanup runs, and
// DropDatabaseRealm drop in this order too, from the same inventory
// ([readCleanupObjects]). DropDatabaseRealm is the stronger contract: it
// refuses rather than proceeding when catalog visibility cannot be proven,
// and it verifies that the database is empty afterwards.
//
// Identifiers cannot be bound as parameters; quoteIdent doubles an embedded
// backtick and backslash, so a name harvested from system.tables is the name
// the DROP removes and cannot break out of the quoted identifier. ClickHouse
// holds tables named t`q and a\b, and the renderer creates them, so the
// cleanup drops them like any other.
func (w *Writer) DropAllTables(ctx context.Context) error {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	objects, err := readCleanupObjects(ctx, w.db, "")
	if err != nil {
		return err
	}
	for _, object := range cleanupDropOrder(objects) {
		if err := w.ExecuteSQL(ctx, object.statement); err != nil {
			return err
		}
	}
	return nil
}

// readCleanupObjects reads [cleanupObjectsQuery] through q, over database, or
// over the connection's current database where database is empty. Each object
// comes with the statement that drops it, qualified with its database, and a
// materialized view's storage table with the view that owns it
// ([viewStorageRead.cleanupOwners]).
func readCleanupObjects(ctx context.Context, q dbreset.Querier, database string) ([]cleanupObject, error) {
	storages, err := readViewStorageObjects(ctx, q, database)
	if err != nil {
		return nil, err
	}
	owners, err := storages.cleanupOwners()
	if err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, cleanupObjectsQuery, database, database)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list objects to drop: %w", err)
	}
	defer rows.Close()

	var objects []cleanupObject
	for rows.Next() {
		var database, name, engine, createSQL string
		var dependentDatabases, dependentNames []string
		if err := rows.Scan(&database, &name, &engine, &createSQL, &dependentDatabases, &dependentNames); err != nil {
			return nil, fmt.Errorf("clickhouse: scan object to drop: %w", err)
		}
		dropKind, priority := cleanupDropKind(engine, createSQL)
		object := cleanupObject{
			database:  database,
			name:      name,
			statement: "DROP " + dropKind + " IF EXISTS " + quoteQualifiedIdent(database, name) + cleanupDropTail(),
			kind:      cleanupPlanKind(engine, dropKind),
			priority:  priority,
		}
		for index, dependent := range dependentNames {
			if index < len(dependentDatabases) && dependentDatabases[index] == database {
				object.dependents = append(object.dependents, dependent)
			}
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: iterate objects to drop: %w", err)
	}
	former := formerStorageTables(storages.objects)
	for index := range objects {
		if owner, found := owners[objects[index].name]; found {
			objects[index].priority = storagePriority
			objects[index].owner = owner
		}
		if _, found := former[objects[index].name]; found {
			objects[index].priority = storagePriority
		}
	}
	return objects, nil
}

// innerStoragePrefix and the UUID of a materialized view name the table the
// server creates for its rows in a database that gives the view a UUID, and
// ordinaryStoragePrefix and the view's name name it in a database that gives
// every object the UUID zeroUUID, Ordinary or Memory ([ownedViewStorage]).
const (
	innerStoragePrefix    = ".inner_id."
	ordinaryStoragePrefix = ".inner."
	zeroUUID              = "00000000-0000-0000-0000-000000000000"
)

// storagePriority ranks a materialized view's storage table before every
// view, so the cleanup drops it, under the drop settings, before the view.
// Measured on 24.10 under a server value of max_table_size_to_drop = 1, DROP
// VIEW of a materialized view holding a row fails with code 359 on its
// storage table whatever the statement's SETTINGS say, and DROP TABLE of the
// storage table under them runs, after which DROP VIEW runs too. 26.11 drops
// both in either order.
const storagePriority = -1

// cleanupDropKind returns the word DROP names an object of engine, created by
// createSQL, with, and the rank of its kind in the drop order: views, tables
// of the Dictionary engine, dictionaries, and every other table. A dictionary
// and a table of the Dictionary engine both report the engine Dictionary, and
// only the creation statement tells them apart.
func cleanupDropKind(engine, createSQL string) (string, int) {
	switch {
	case isDatabaseRealmViewEngine(engine):
		return "VIEW", 0
	case engine == "Dictionary" && classifyDatabaseRealmCreateStatement(createSQL) == databaseRealmObjectDictionary:
		return "DICTIONARY", 2
	case engine == "Dictionary":
		return "TABLE", 1
	default:
		return "TABLE", 3
	}
}

// cleanupPlanKind is the cleanup plan's name for the kind of an object of
// engine that DROP dropKind drops.
func cleanupPlanKind(engine, dropKind string) string {
	switch {
	case engine == "MaterializedView":
		return "materialized_view"
	case dropKind == "VIEW":
		return "view"
	case dropKind == "DICTIONARY":
		return "dictionary"
	default:
		return "table"
	}
}

// cleanupDropOrder orders objects so that each comes after every listed
// object that names it as a loading dependency, and otherwise by the rank of
// its kind and then by the listing's order. A dependent in another database
// is not listed and orders nothing: the server refuses that drop whatever the
// order, and its refusal names the dependent. Where no object is free, which a
// dependency cycle would mean, the next by rank goes first, so the server's
// refusal names the cycle.
func cleanupDropOrder(objects []cleanupObject) []cleanupObject {
	pending := slices.Clone(objects)
	slices.SortStableFunc(pending, func(a, b cleanupObject) int { return a.priority - b.priority })
	ordered := make([]cleanupObject, 0, len(pending))
	for len(pending) > 0 {
		next := slices.IndexFunc(pending, func(candidate cleanupObject) bool {
			return !slices.ContainsFunc(candidate.dependents, func(dependent string) bool {
				return slices.ContainsFunc(pending, func(other cleanupObject) bool { return other.name == dependent })
			})
		})
		next = max(next, 0)
		ordered = append(ordered, pending[next])
		pending = slices.Delete(pending, next, next+1)
	}
	return ordered
}

// resetObjectKinds are the words ResetObjects names each kind of object by.
var resetObjectKinds = map[databaseRealmObjectKind]string{
	databaseRealmObjectView:             "view",
	databaseRealmObjectMaterializedView: "materialized view",
	databaseRealmObjectLiveView:         "live view",
	databaseRealmObjectWindowView:       "window view",
	databaseRealmObjectDictionary:       "dictionary",
	databaseRealmObjectTable:            "table",
}

// ResetObjects lists what a reset of the database drops, through the query the
// realm reset a replay runs: every persistent object in it, sorted by name. A
// materialized view's storage table is left out, since it goes with the view,
// which is listed ([viewStorageOwners]); a user's table named like one is
// listed. The reset a rehearsal runs drops the views and tables of
// these. An object the realm reset cannot classify is named by its engine, and
// that reset refuses the database anyway. The scope is PostgreSQL's and is not
// read.
func (w *Writer) ResetObjects(ctx context.Context, _ dbreset.Scope) ([]dbreset.Object, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	database := w.schema
	if database == "" {
		if err := w.db.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&database); err != nil {
			return nil, fmt.Errorf("clickhouse: read current database: %w", err)
		}
	}
	storages, err := readViewStorageObjects(ctx, w.db, database)
	if err != nil {
		return nil, err
	}
	owners, err := storages.cleanupOwners()
	if err != nil {
		return nil, err
	}
	rows, err := w.db.QueryContext(ctx, databaseRealmObjectsQuery, database)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list persistent objects in database %q: %w", database, err)
	}
	defer rows.Close()
	var objects []dbreset.Object
	for rows.Next() {
		var object databaseRealmObject
		if err := rows.Scan(&object.name, &object.engine, &object.createSQL); err != nil {
			return nil, fmt.Errorf("clickhouse: scan persistent object in database %q: %w", database, err)
		}
		if _, storage := owners[object.name]; storage {
			continue
		}
		kind, known := resetObjectKinds[classifyDatabaseRealmObject(object.engine, object.createSQL)]
		if !known {
			kind = strings.ToLower(object.engine)
		}
		objects = append(objects, dbreset.Object{Kind: kind, Schema: database, Name: object.name})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: iterate persistent objects in database %q: %w", database, err)
	}
	return objects, nil
}

// DropDatabaseRealm removes every persistent object from the explicitly
// configured ClickHouse database. Unlike DropAllTables, this stronger cleanup
// contract does not depend on the connection's current database.
func (w *Writer) DropDatabaseRealm(ctx context.Context) error {
	if w.dryRun {
		return nil
	}
	if w.db == nil {
		return fmt.Errorf("no database connection")
	}
	if w.schema == "" {
		return fmt.Errorf("clickhouse: database-realm cleanup requires a configured database")
	}
	if slices.Contains(protectedClickHouseDatabases, w.schema) {
		return fmt.Errorf("clickhouse: refusing database-realm cleanup of protected database %q", w.schema)
	}
	if err := w.validateDatabaseRealmTarget(ctx); err != nil {
		return err
	}

	if _, err := w.listDatabaseRealmObjects(ctx); err != nil {
		return err
	}
	// The drops are the reset's own, in its order ([cleanupDropOrder]): the
	// listing above refuses an object the cleanup cannot classify, and the
	// inventory below says what each object needs dropped before it.
	objects, err := readCleanupObjects(ctx, w.db, w.schema)
	if err != nil {
		return err
	}
	for _, object := range cleanupDropOrder(objects) {
		if err := w.ExecuteSQL(ctx, object.statement); err != nil {
			return err
		}
	}

	if err := w.checkDatabaseRealmPrivileges(ctx); err != nil {
		return fmt.Errorf("clickhouse: verify database %q remains fully visible: %w", w.schema, err)
	}
	remaining, err := w.listDatabaseRealmObjects(ctx)
	if err != nil {
		return fmt.Errorf("clickhouse: verify database %q is empty: %w", w.schema, err)
	}
	if len(remaining) != 0 {
		return fmt.Errorf(
			"clickhouse: database-realm cleanup left persistent objects in %q: %s",
			w.schema,
			describeDatabaseRealmObjects(remaining),
		)
	}
	return nil
}

func (w *Writer) validateDatabaseRealmTarget(ctx context.Context) error {
	// The capability, not a version comparison. Parsing the banner against
	// 24.11 with a hand-rolled Sscanf outside core/platform/capability is one of
	// the five ad-hoc version gates stokaro/ptah#916 item 3 names, and the
	// resolver carries this one's threshold as capability.CheckGrantStatement.
	//
	// The direction that matters is the same either way: a server that cannot
	// answer is refused. What the capability changes is where the threshold
	// lives, and that a banner this file cannot parse takes the ladder's lower
	// arm and reaches the refusal below rather than producing a parse error --
	// the same decision with the reason the operator can act on.
	caps, version, err := w.realmCapabilities(ctx)
	if err != nil {
		return err
	}
	if !caps.Has(capability.CheckGrantStatement) {
		return fmt.Errorf(
			"clickhouse: refusing database-realm cleanup on server version %q: "+
				"ClickHouse 24.11 or newer is required to prove complete catalog visibility with CHECK GRANT",
			version,
		)
	}
	if err := w.checkDatabaseRealmPrivileges(ctx); err != nil {
		return err
	}

	var engine string
	if err := w.db.QueryRowContext(ctx, databaseRealmEngineQuery, w.schema).Scan(&engine); err != nil {
		return fmt.Errorf("clickhouse: inspect database %q: %w", w.schema, err)
	}
	if !slices.Contains(databaseRealmCleanupEngines, engine) {
		return fmt.Errorf(
			"clickhouse: refusing to clean database %q with unsupported engine %q",
			w.schema,
			engine,
		)
	}

	temporaryObjects, err := w.listTemporaryObjects(ctx)
	if err != nil {
		return err
	}
	if len(temporaryObjects) != 0 {
		return fmt.Errorf(
			"clickhouse: refusing database-realm cleanup while session-temporary objects exist: %q",
			temporaryObjects,
		)
	}
	return nil
}

func (w *Writer) checkDatabaseRealmPrivileges(ctx context.Context) error {
	query := chgrants.CheckCleanup(quoteIdent(w.schema))
	var granted uint8
	if err := w.db.QueryRowContext(ctx, query).Scan(&granted); err != nil {
		return fmt.Errorf("clickhouse: check database-realm cleanup privileges for %q: %w", w.schema, err)
	}
	if granted != 1 {
		return fmt.Errorf("clickhouse: database-realm cleanup requires %s on %s.*", chgrants.Cleanup, quoteIdent(w.schema))
	}
	if err := w.db.QueryRowContext(ctx, databaseRealmGlobalPrivilegesQuery).Scan(&granted); err != nil {
		return fmt.Errorf("clickhouse: check global catalog visibility: %w", err)
	}
	if granted != 1 {
		return fmt.Errorf(
			"clickhouse: database-realm cleanup requires SHOW DATABASES and SHOW TABLES on *.* " +
				"to prove that external dependencies are absent",
		)
	}
	return nil
}

func (w *Writer) listTemporaryObjects(ctx context.Context) ([]string, error) {
	rows, err := w.db.QueryContext(ctx, databaseRealmTemporaryObjectsQuery)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list session-temporary objects: %w", err)
	}
	defer rows.Close()

	var objects []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("clickhouse: scan session-temporary object: %w", err)
		}
		objects = append(objects, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: iterate session-temporary objects: %w", err)
	}
	return objects, nil
}

func (w *Writer) listDatabaseRealmObjects(ctx context.Context) ([]databaseRealmObject, error) {
	if err := w.rejectExternalDatabaseRealmDependencies(ctx); err != nil {
		return nil, err
	}
	rows, err := w.db.QueryContext(ctx, databaseRealmObjectsQuery, w.schema)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list persistent objects in database %q: %w", w.schema, err)
	}
	defer rows.Close()

	var objects []databaseRealmObject
	for rows.Next() {
		var object databaseRealmObject
		if err := rows.Scan(&object.name, &object.engine, &object.createSQL); err != nil {
			return nil, fmt.Errorf(
				"clickhouse: scan persistent object in database %q: %w",
				w.schema,
				err,
			)
		}
		object.kind = classifyDatabaseRealmObject(object.engine, object.createSQL)
		if object.kind == databaseRealmObjectUnknown {
			return nil, fmt.Errorf(
				"clickhouse: refusing to clean database %q: cannot safely classify "+
					"persistent object %q with engine %q and creation statement %q",
				w.schema,
				object.name,
				object.engine,
				object.createSQL,
			)
		}
		objects = append(objects, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf(
			"clickhouse: iterate persistent objects in database %q: %w",
			w.schema,
			err,
		)
	}
	return objects, nil
}

func (w *Writer) rejectExternalDatabaseRealmDependencies(ctx context.Context) error {
	var database string
	var name string
	var engine string
	err := w.db.QueryRowContext(
		ctx,
		databaseRealmExternalDependenciesQuery,
		w.schema,
	).Scan(&database, &name, &engine)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf(
			"clickhouse: inspect external dependencies on database %q: %w",
			w.schema,
			err,
		)
	}
	return fmt.Errorf(
		"clickhouse: refusing to clean database %q: external object %s with engine %q "+
			"may depend on the cleanup realm",
		w.schema,
		quoteQualifiedIdent(database, name),
		engine,
	)
}

func classifyDatabaseRealmObject(engine, createSQL string) databaseRealmObjectKind {
	createKind := classifyDatabaseRealmCreateStatement(createSQL)
	switch createKind {
	case databaseRealmObjectView:
		if engine == "View" {
			return createKind
		}
	case databaseRealmObjectMaterializedView:
		if engine == "MaterializedView" {
			return createKind
		}
	case databaseRealmObjectLiveView:
		if engine == "LiveView" {
			return createKind
		}
	case databaseRealmObjectWindowView:
		if engine == "WindowView" {
			return createKind
		}
	case databaseRealmObjectDictionary:
		if engine == "Dictionary" {
			return createKind
		}
	case databaseRealmObjectTable:
		if !isDatabaseRealmViewEngine(engine) {
			return createKind
		}
	}
	return databaseRealmObjectUnknown
}

func classifyDatabaseRealmCreateStatement(createSQL string) databaseRealmObjectKind {
	fields := strings.Fields(strings.ToUpper(createSQL))
	if len(fields) < 2 || fields[0] != "CREATE" {
		return databaseRealmObjectUnknown
	}

	objectIndex := 1
	if len(fields) >= 4 && fields[1] == "OR" && fields[2] == "REPLACE" {
		objectIndex = 3
	}
	if len(fields) <= objectIndex {
		return databaseRealmObjectUnknown
	}

	switch fields[objectIndex] {
	case "LIVE":
		if len(fields) > objectIndex+1 && fields[objectIndex+1] == "VIEW" {
			return databaseRealmObjectLiveView
		}
	case "MATERIALIZED":
		if len(fields) > objectIndex+1 && fields[objectIndex+1] == "VIEW" {
			return databaseRealmObjectMaterializedView
		}
	case "WINDOW":
		if len(fields) > objectIndex+1 && fields[objectIndex+1] == "VIEW" {
			return databaseRealmObjectWindowView
		}
	case "VIEW":
		return databaseRealmObjectView
	case "DICTIONARY":
		return databaseRealmObjectDictionary
	case "TABLE":
		return databaseRealmObjectTable
	}
	return databaseRealmObjectUnknown
}

func isDatabaseRealmViewEngine(engine string) bool {
	return slices.Contains([]string{"LiveView", "MaterializedView", "View", "WindowView"}, engine)
}

func describeDatabaseRealmObjects(objects []databaseRealmObject) string {
	descriptions := make([]string, 0, len(objects))
	for _, object := range objects {
		descriptions = append(descriptions, fmt.Sprintf("%s (%s)", object.name, object.engine))
	}
	return strings.Join(descriptions, ", ")
}

// SetDryRun toggles dry-run mode.
func (w *Writer) SetDryRun(dryRun bool) { w.dryRun = dryRun }

// IsDryRun reports whether dry-run mode is active.
func (w *Writer) IsDryRun() bool { return w.dryRun }

// realmCapabilities returns the set the realm gate reads, and the version string
// a refusal names.
//
// A caller that resolved the set already supplies it; one that did not gets it
// from the shared resolver rather than from a comparison written here. The
// banner is still read in the second case because the refusal names it, and a
// refusal that cannot say which server it refused is one an operator cannot act
// on.
func (w *Writer) realmCapabilities(ctx context.Context) (capability.Capabilities, string, error) {
	var version string
	if err := w.db.QueryRowContext(ctx, databaseRealmVersionQuery).Scan(&version); err != nil {
		return capability.Capabilities{}, "", fmt.Errorf("clickhouse: inspect server version: %w", err)
	}
	if w.caps.Len() > 0 {
		return w.caps, version, nil
	}
	return capability.ResolveServerVersion(platform.ClickHouse, version).Capabilities, version, nil
}
