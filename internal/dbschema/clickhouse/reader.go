package clickhouse

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chindexkey"
	"ptah.run/internal/chkey"
	"ptah.run/internal/chpolicy"
	"ptah.run/internal/chrefresh"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/chtype"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/precedence"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlrunner"
)

// Reader reads schema information from a ClickHouse server.
//
// It only queries system tables; it never holds an explicit transaction
// (ClickHouse's read consistency is per-query against the storage engine,
// and the system tables are MergeTree-backed views).
type Reader struct {
	db          sqlrunner.Runner
	schema      string
	wholeServer bool
	qualified   bool
	databases   []string
	caps        capability.Capabilities

	// version is what `SELECT version()` answered, e.g. "26.7.3.19", or empty
	// for a reader built without one. A failing catalog read names the server
	// that refused it from it (see [Reader.onServer]), and the workload entity
	// read asks the capability ladder whether this server holds any (see
	// [Reader.readWorkloadEntityState]). The RBAC reads do not branch on it:
	// they name only catalog columns the oldest declared line already has,
	// which is the simpler answer and the one that cannot drift.
	version string
}

// NewClickHouseReader creates a reader for the given database/schema.
// `schema` corresponds to the ClickHouse database name; if empty it
// defaults to `currentDatabase()` resolved on each query.
func NewClickHouseReader(db sqlrunner.Runner, schema string) *Reader {
	return NewClickHouseReaderWithCapabilities(db, schema, "", capability.ClickHouse24())
}

// NewClickHouseReaderWithCapabilities creates a ClickHouse reader whose role and
// grant reads are gated by the target's capabilities and whose diagnostics can
// name the server version.
//
// Roles and grants are read only under [capability.RoleManagement]. A caller
// whose preset does not carry it reads exactly what this reader read before RBAC
// existed: no system.roles query, no system.grants query, and empty Roles,
// RolesOutOfScope and Grants. That is the gate stokaro/ptah#1025 asks for, and
// it is a capability rather than a version check because whether Ptah manages
// ClickHouse RBAC on a given target is a decision about the target, not about
// which columns its catalog happens to have.
func NewClickHouseReaderWithCapabilities(
	db sqlrunner.Runner,
	schema,
	version string,
	caps capability.Capabilities,
) *Reader {
	return &Reader{db: db, schema: schema, caps: caps, version: version}
}

// ReadSchema is [Reader.ReadSchemaContext] under context.Background(), the
// context-free half of the pair [catalog.SchemaReader] declares. Prefer the
// Context form: only it can be told to stop.
func (r *Reader) ReadSchema() (*catalog.Database, error) {
	return r.ReadSchemaContext(context.Background())
}

// ReadSchemaContext returns tables, columns, CHECK constraints, data-skipping
// indexes, plain views and materialized views for the configured database,
// plus roles and grants when the target carries [capability.RoleManagement],
// and the row policies on its tables, as the ClickHouse owner's objects, when
// it carries [capability.RowLevelSecurity] and the run's selection does not
// leave every row policy out ([readscope.Owned]). The read includes server-wide SQL functions and
// leaves executable functions outside the description.
//
// A read whose context carries [readscope.Snapshot] refuses rather than report
// a part of the database as not inspected; see [snapshotRefusal].
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	if r.wholeServer {
		return r.readServer(ctx)
	}
	schema, err := r.readSchema(ctx)
	if err != nil {
		return nil, err
	}
	unmodeled, err := r.recordUnmodeledObjects(ctx, schema)
	if err != nil {
		return nil, err
	}
	hidden := chsecret.HiddenIn(schema)
	if !readscope.IsSnapshot(ctx) {
		if len(hidden) > 0 {
			objects := make([]string, len(hidden))
			for i, object := range hidden {
				objects[i] = object.String()
			}
			slog.Warn("clickhouse: the server hides parts of the definitions of these objects and returns "+chsecret.Hidden+
				" in their place, so a change there is neither seen nor planned, and a description written from this read holds "+
				chsecret.Hidden+" instead; "+chsecret.Advice(hidden), "database", r.schema, "objects", objects)
		}
		return schema, nil
	}
	for _, object := range hidden {
		reason := "the server hides it"
		if object.Credential {
			reason += "; " + chsecret.Hint
		}
		unmodeled = append(unmodeled, unreadPart{part: object.Name + ": " + strings.Join(object.Parts, " and "), reason: reason})
	}
	if err := snapshotRefusal(ctx, schema, unmodeled); err != nil {
		return nil, err
	}
	return schema, nil
}

func describedNames(schema *catalog.Database) map[string]bool {
	described := make(map[string]bool, len(schema.Tables)+len(schema.Views)+len(schema.MatViews))
	for _, d := range schema.Dictionaries {
		described[d.Name] = true
	}
	for _, table := range schema.Tables {
		described[table.Name] = true
	}
	for _, view := range schema.Views {
		described[view.Name] = true
	}
	for _, view := range schema.MatViews {
		described[view.Name] = true
	}
	return described
}

// recordUnmodeledObjects returns a part for each object the database holds that
// schema, the read of it, does not describe: a dictionary, a table whose
// engine the table read leaves out, such as Alias or TimeSeries, and a
// view-style object other than a view or a materialized
// view, such as a window view. The storage table of a materialized view and
// the table a refresh writes belong to the view, and Ptah's revision tables
// are its bookkeeping, which the read leaves out too; none is a part.
// Tables also receive an unread identity so comparison can check declarations
// against names the read did not describe.
func (r *Reader) recordUnmodeledObjects(ctx context.Context, schema *catalog.Database) ([]unreadPart, error) {
	dbName, err := r.resolveDatabaseName(ctx)
	if err != nil {
		return nil, err
	}
	described := describedNames(schema)
	rows, err := r.db.QueryContext(ctx, `SELECT name, engine FROM system.tables WHERE database = ? AND is_temporary = 0 ORDER BY name`, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list the objects of the database: %w", err)
	}
	defer rows.Close()
	var names []string
	engines := make(map[string]string)
	for rows.Next() {
		var name, engine string
		if err := rows.Scan(&name, &engine); err != nil {
			return nil, fmt.Errorf("clickhouse: list the objects of the database: %w", err)
		}
		if !described[name] && !revisiontable.IsNative(name) {
			names = append(names, name)
			engines[name] = engine
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: list the objects of the database: %w", err)
	}
	if len(names) == 0 {
		return nil, nil
	}

	storage, err := r.viewStorageTables(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read the storage of materialized views: %w", err)
	}
	storage, err = r.withRefreshesInto(ctx, dbName, storage, names)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: %w", err)
	}
	semantics := identifier.ForDialect(platform.ClickHouse)
	semantics.DefaultSchema = dbName
	builder := objectidentity.NewBuilder(semantics)
	// The detailed table read can already have recorded the table.
	// Keep its specific reason and report each name once.
	unread := make(map[string]string, len(schema.UnreadTables))
	for _, table := range schema.UnreadTables {
		unread[table.Identity.Name.Source] = table.Reason
	}
	var parts []unreadPart
	for _, name := range names {
		if storage.has(name) {
			continue
		}
		engine := engines[name]
		reason, recorded := unread[name]
		part := unmodeledPart(name, engine, reason)
		if reason == dictionaryReason || (!recorded && engine == "Dictionary") {
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{Kind: "dictionary", Name: name, Reason: part.reason, DefinitionIncomplete: true})
			slog.Warn("clickhouse: leaving out dictionary", "database", dbName, "name", name, "reason", part.reason)
		}
		parts = append(parts, part)
		if !recorded && engine != "Dictionary" && !strings.HasSuffix(engine, "View") {
			schema.UnreadTables = append(schema.UnreadTables, catalog.UnreadTable{
				Identity: builder.TablePartsVerbatim(dbName, name), Reason: part.reason,
			})
		}
	}
	return parts, nil
}

// readSchema is [Reader.ReadSchemaContext] without the snapshot refusal.
func (r *Reader) readSchema(ctx context.Context) (*catalog.Database, error) {
	dbName, err := r.resolveDatabaseName(ctx)
	if err != nil {
		return nil, err
	}

	connected, err := r.readDatabase(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if chpolicy.From(ctx).Cluster != "" {
		if connected == nil {
			return nil, fmt.Errorf("clickhouse: read database engine for cluster policy: %w", sql.ErrNoRows)
		}
		names := []string{dbName}
		if !r.qualified {
			names = append(names, "")
		}
		chpolicy.RecordDatabase(ctx, chengine.Name(connected.Engine), names...)
	}
	storage, err := r.viewStorageTables(ctx, dbName)
	if err != nil {
		return nil, err
	}
	server := r.serverDefaults(ctx)
	read, err := r.readTables(ctx, dbName, storage, server)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read tables: %w", err)
	}
	indexes, indexKnowledge, err := r.readSkippingIndexes(ctx, dbName, storage)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read indexes: %w", err)
	}
	indexes = withoutImplicitIndexes(indexes, read.indexes)
	views, securityLimits, err := r.readViews(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read views: %w", err)
	}
	matViews, viewLimits, err := r.readMaterializedViews(ctx, dbName, storage, server)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read materialized views: %w", err)
	}
	// Ptah's own revision tables are bookkeeping, not schema. Reported, they
	// read as tables no declaration has, and `migrations generate` planned a
	// DROP for both once a migration had been applied (stokaro/ptah#4029).
	// ClickHouse names are case-sensitive, so the names compare exactly:
	// Schema_Migrations is a table of the user's, and [Reader.recordUnmodeledObjects]
	// subtracts the same exact names.
	schema := revisiontable.WithoutTables(&catalog.Database{
		Tables:      read.tables,
		Constraints: read.constraints,
		Indexes:     indexes,
		Views:       views,
		MatViews:    matViews,
	}, revisiontable.IsNative)
	noteRedactedViews(schema)
	schema.ConnectedSchema = connected
	schema.UnreadTables = read.unread
	schema.Dictionaries = read.dictionaries
	schema.FeatureCoverage, err = observedCoverage(schema.Tables, indexKnowledge, append(viewLimits, securityLimits...))
	if err != nil {
		return nil, err
	}
	if err := r.readDatabaseRowPolicies(ctx, dbName, schema); err != nil {
		return nil, err
	}
	if !r.qualified {
		if err := r.readServerObjects(ctx, dbName, schema); err != nil {
			return nil, err
		}
	}
	return schema, nil
}

// readDatabaseRowPolicies adds the row policies of the database to schema, where
// the server has them and the run asks for them.
//
// Reading system.row_policies needs a privilege of its own, exactly as
// system.roles and system.grants do, so the same degradation applies: an account
// that may not see the access catalog keeps its description of everything else,
// and the row policies are recorded as not inspected rather than as none. The
// owner's comparison refuses to conclude "this policy is missing" from a read
// that admits it did not look, so a declared policy becomes an undecided addition
// instead of a CREATE nothing verified.
//
// A run whose selectors leave every row policy out, `*[type=policy]` for example,
// sends no query to the catalog at all; see [leaveRowPoliciesOut].
func (r *Reader) readDatabaseRowPolicies(ctx context.Context, dbName string, schema *catalog.Database) error {
	switch {
	case !r.caps.Has(capability.RowLevelSecurity):
		return nil
	case !readscope.Needs(ctx, readscope.Owned(chschema.RowPolicyKind)):
		return leaveRowPoliciesOut(schema)
	default:
		return r.readRowPolicyState(ctx, dbName, schema)
	}
}

// readDatabase reads the engine and the comment of database name, or nil where
// the server does not show the database to the account.
func (r *Reader) readDatabase(ctx context.Context, name string) (*catalog.Schema, error) {
	database := &catalog.Schema{Name: name}
	err := r.db.QueryRowContext(ctx, "SELECT engine_full, comment FROM system.databases WHERE name = ?", name).
		Scan(&database.Engine, &database.Comment)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read the engine of database %q: %w", name, err)
	}
	return database, nil
}

func (r *Reader) readServerObjects(ctx context.Context, dbName string, schema *catalog.Database) error {
	if err := r.readLambdas(ctx, schema); err != nil {
		return err
	}
	// Workload entities belong to the server, not to the database, and a
	// read reports them so a comparison can tell a declared entity from one
	// the server holds; the comparison, not the read, decides which of them
	// a declaration claims (see chcompare.WorkloadEntityService). A run whose
	// selectors leave them out, `*[type=workload_entity]`, sends no query to
	// either catalog.
	if readscope.Needs(ctx, readscope.Owned(chschema.WorkloadEntityKind)) {
		if err := r.readWorkloadEntityState(ctx, schema); err != nil {
			return err
		}
	}
	if err := r.readServerWideObjects(ctx, schema); err != nil {
		return err
	}
	// The roles come last: a role is described where a grant, a row policy or a
	// settings profile of the read names it.
	if r.caps.Has(capability.RoleManagement) {
		if err := r.readRBACInto(ctx, dbName, schema); err != nil {
			// An account that may not read the access catalog must not lose the
			// whole description over it. Reading system.roles and system.grants
			// needs a privilege reading a table does not, and the capability
			// preset is a statement about the SERVER -- it cannot know what the
			// connected account was granted. Measured on 26.7.3.19: an account
			// holding SELECT, SHOW TABLES and SHOW COLUMNS on one database gets
			// code 497 from both catalog queries, so without this branch every
			// ClickHouse read by such an account failed at exit 2 -- including
			// the read of a schema that declares no role at all, which has
			// always worked and has nothing to do with RBAC.
			//
			// Recording Role as not described is what makes the degradation
			// safe rather than silent. The comparator refuses to conclude "this
			// role is missing" from a read that admits it did not look, so a
			// declared role is reported as an undecided addition instead of
			// planned as a CREATE ROLE nothing verified. Nothing destructive
			// can follow: both role and grant removal are decided from live
			// rows, and there are none.
			if !isAccessDenied(err) {
				return err
			}
			schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(coverage.Role), coverage.Refused(coverage.RoleMembership))
		}
	}
	return nil
}

// leaveRowPoliciesOut records in schema that the run left the row policies
// out by its own selection, without reading system.row_policies: the model as
// not inspected, and the common `not-described policy` record, outside the
// run's scope and configured by it. The records are the ones a refused read
// makes, with another reason, and they do the same work: a comparison
// concludes nothing about a policy from a read that says it did not look, and
// a document exported from the read carries the record in its header, so a
// plan from that document, run by an account that sees the policies, keeps
// them rather than dropping every one.
//
// Without the header record, an export of a read that skipped the catalog
// declares no policy and claims every one.
func leaveRowPoliciesOut(schema *catalog.Database) error {
	known, err := chschema.RowPolicyCoverage(schemaext.Observed,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: rowPoliciesLeftOutReason}, nil)
	if err != nil {
		return err
	}
	schema.NotDescribed = schema.NotDescribed.With(coverage.Object{
		Kind: coverage.Policy, Reason: coverage.OutsideScope, Provenance: coverage.Configured,
	})
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known)
	return err
}

// readRowPolicyState adds the row policies of the database to schema: the
// ones the read describes as feature objects, a coverage record for each it
// cannot, and the definitions of those on a relation as planning context,
// which no comparison reads and a rollback recreates (see readRowPolicies).
// An account refused system.row_policies leaves the policies not inspected.
func (r *Reader) readRowPolicyState(ctx context.Context, dbName string, schema *catalog.Database) error {
	held, kept := make(map[string]bool, len(schema.Tables)), make(map[string]bool)
	for _, table := range schema.Tables {
		held[table.Name] = true
		// A plan keeps such a table where nothing declares it, and its policies
		// with it.
		kept[table.Name] = table.KeptUndeclared != ""
	}
	read, readErr := r.readRowPolicies(ctx, dbName, func(table string) bool { return held[table] }, func(table string) bool { return kept[table] })
	if readErr != nil && !isAccessDenied(readErr) {
		return fmt.Errorf("clickhouse: read row policies: %w", readErr)
	}
	policies, err := schemaext.NewObjects(read.policies...)
	if err != nil {
		return err
	}
	if schema.FeatureObjects, err = schema.FeatureObjects.Merge(policies); err != nil {
		return err
	}
	definitions, err := schemaext.NewObjects(read.definitions...)
	if err != nil {
		return err
	}
	if schema.PlanningContextObjects, err = schema.PlanningContextObjects.Merge(definitions); err != nil {
		return err
	}
	known, err := rowPolicyCoverage(readErr, read.unread)
	if err != nil {
		return err
	}
	if readErr != nil {
		// The refusal is also a record of the common vocabulary, which every
		// writer puts in the header of the document it exports and the owner
		// reads back as a limit on its claim (Provider.CoverageLimits). Without
		// it an HCL or SQL export of this read declares no policy and claims
		// every one, and applying it drops the policies the server holds.
		schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(coverage.Policy))
	}
	schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(known)
	return err
}

// viewTables is what a read knows of the tables the server keeps for the
// materialized views of a database.
type viewTables struct {
	// owned holds the tables the database had when the read listed them.
	owned map[string]bool
	// refreshed recognizes the tables a refresh of each view writes, which the
	// read meets or not depending on when it looks.
	refreshed []refreshTables
	// created names, for each view, the table the server created for its rows,
	// whatever that table is called by now.
	created map[string]string
	// rows holds, for each view that keeps its own rows, the stored statement
	// of the table that holds them ([viewStorageRead.rowStatements]).
	rows map[string]string
}

// has reports whether the server keeps the table name for a materialized view.
func (t viewTables) has(name string) bool {
	return t.owned[name] || slices.ContainsFunc(t.refreshed, func(refresh refreshTables) bool { return refresh.has(name) })
}

// viewStorageTables names the tables of dbName the server keeps for its
// materialized views: the storage of each view that owns one, and the tables a
// refresh of each view writes. The table read and the index read leave them
// out.
//
// A materialized view declared with a storage clause rather than a TO target
// owns a real MergeTree table, and that table is in the same database with the
// same engine as a table the user declared. Measured on server 26.7.3.19,
// creating two materialized views left system.tables reporting
// ".inner_id.<uuid>" MergeTree rows next to "users", so the table read has to
// subtract them or every materialized view arrives as a table nobody declared
// -- and, once planning followed, as a DROP TABLE for the storage of a view
// the desired schema still asks for.
//
// Which table that is, is decided per view the way the cleanup decides it
// ([viewStorageOwners]): from the view's stored statement, which carries a TO
// target for a view that owns no storage and the UUID of its storage for one
// that does. A name is not enough. A leading dot is legal in a quoted
// ClickHouse name, and measured on 24.10 and 26.11 both accept
//
//	CREATE TABLE `.inner_id.<uuid>` (x UInt64) ENGINE = MergeTree ORDER BY x
//	CREATE MATERIALIZED VIEW mvc UUID '<uuid>' TO `.inner_id.<uuid>` AS SELECT x FROM src
//
// so the table a view writes TO can carry the name the server would give the
// view's storage, and it is the user's table. A table can also take the name
// of a storage that was renamed away, and the storage keeps its UUID under its
// new name. Subtracted by name, each is missing from the read, a plan creates
// a table that exists, and a plan never removes one the declaration dropped.
//
// A refreshable view adds tables while a refresh runs. The refresh writes
// into ".tmp.inner_id.<the view's uuid>" and then exchanges it with the view's
// target. The view's storage and a TO target both get this table.
// Measured on 26.9.21.9 and 24.10.4.191, the table is a MergeTree table with
// its own UUID. A refresh that succeeds removes it; measured on 24.10 under a
// server drop limit, a refresh that fails leaves it holding rows until the
// view is dropped, and the cleanup drops it with the view
// ([viewStorageOwners]). The server creates it with CREATE OR REPLACE, which
// writes a table of a third name first: measured on 24.10, 26.3 and 26.12, a
// read during a refresh lists `_tmp_replace_<hash>_<random>` with the engine
// of the view's storage. A read that meets either table reports one nobody
// declared, and a read that catches it while it is being created refuses its
// empty engine. The read of the tables runs after this one, so it recognizes
// them by what the view's UUID derives rather than by a name listed here
// ([refreshTablesOf]).
//
// A session that may not set [storageUUIDSettings] reads without it, and the
// storage of each view is then the table under the name the server gave it.
// The read drops nothing, so a read-only user can still describe a database,
// and it warns, naming each view whose storage it knows only by that name
// ([viewStorageRead.nameOnlyViews]); the cleanup refuses there instead
// ([viewStorageRead.cleanupOwners]).
func (r *Reader) viewStorageTables(ctx context.Context, dbName string) (viewTables, error) {
	read, err := readViewStorageObjects(ctx, r.db, dbName)
	if err != nil {
		return viewTables{}, err
	}
	if views := read.nameOnlyViews(); len(views) > 0 {
		slog.Warn("clickhouse: the session refused show_table_uuid_in_table_create_query_if_not_nil, so the read takes "+
			"the storage of these materialized views by the name the server gave it; a table under that name may be "+
			"another table, and a storage renamed away is read as a table",
			"database", dbName, "views", views, "error", read.refused)
	}
	tables := viewTables{owned: make(map[string]bool), created: make(map[string]string), rows: read.rowStatements()}
	for table := range viewStorageOwners(read.objects) {
		tables.owned[table] = true
	}
	for _, object := range read.objects {
		if refresh, writes := refreshTablesOf(object); writes {
			tables.refreshed = append(tables.refreshed, refresh)
		}
		if object.engine == "MaterializedView" {
			tables.created[object.name] = createdStorage(object)
		}
	}
	return tables, nil
}

// withRefreshesInto returns storage with the tables that views of other
// databases write in dbName, for a listing of dbName that names a table a
// refresh could have written and storage does not account for. Any other
// listing needs no answer about other databases, and costs no query.
func (r *Reader) withRefreshesInto(ctx context.Context, dbName string, storage viewTables, listed []string) (viewTables, error) {
	if !slices.ContainsFunc(listed, func(name string) bool { return refreshTableName(name) && !storage.has(name) }) {
		return storage, nil
	}
	incoming, err := r.refreshesInto(ctx, dbName)
	if err != nil {
		return viewTables{}, err
	}
	storage.refreshed = slices.Concat(storage.refreshed, incoming)
	return storage, nil
}

// refreshesInto returns the tables of dbName that a refresh of a view in
// another database writes. A refreshable view with a TO target in dbName
// writes them beside the target, so a read of dbName meets tables no view of
// it accounts for. Their names carry the UUID of the view alone, so every
// refreshable view of the server is listed, whatever its target.
//
// A session that may not read system.view_refreshes, or a server without it,
// lists none, and such a table is then read like any other.
func (r *Reader) refreshesInto(ctx context.Context, dbName string) ([]refreshTables, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT toString(uuid)
		FROM system.view_refreshes
		WHERE database != ?
	`, dbName)
	if isAccessDenied(err) || isUnknownTable(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the refreshable views of the other databases: %w", err)
	}
	defer rows.Close()
	var tables []refreshTables
	for rows.Next() {
		var view string
		if err := rows.Scan(&view); err != nil {
			return nil, err
		}
		if view != zeroUUID {
			tables = append(tables, refreshTablesIn(dbName, view))
		}
	}
	return tables, rows.Err()
}

// refreshTablePrefix and the UUID of a refreshable materialized view name the
// table a refresh writes before it exchanges it with the view's target.
const refreshTablePrefix = ".tmp.inner_id."

func (r *Reader) resolveDatabaseName(ctx context.Context) (string, error) {
	if r.schema != "" {
		return r.schema, nil
	}
	var name string
	if err := r.db.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&name); err != nil {
		return "", fmt.Errorf("clickhouse: resolve current database: %w", err)
	}
	return name, nil
}

// readTables reads the tables of dbName but those in storage
// ([Reader.viewStorageTables]), and the CHECK constraints their CREATE TABLE
// statements list.
//
// The server facts are read after the table rows are closed. The reader may
// run on one connection, and a query sent on it while rows are open waits
// forever once the driver refuses it: database/sql closes the connection and
// waits for the open rows to release it. Measured on 26.11: a read of
// system.server_settings inside the loop over the rows hung one apply in three.
func (r *Reader) readTables(ctx context.Context, dbName string, storage viewTables, server serverDefaults) (tableRead, error) {
	columnsByTable, err := r.readColumnsByTable(ctx, dbName)
	if err != nil {
		return tableRead{}, fmt.Errorf("clickhouse: read columns: %w", err)
	}
	listed, unread, err := r.listTables(ctx, dbName, storage)
	if err != nil {
		return tableRead{}, err
	}
	read := tableRead{unread: unread, indexes: make(map[string][]string, len(listed))}
	for _, row := range listed {
		if strings.HasPrefix(row.createQuery, "CREATE DICTIONARY") {
			dictionary, err := chdictionary.Parse(row.createQuery)
			if err != nil || dictionary.Name != row.name || dictionary.Schema != "" && dictionary.Schema != dbName {
				semantics := identifier.ForDialect(platform.ClickHouse)
				semantics.DefaultSchema = dbName
				read.unread = append(read.unread, catalog.UnreadTable{Identity: objectidentity.NewBuilder(semantics).TablePartsVerbatim(dbName, row.name), Reason: dictionaryReason})
				continue
			}
			dictionary.Schema = ""
			read.dictionaries = append(read.dictionaries, dictionary)
			continue
		}
		row = withStatedKeys(row, columnsByTable[row.name])
		t := catalog.Table{Name: row.name, Type: "TABLE", Comment: row.comment, KeptUndeclared: keptUndeclared(row.engine())}
		t.Columns = columnsByTable[row.name]
		types := make(map[string]string, len(t.Columns))
		for _, column := range t.Columns {
			types[column.Name] = column.DataType
		}
		t.Facets, err = observedTableSettings(tableName{database: dbName, table: row.name}, row.engineFull, row.sortingKey, row.primaryKey, row.partitionKey, row.samplingKey, types, server)
		if err != nil {
			return tableRead{}, fmt.Errorf("table %q: %w", row.name, err)
		}
		checks, indexes, err := withTableElements(&t, row.createQuery)
		if err != nil {
			return tableRead{}, fmt.Errorf("table %q: %w", row.name, err)
		}
		read.tables = append(read.tables, t)
		read.constraints = append(read.constraints, checks...)
		read.indexes[row.name] = indexes
	}
	return read, nil
}

// withStatedKeys returns row with the keys its engine clause states and
// system.tables leaves out, and marks the columns of such a primary key among
// columns. Measured on 24.10 and 26.12, the server fills primary_key and
// is_in_primary_key for a table of EmbeddedRocksDB and not for one of Redis,
// and partition_key for no table of S3. A MergeTree table has every key in
// system.tables.
func withStatedKeys(row tableRow, columns []catalog.Column) tableRow {
	if chresolve.IsMergeTree(row.engine()) {
		return row
	}
	clauses := chengine.Stored(row.engineFull)
	row.partitionKey = cmp.Or(row.partitionKey, clauses.PartitionBy)
	if row.primaryKey != "" || clauses.PrimaryKey == "" {
		return row
	}
	row.primaryKey = clauses.PrimaryKey
	names := make([]string, 0, len(columns))
	for _, column := range columns {
		names = append(names, column.Name)
	}
	keys := chkey.KeyColumns(clauses.PrimaryKey, names)
	for i := range columns {
		columns[i].IsPrimaryKey = keys[columns[i].Name]
	}
	return row
}

// keptUndeclared is why a plan does not drop a table of engine that the desired
// state does not declare, or "" for an engine that stores its rows on the
// server ([chengine.StoresRows]). A table of any other engine is a queue, an
// address or a proxy, which people create beside the schema of a database, so
// its absence from a schema file says nothing about it.
func keptUndeclared(engine string) string {
	if chengine.StoresRows(engine) {
		return ""
	}
	return fmt.Sprintf("the schema does not declare it, and Ptah drops no table of the engine %s for that reason; "+
		"declare the table, or drop it by hand", engine)
}

// tableRead is what one read of the tables of a database establishes.
type tableRead struct {
	dictionaries []schemaext.Dictionary
	tables       []catalog.Table
	// unread are the tables the read leaves out, with the reason for each.
	unread []catalog.UnreadTable
	// constraints are the CHECK constraints of the tables.
	constraints []catalog.Constraint
	// indexes names, for each table, the skipping indexes its CREATE TABLE
	// lists.
	indexes map[string][]string
}

const redactedViewReason = "ClickHouse redacted a literal in the view query; its value could not be inspected"

func noteRedactedViews(schema *catalog.Database) {
	for _, view := range schema.Views {
		if chsecret.Hides(view.Body) {
			noteRedactedView(schema, "view", view.Schema, view.Name)
		}
	}
	for _, view := range schema.MatViews {
		if chsecret.Hides(view.Body) {
			noteRedactedView(schema, "materialized view", view.Schema, view.Name)
		}
	}
}

func noteRedactedView(schema *catalog.Database, kind, owner, name string) {
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
		Kind: kind, Name: name, Schema: owner, Reason: redactedViewReason, DefinitionIncomplete: true,
	})
}

// tableRow is one row of the read of system.tables.
type tableRow struct {
	name, comment, sortingKey, primaryKey              string
	engineFull, partitionKey, samplingKey, createQuery string
}

// engine is the name of the table's engine, or "" where the server prints none.
func (r tableRow) engine() string { return chengine.Name(chengine.Stored(r.engineFull).Engine) }

// readTableEnginesPredicate is the condition on system.tables of the tables the
// reader reads. The writer's cleanup catalog lists the tables it leaves out, so
// a cleanup plan names every table DropAllTables drops; one predicate keeps the
// two from disagreeing when an engine joins the reader.
//
// A table is read by the engine clause the server prints for it, on whatever
// engine. The ones left out are a table created AS a table function, for which
// the server prints no engine, and the engines whose table is not the columns
// its statement declares; see [unreadReason].
const readTableEnginesPredicate = `
	engine LIKE '%MergeTree'
	OR engine_full != ''
	AND engine NOT LIKE '%View'
	AND engine NOT IN ('Alias', 'Dictionary', 'TimeSeries')
`

const dictionaryReason = "the source or clauses are outside the supported dictionary grammar"

// unreadReason says why the read leaves out the table of row, which is no view,
// and is empty for a table [readTableEnginesPredicate] takes. Without a record, a
// declaration of such a table reads as one the database lacks, and the plan
// creates it again on every run.
func unreadReason(row tableRow) string {
	engine := row.engine()
	switch {
	case strings.HasPrefix(row.createQuery, "CREATE DICTIONARY"):
		return dictionaryReason
	case slices.Contains([]string{"Alias", "Dictionary", "TimeSeries"}, engine):
		return fmt.Sprintf("Ptah does not read a table of the engine %s", engine)
	case engine == "" && !statesEngine(row.createQuery):
		return "the server states no engine for it, as for a table created AS a table function"
	}
	return ""
}

// statesEngine reports whether statement, a stored CREATE TABLE, has an ENGINE
// clause after the list of columns.
func statesEngine(statement string) bool {
	tokens := chengine.Tokens(statement)
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.MatchIdentifierValue("ENGINE") && i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("="):
			return true
		}
	}
	return false
}

// listTables lists the tables of dbName the read describes, leaving out the
// tables in storage, and records the ones it leaves out for a reason of its own.
func (r *Reader) listTables(ctx context.Context, dbName string, storage viewTables) ([]tableRow, []catalog.UnreadTable, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT name, comment, sorting_key, primary_key,
		       engine_full, partition_key, sampling_key, create_table_query
		FROM system.tables
		WHERE database = ?
		  AND is_temporary = 0
		  AND engine NOT LIKE '%View'
		ORDER BY name
	`, dbName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var listed []tableRow
	var names []string
	for rows.Next() {
		var row tableRow
		if err := rows.Scan(
			&row.name, &row.comment, &row.sortingKey, &row.primaryKey,
			&row.engineFull, &row.partitionKey, &row.samplingKey, &row.createQuery,
		); err != nil {
			return nil, nil, err
		}
		listed = append(listed, row)
		names = append(names, row.name)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	storage, err = r.withRefreshesInto(ctx, dbName, storage, names)
	if err != nil {
		return nil, nil, err
	}
	// An unqualified name is one of the connection's database, which the
	// comparison's names say too.
	semantics := identifier.ForDialect(platform.ClickHouse)
	semantics.DefaultSchema = dbName
	identities := objectidentity.NewBuilder(semantics)
	var read []tableRow
	var unread []catalog.UnreadTable
	for _, row := range listed {
		if storage.has(row.name) {
			continue
		}
		if reason := unreadReason(row); reason != "" && reason != dictionaryReason {
			unread = append(unread, catalog.UnreadTable{Identity: identities.TablePartsVerbatim("", row.name), Reason: reason})
			continue
		}
		read = append(read, row)
	}
	return read, unread, nil
}

// serverDefaults returns the server facts of one read under ctx.
func (r *Reader) serverDefaults(ctx context.Context) serverDefaults {
	return serverDefaults{
		nullableKey: sync.OnceValues(func() (bool, error) { return r.serverAllowsNullableKey(ctx) }),
		replicas:    sync.OnceValues(func() (chschema.ReplicaDefaults, error) { return r.serverReplicaDefaults(ctx) }),
	}
}

// serverReplicaDefaults reads the server's default_replica_path and
// default_replica_name, the Keeper path and replica name a Replicated MergeTree
// engine declared without them takes. Both lines Ptah supports list them in
// system.server_settings: measured on 24.10 and 26.11, where getServerSetting
// exists on 26.11 alone. A server that lists neither has none to give.
func (r *Reader) serverReplicaDefaults(ctx context.Context) (chschema.ReplicaDefaults, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT name, value FROM system.server_settings WHERE name IN ('default_replica_path', 'default_replica_name')")
	if err != nil {
		return chschema.ReplicaDefaults{}, err
	}
	defer rows.Close()
	var defaults chschema.ReplicaDefaults
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return chschema.ReplicaDefaults{}, err
		}
		switch name {
		case "default_replica_path":
			defaults.Path = value
		case "default_replica_name":
			defaults.Name = value
		}
	}
	if err := rows.Err(); err != nil {
		return chschema.ReplicaDefaults{}, err
	}
	return defaults, nil
}

// serverAllowsNullableKey reads the server's merge_tree default of
// allow_nullable_key, which a table that states no value of its own runs with.
// A server that lists no such setting has none to turn on.
func (r *Reader) serverAllowsNullableKey(ctx context.Context) (bool, error) {
	var value string
	err := r.db.QueryRowContext(ctx, "SELECT value FROM system.merge_tree_settings WHERE name = 'allow_nullable_key'").Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return chkey.AllowsNullableKey("allow_nullable_key = " + value), nil
}

// readViews reads the plain views of one database. It returns the views whose
// security clause it cannot describe beside them; see viewSecurities.
func (r *Reader) readViews(ctx context.Context, dbName string) ([]catalog.View, []schemaext.SubjectCoverage, error) {
	views, stored, err := r.readViewRows(ctx, dbName)
	if err != nil || len(views) == 0 {
		return views, nil, err
	}
	statements := make([]string, len(views))
	for i, view := range stored {
		statements[i] = view.statement
		columns, err := r.plainViewColumns(ctx, view)
		if err != nil {
			return nil, nil, fmt.Errorf("read columns of view %q: %w", views[i].Name, err)
		}
		if columns != nil {
			if views[i].Facets, err = observedViewStorage(columns); err != nil {
				return nil, nil, err
			}
		}
	}
	limits, err := r.readViewSecurity(ctx, views, statements)
	if err != nil {
		return nil, nil, err
	}
	return views, limits, nil
}

// readViewRows lists the plain views of dbName with the statement each was
// stored as, in the same order. It leaves out the view a plan makes to ask the
// server a question ([chast.ProbeViewSecurity]), which only an interrupted plan
// leaves behind, as the read leaves out Ptah's revision tables. The next plan
// that asks drops it, so a comparison must not plan a second DROP. A snapshot
// refuses a database that holds one ([Reader.unmodeledObjects]).
//
// A query is read without its credentials on every line. 26.12 hides them all in
// the query, and 24.10 prints the ones in the address of url('http://u:p@host/').
func (r *Reader) readViewRows(ctx context.Context, dbName string) ([]catalog.View, []storedView, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT name, as_select, comment, create_table_query
		FROM system.tables
		WHERE database = ?
		  AND is_temporary = 0
		  AND engine = 'View'
		ORDER BY name
	`, dbName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var views []catalog.View
	var statements []storedView
	for rows.Next() {
		view := catalog.View{CheckOption: "NONE"}
		var statement string
		if err := rows.Scan(&view.Name, &view.Body, &view.Comment, &statement); err != nil {
			return nil, nil, err
		}
		if view.Name == chast.ProbeViewSecurityName {
			continue
		}
		statements = append(statements, storedView{statement: statement, query: view.Body})
		if !r.qualified {
			view.Body, err = sqlqualifier.LocalViewBody(view.Body, "clickhouse", dbName, chcolumn.UnquoteIdentifier)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("view %q: %w", view.Name, err)
		}
		view.Body, view.LoginDigests = chsecret.Hide(view.Body), chsecret.LoginDigests(view.Body)
		views = append(views, view)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return views, statements, nil
}

// readMaterializedViews reads the materialized views of one database.
//
// The definition comes from system.tables.as_select, the same column the plain
// view read uses. Measured on server 26.7.3.19, as_select carries the SELECT
// alone -- no storage clause and no POPULATE. Local database qualifiers are
// removed from it, as they are from a plain view, so a description can be
// applied on another database with the same schema.
//
// A refreshable view's REFRESH EVERY|AFTER schedule is read as the
// ClickHouse owner's observation, attached as a facet. It comes from
// create_table_query, the only place it survives: system.tables.as_select is
// byte-identical for a plain view and a refreshable one (stokaro/ptah#1802).
// The schedule is read only for a view system.view_refreshes lists, so a plain
// view whose body happens to contain the word cannot acquire one. A
// refreshable view whose clause this reader cannot read gets no observation
// and a refresh limit naming it, so its schedule is reported unknown rather
// than absent: a schedule read as absent would plan a replacement that drops
// the view's rows. When the account may not read system.view_refreshes, or the
// server has no such table, every view's schedule is reported uninspected for
// the same reason, with a reason that says which, and the rest of the read
// goes on.
//
// A view created with `TO <target table>` gets the target as the ClickHouse
// owner's observation, and a view that states an engine gets that engine and
// its clauses. A view with the default storage, `ENGINE = MergeTree ORDER BY
// tuple()`, gets neither, and a view whose clause could not be read gets a
// limit that says so; see viewStorages. Whose rights the view runs with is an
// observation too; see viewSecurities.
func (r *Reader) readMaterializedViews(ctx context.Context, dbName string, tables viewTables, server serverDefaults) ([]catalog.MaterializedView, []schemaext.SubjectCoverage, error) {
	views, stored, err := r.readMaterializedViewRows(ctx, dbName)
	if err != nil || len(views) == 0 {
		return views, nil, err
	}
	storages, limits, err := r.viewStorages(ctx, dbName, views, stored, tables, server)
	if err != nil {
		return nil, nil, err
	}
	for i, storage := range storages {
		if storage == nil {
			continue
		}
		if views[i].Facets, err = observedViewStorage(storage); err != nil {
			return nil, nil, fmt.Errorf("storage of %s: %w", views[i].Name, err)
		}
	}
	securityLimits, err := r.readMaterializedViewSecurity(ctx, views, stored)
	if err != nil {
		return nil, nil, err
	}
	limits = append(limits, securityLimits...)
	refreshable, err := r.readRefreshableViews(ctx, dbName)
	if err != nil {
		if !isAccessDenied(err) && !isUnknownTable(err) {
			return nil, nil, fmt.Errorf("read system.view_refreshes: %w", err)
		}
		reason := refreshesRefusedReason
		if isUnknownTable(err) {
			reason = refreshesMissingReason
		}
		return views, append(limits, refreshLimits(views, schemaext.Knowledge{State: schemaext.Uninspected, Reason: reason})...), nil
	}
	for i := range views {
		if !refreshable[views[i].Name] {
			continue
		}
		schedule := chrefresh.ParseCreateQuery(stored[i].statement)
		if schedule == nil {
			limits = append(limits, refreshLimits(views[i:i+1], schemaext.Knowledge{State: schemaext.Unrepresentable,
				Reason: "the refresh clause of the stored CREATE statement could not be read"})...)
			continue
		}
		if !r.qualified {
			schedule.DependsOn = localDependencies(schedule.DependsOn, dbName)
		}
		refresh, err := observedRefresh(*schedule)
		if err != nil {
			return nil, nil, fmt.Errorf("refresh schedule of %s: %w", views[i].Name, err)
		}
		if views[i].Facets, err = views[i].Facets.Merge(refresh); err != nil {
			return nil, nil, fmt.Errorf("refresh schedule of %s: %w", views[i].Name, err)
		}
	}
	return views, limits, nil
}

// localDependencies returns the views a refresh schedule depends on, each
// one in database written without the database, as the view's body is. The
// server stores every dependency qualified, `DEPENDS ON db.mv_a`, so without
// it a checkpoint names the shadow database it read, and an apply of the
// checkpoint into another database refreshes after a view of the shadow's.
// A dependency in another database keeps its qualifier.
func localDependencies(dependencies []string, database string) []string {
	local := make([]string, 0, len(dependencies))
	for _, dependency := range dependencies {
		qualifier, name, found := chrefresh.SplitDependency(dependency)
		if decoded, ok := chcolumn.UnquoteIdentifier(qualifier); found && ok && decoded == database {
			dependency = name
		}
		local = append(local, dependency)
	}
	return local
}

// readMaterializedViewRows lists the materialized views of dbName with the
// statement and the query each was stored as, in the same order.
func (r *Reader) readMaterializedViewRows(ctx context.Context, dbName string) ([]catalog.MaterializedView, []storedView, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT name, as_select, comment, create_table_query
		FROM system.tables
		WHERE database = ?
		  AND is_temporary = 0
		  AND engine = 'MaterializedView'
		ORDER BY name
	`, dbName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var views []catalog.MaterializedView
	var stored []storedView
	for rows.Next() {
		var view catalog.MaterializedView
		var statement string
		if err := rows.Scan(&view.Name, &view.Body, &view.Comment, &statement); err != nil {
			return nil, nil, err
		}
		if view.Name == chast.ProbeViewSecurityName {
			continue
		}
		stored = append(stored, storedView{statement: statement, query: view.Body})
		if !r.qualified {
			view.Body, err = sqlqualifier.LocalViewBody(view.Body, "clickhouse", dbName, chcolumn.UnquoteIdentifier)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("materialized view %q: %w", view.Name, err)
		}
		view.Body, view.LoginDigests = chsecret.Hide(view.Body), chsecret.LoginDigests(view.Body)
		views = append(views, view)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return views, stored, nil
}

func (r *Reader) readColumnsByTable(ctx context.Context, dbName string) (map[string][]catalog.Column, error) {
	// is_in_primary_key is what makes a read of a MergeTree table describable
	// again. Without it every column reads as non-key, which has two visible
	// consequences and one root cause (stokaro/ptah#1603): a declaration
	// carrying `primary="true"` differs from its own table on every comparison,
	// so `ALTER TABLE ... MODIFY COLUMN` is re-planned forever; and the
	// renderer, which falls back to the primary-key columns for the ORDER BY a
	// MergeTree engine requires, has nothing to fall back to, so `ptah db read`
	// cannot render the schema it just read.
	rows, err := r.db.QueryContext(ctx, `
		SELECT table, name, type, default_kind, default_expression, position, comment,
		       is_in_primary_key
		FROM system.columns
		WHERE database = ?
		ORDER BY table, position
	`, dbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columnsByTable := make(map[string][]catalog.Column)
	for rows.Next() {
		var (
			tableName                                         string
			name, dataType, defaultKind, defaultExpr, comment string
			position                                          int
			inPrimaryKey                                      uint8
		)
		if err := rows.Scan(
			&tableName, &name, &dataType, &defaultKind, &defaultExpr, &position, &comment, &inPrimaryKey,
		); err != nil {
			return nil, err
		}
		// The parser asks the same question of a declared type, so a column
		// reads as nullable here exactly when its declaration does.
		nullable := "NO"
		if chtype.AdmitsNull(dataType) {
			nullable = "YES"
		}
		col := catalog.Column{
			Name:     name,
			DataType: dataType,
			// The catalog answers with ClickHouse's own type name, and the
			// portable mapping uses some of those names for something else: a
			// declared DATETIME becomes DateTime64(3), which is millisecond
			// precision and eight bytes rather than second precision and four
			// (stokaro/ptah#2142).
			TypeIsDeclaredText: true,
			ColumnType:         dataType,
			IsNullable:         nullable,
			IsPrimaryKey:       inPrimaryKey != 0,
			OrdinalPosition:    position,
			// Without the comment a column that declares one differs from
			// its own table on every comparison.
			Comment: comment,
		}
		// A ClickHouse column takes its value from one of DEFAULT,
		// MATERIALIZED, ALIAS and EPHEMERAL. Only DEFAULT is a default in the
		// sense the other dialects have; the other kinds are read as the
		// column's generated kind and expression, which the comparison and
		// the planner read on their own.
		//
		// 26.11 reports ((a, b)) as written, for each kind, and reads it as
		// (a, b), which 24.10 and 26.3 report. The parser and the preparation
		// refuse the group, so an expression read back in it could not be
		// read or planned again.
		expr := precedence.WithoutTupleGroups(defaultExpr, precedence.ClickHouseOperators,
			dialectlexer.Options(platform.ClickHouse))
		switch defaultKind {
		case "DEFAULT":
			if expr != "" {
				col.ColumnDefault = &expr
			}
		case "MATERIALIZED", "ALIAS", "EPHEMERAL":
			if expr != "" {
				col.GeneratedExpression = &expr
			}
			col.GeneratedKind = defaultKind
		}
		columnsByTable[tableName] = append(columnsByTable[tableName], col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return columnsByTable, nil
}

// readSkippingIndexes reports every data-skipping index of the database and
// what the read established about their settings. The type and granularity are
// the ClickHouse owner's observation, attached as a facet.
// system.data_skipping_indices lists every skipping index with its settings,
// so a read of it establishes them for the whole database, including the
// absence of any index it does not list. Without it nothing is known: a
// server without the table, or an account the server refuses the read for,
// leaves the indexes uninspected, with the reason. A probe of system.tables
// cannot tell the two apart from a table that exists: measured on 24.10 and
// 26.11, system.tables lists a system table only to an account holding a
// privilege on it, so an account whose grants name only its own database
// sees no system.data_skipping_indices there.
func (r *Reader) readSkippingIndexes(ctx context.Context, dbName string, storage viewTables) ([]catalog.Index, schemaext.Knowledge, error) {
	// system.data_skipping_indices exposes `granularity` as UInt64, and the
	// owner's model keeps the whole range.
	// type_full preserves parameters such as the set size or Bloom-filter
	// probability; type contains only the index type's name, so an index read
	// from it could not be rebuilt or compared. The read requires the column
	// rather than degrading: every release line Ptah tests, 24.10 through 26.9,
	// has it, and a read without it would have to report each index's settings
	// as unknown.
	// The same storage subtraction the table read applies: an index on a
	// materialized view's storage belongs to a table this reader does not
	// report, and an index whose TableName names nothing in the schema is a
	// change the comparator cannot resolve.
	rows, err := r.db.QueryContext(ctx, `
		SELECT table, name, expr, type_full, granularity
		FROM system.data_skipping_indices
		WHERE database = ?
		ORDER BY table, name
	`, dbName)
	switch {
	case isAccessDenied(err):
		return nil, schemaext.Knowledge{State: schemaext.Uninspected, Reason: indexesRefusedReason}, nil
	case isUnknownTable(err):
		return nil, schemaext.Knowledge{State: schemaext.Uninspected, Reason: indexesMissingReason}, nil
	case err != nil:
		return nil, schemaext.Knowledge{}, fmt.Errorf("read system.data_skipping_indices with its type_full column, "+
			"which every release line Ptah tests (24.10 through 26.9) has; a server without it is not supported: %w", err)
	}
	defer rows.Close()

	var indexes []catalog.Index
	var tables []string
	for rows.Next() {
		var (
			table, name, expr, idxType string
			granularity                uint64
		)
		if err := rows.Scan(&table, &name, &expr, &idxType, &granularity); err != nil {
			return nil, schemaext.Knowledge{}, err
		}
		if storage.has(table) {
			continue
		}
		tables = append(tables, table)
		settings, err := observedIndexSettings(idxType, granularity)
		if err != nil {
			return nil, schemaext.Knowledge{}, fmt.Errorf("index %s on %s: %w", name, table, err)
		}
		parts := chindexkey.ReadParts(expr)
		columns := make([]string, len(parts))
		for i, part := range parts {
			columns[i] = cmp.Or(part.Name, part.Expr)
		}
		indexes = append(indexes, catalog.Index{
			Facets:     settings,
			Name:       name,
			TableName:  table,
			Columns:    columns,
			Parts:      parts,
			Definition: fmt.Sprintf("INDEX %s %s TYPE %s GRANULARITY %d", name, expr, idxType, granularity),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, schemaext.Knowledge{}, err
	}
	storage, err = r.withRefreshesInto(ctx, dbName, storage, tables)
	if err != nil {
		return nil, schemaext.Knowledge{}, err
	}
	indexes = slices.DeleteFunc(indexes, func(index catalog.Index) bool { return storage.has(index.TableName) })
	return indexes, schemaext.Knowledge{State: schemaext.Complete}, nil
}

// readRefreshableViews returns the names of the materialized views the server
// schedules, which is how a refreshable one is told apart from a plain one.
//
// system.view_refreshes lists refreshable views and only those -- measured on
// 26.7.3.19, a plain materialized view is absent from it. It carries the
// refresh STATE rather than the rules, so it answers "is this scheduled" and
// not "scheduled how"; the schedule itself comes from create_table_query
// (stokaro/ptah#1802).
//
// Only a view this lists has a schedule; a failure to read it is returned, and
// the caller decides what the description can still claim. Answering it with
// an empty set would read every schedule as absent and plan replacements that
// drop the views' rows.
func (r *Reader) readRefreshableViews(ctx context.Context, dbName string) (map[string]bool, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT view
		FROM system.view_refreshes
		WHERE database = ?
	`, dbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	refreshable := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		refreshable[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return refreshable, nil
}
