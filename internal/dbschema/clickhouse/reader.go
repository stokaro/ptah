package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chkey"
	"ptah.run/internal/chrefresh"
	"ptah.run/internal/chtype"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/precedence"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlrunner"
)

// Engines we consider "real data tables" for table introspection. The
// MergeTree family covers production workloads; Memory/Log/TinyLog/StripeLog
// cover the common non-replicated developer/test workloads. View-style and
// Distributed engines are excluded from the table read: views and materialized
// views are read as their own object kinds below, and Distributed is not part
// of the schema-as-data-shape Ptah's diff layer reasons about.
//
// We use a positive allowlist and ALSO keep `NOT LIKE '%View'` as a guard so
// that any unanticipated view-style engine still gets filtered out even if it
// somehow matches a MergeTree pattern. The allowlist alone is not enough for
// materialized views, whose own storage table is a real MergeTree table; see
// materializedViewInnerTablesSubquery.

// Reader reads schema information from a ClickHouse server.
//
// It only queries system tables; it never holds an explicit transaction
// (ClickHouse's read consistency is per-query against the storage engine,
// and the system tables are MergeTree-backed views).
type Reader struct {
	db     sqlrunner.Runner
	schema string
	caps   capability.Capabilities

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
// leave every row policy out ([readscope.Owned]). Functions and other shapes with no
// direct equivalent in Ptah's ClickHouse model remain empty.
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	dbName, err := r.resolveDatabaseName(ctx)
	if err != nil {
		return nil, err
	}

	tables, constraints, err := r.readTables(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read tables: %w", err)
	}
	indexes, indexKnowledge, err := r.readSkippingIndexes(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read indexes: %w", err)
	}
	views, err := r.readViews(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read views: %w", err)
	}
	matViews, viewLimits, err := r.readMaterializedViews(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read materialized views: %w", err)
	}
	// Ptah's own revision tables are bookkeeping, not schema. Reported, they
	// read as tables no declaration has, and `migrations generate` planned a
	// DROP for both once a migration had been applied (stokaro/ptah#4029).
	schema := revisiontable.Without(&catalog.Database{
		Tables:      tables,
		Constraints: constraints,
		Indexes:     indexes,
		Views:       views,
		MatViews:    matViews,
	}, revisiontable.NativeNames())
	schema.FeatureCoverage, err = observedCoverage(schema.Tables, indexKnowledge, viewLimits)
	if err != nil {
		return nil, err
	}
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
				return nil, err
			}
			schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(coverage.Role), coverage.Refused(coverage.RoleMembership))
		}
	}
	// Workload entities belong to the server, not to the database, and a
	// read reports them so a comparison can tell a declared entity from one
	// the server holds; the comparison, not the read, decides which of them
	// a declaration claims (see chcompare.WorkloadEntityService). A run whose
	// selectors leave them out, `*[type=workload_entity]`, sends no query to
	// either catalog.
	if readscope.Needs(ctx, readscope.Owned(chschema.WorkloadEntityKind)) {
		if err := r.readWorkloadEntityState(ctx, schema); err != nil {
			return nil, err
		}
	}
	if r.caps.Has(capability.RowLevelSecurity) {
		// Reading system.row_policies needs a privilege of its own, exactly as
		// system.roles and system.grants do, so the same degradation applies:
		// an account that may not see the access catalog keeps its description
		// of everything else, and the row policies are recorded as not
		// inspected rather than as none. The owner's comparison refuses to
		// conclude "this policy is missing" from a read that admits it did not
		// look, so a declared policy becomes an undecided addition instead of
		// a CREATE nothing verified.
		//
		// A run whose selectors leave every row policy out, `*[type=policy]`
		// for example, sends no query to the catalog at all; see
		// [leaveRowPoliciesOut].
		if !readscope.Needs(ctx, readscope.Owned(chschema.RowPolicyKind)) {
			if err := leaveRowPoliciesOut(schema); err != nil {
				return nil, err
			}
			return schema, nil
		}
		if err := r.readRowPolicyState(ctx, dbName, schema); err != nil {
			return nil, err
		}
	}
	return schema, nil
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
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the run's selection leaves row policies out"}, nil)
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
	held := make(map[string]bool, len(schema.Tables))
	for _, table := range schema.Tables {
		held[table.Name] = true
	}
	read, readErr := r.readRowPolicies(ctx, dbName, func(table string) bool { return held[table] })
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

// materializedViewInnerTablesSubquery names the tables ClickHouse creates for
// the materialized views in one database: each view's storage, and the
// temporary table a refresh writes.
//
// A materialized view declared with a storage clause rather than a TO target
// owns a real MergeTree table, and that table is in the same database with the
// same engine as a table the user declared. Measured on server 26.7.3.19,
// creating two materialized views left system.tables reporting
// ".inner_id.<uuid>" MergeTree rows next to "users", so the table read has to
// subtract them by name or every materialized view arrives as a table nobody
// declared -- and, once planning followed, as a DROP TABLE for the storage of a
// view the desired schema still asks for.
//
// Which spelling the storage has is decided per view, by the view's own row,
// not by emitting both. A database engine of Atomic gives every table a UUID and
// names the storage ".inner_id.<the view's uuid>"; an Ordinary database leaves
// the UUID at all zeros and names it ".inner.<view name>". Measured on both ends
// of the range this preset covers, 26.7.3.19 and 24.10.4.191:
//
//	database engine   system.tables rows for a view named "mv"
//	Atomic            mv (uuid a5bb…)  .inner_id.a5bb…  (uuid of its own)
//	Ordinary          mv (uuid 0000…)  .inner.mv        (uuid 0000…)
//
// Subtracting both spellings unconditionally deletes a real table from the read.
// A leading dot is legal in a quoted ClickHouse name, and on the same servers
//
//	CREATE TABLE `.inner.mv` (x UInt64) ENGINE = MergeTree ORDER BY x
//
// succeeds in an Atomic database alongside the view "mv" whose storage is
// ".inner_id.<uuid>". The union arm invented ".inner.mv" and filtered that
// user table out of both the table read and the index read.
//
// The set stays derived from the materialized views themselves rather than from
// a leading-dot name pattern, so a declared table is never dropped from the read
// merely for how it is spelled.
//
// One case this still cannot separate, and it is a derivation rather than an
// answer: in an ORDINARY database a materialized view "mv" created with
// TO <target> owns no storage, and ".inner.mv" is nevertheless exactly what a
// storage-owning view of that name would be called. Measured on 26.7.3.19, both
// statements are accepted and the target may even be that table:
//
//	CREATE TABLE wf9d_ord2.`.inner.mv` (c UInt64) ENGINE = MergeTree ORDER BY tuple()
//	CREATE MATERIALIZED VIEW wf9d_ord2.mv TO wf9d_ord2.`.inner.mv` AS SELECT …
//
// so a real table spelled that way is subtracted from the table and index reads.
// system.tables on 26.7.3.19 answers this exactly, with target_database and
// target_table, and the read cannot use them: 24.10.4.191's system.tables has 34
// columns and neither of those two, and naming a column a supported server does
// not have turns a working read into an error. An Atomic database is unaffected
// -- the derived name carries the view's own UUID.
//
// A refreshable view adds one more table while a refresh runs. The refresh
// writes into ".tmp.inner_id.<the view's uuid>" and then exchanges it with the
// view's target. The view's storage and a TO target both get this table.
// Measured on 26.9.21.9 and 24.10.4.191, the table is a MergeTree table with
// its own UUID, and it exists only for the duration of the refresh. A read that
// meets it reports a table nobody declared, and a read that catches it while it
// is being created refuses its empty engine. So the set holds that name too,
// derived from the view's UUID like the storage name. An Ordinary database
// needs no such name: both servers refuse a refreshable view there unless it
// is APPEND, and an APPEND refresh inserts into the target directly.
//
// The cleanup (DropAllTables and the cleanup catalog) does not use this
// expression. It reads each view's create_table_query, which both lines store
// with the TO clause of a view created TO a table and without one for a view
// that owns storage, and the engine of its database, so it names the storage of
// exactly the views that own one.
const materializedViewInnerTablesSubquery = `
		SELECT arrayJoin(` + innerTableNamesExpression + `)
		FROM system.tables
		WHERE database = ? AND engine = 'MaterializedView'
`

// innerTableNamesExpression names the tables ClickHouse keeps for the
// materialized-view row it is evaluated over, choosing the spelling the row's
// own database engine uses: the view's storage, and in an Atomic database the
// temporary table a refresh writes.
const innerTableNamesExpression = `if(
		         uuid = toUUID('00000000-0000-0000-0000-000000000000'),
		         [concat('.inner.', name)],
		         [concat('.inner_id.', toString(uuid)), concat('.tmp.inner_id.', toString(uuid))]
		       )`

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

// readTables reads the tables of dbName, and the CHECK constraints their
// CREATE TABLE statements list.
func (r *Reader) readTables(ctx context.Context, dbName string) ([]catalog.Table, []catalog.Constraint, error) {
	columnsByTable, err := r.readColumnsByTable(ctx, dbName)
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse: read columns: %w", err)
	}
	listed, err := r.listTables(ctx, dbName)
	if err != nil {
		return nil, nil, err
	}
	// The server facts are read after the table rows are closed. The reader
	// may run on one connection, and a query sent on it while rows are open
	// waits forever once the driver refuses it: database/sql closes the
	// connection and waits for the open rows to release it. Measured on 26.11:
	// a read of system.server_settings inside the loop over the rows hung one
	// apply in three.
	server := serverDefaults{
		nullableKey: sync.OnceValues(func() (bool, error) { return r.serverAllowsNullableKey(ctx) }),
		replicas:    sync.OnceValues(func() (chschema.ReplicaDefaults, error) { return r.serverReplicaDefaults(ctx) }),
	}

	var tables []catalog.Table
	var constraints []catalog.Constraint
	for _, row := range listed {
		t := catalog.Table{Name: row.name, Type: "TABLE", Comment: row.comment}
		t.Columns = columnsByTable[row.name]
		types := make(map[string]string, len(t.Columns))
		for _, column := range t.Columns {
			types[column.Name] = column.DataType
		}
		t.Facets, err = observedTableSettings(tableName{database: dbName, table: row.name}, row.engineFull, row.sortingKey, row.primaryKey, row.partitionKey, row.samplingKey, types, server)
		if err != nil {
			return nil, nil, fmt.Errorf("table %q: %w", row.name, err)
		}
		checks, err := withTableElements(&t, row.createQuery)
		if err != nil {
			return nil, nil, fmt.Errorf("table %q: %w", row.name, err)
		}
		tables = append(tables, t)
		constraints = append(constraints, checks...)
	}
	return tables, constraints, nil
}

// tableRow is one row of the read of system.tables.
type tableRow struct {
	name, comment, sortingKey, primaryKey              string
	engineFull, partitionKey, samplingKey, createQuery string
}

// readTableEnginesPredicate is the condition on system.tables.engine of the
// tables the reader reads. The writer's cleanup catalog lists the tables it
// leaves out, so a cleanup plan names every table DropAllTables drops; one
// predicate keeps the two from disagreeing when an engine joins the reader.
const readTableEnginesPredicate = `
	engine LIKE '%MergeTree'
	OR engine = 'Memory'
	OR engine = 'Log'
	OR engine = 'TinyLog'
	OR engine = 'StripeLog'
`

// listTables reads the tables of dbName whose engine stores rows, leaving out
// the storage of materialized views.
func (r *Reader) listTables(ctx context.Context, dbName string) ([]tableRow, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT name, comment, sorting_key, primary_key,
		       engine_full, partition_key, sampling_key, create_table_query
		FROM system.tables
		WHERE database = ?
		  AND is_temporary = 0
		  AND (`+readTableEnginesPredicate+`)
		  AND engine NOT LIKE '%View'
		  AND name NOT IN (`+materializedViewInnerTablesSubquery+`)
		ORDER BY name
	`, dbName, dbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var listed []tableRow
	for rows.Next() {
		var row tableRow
		if err := rows.Scan(
			&row.name, &row.comment, &row.sortingKey, &row.primaryKey,
			&row.engineFull, &row.partitionKey, &row.samplingKey, &row.createQuery,
		); err != nil {
			return nil, err
		}
		listed = append(listed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return listed, nil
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

func (r *Reader) readViews(ctx context.Context, dbName string) ([]catalog.View, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT name, as_select, comment
		FROM system.tables
		WHERE database = ?
		  AND is_temporary = 0
		  AND engine = 'View'
		ORDER BY name
	`, dbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var views []catalog.View
	for rows.Next() {
		view := catalog.View{CheckOption: "NONE"}
		if err := rows.Scan(&view.Name, &view.Body, &view.Comment); err != nil {
			return nil, err
		}
		view.Body, err = sqlqualifier.LocalViewBody(view.Body, "clickhouse", dbName, chcolumn.UnquoteIdentifier)
		if err != nil {
			return nil, fmt.Errorf("view %q: %w", view.Name, err)
		}
		views = append(views, view)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return views, nil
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
// the view's rows. When the account may not read system.view_refreshes, every
// view's schedule is reported uninspected for the same reason, and the rest of
// the read goes on.
//
// A view created with `TO <target table>` gets the target as the ClickHouse
// owner's observation. A view the server stores any other way but the one
// Ptah creates, `ENGINE = MergeTree ORDER BY tuple()`, gets a view storage
// limit that names the stored clause; see viewStorages.
func (r *Reader) readMaterializedViews(ctx context.Context, dbName string) ([]catalog.MaterializedView, []schemaext.SubjectCoverage, error) {
	views, statements, err := r.readMaterializedViewRows(ctx, dbName)
	if err != nil || len(views) == 0 {
		return views, nil, err
	}
	targets, limits := viewStorages(dbName, views, statements)
	for i, target := range targets {
		if target == nil {
			continue
		}
		if views[i].Facets, err = observedViewTarget(target); err != nil {
			return nil, nil, fmt.Errorf("target of %s: %w", views[i].Name, err)
		}
	}
	refreshable, err := r.readRefreshableViews(ctx, dbName)
	if err != nil {
		if !isAccessDenied(err) && !isUnknownTable(err) {
			return nil, nil, fmt.Errorf("read system.view_refreshes: %w", err)
		}
		return views, append(limits, refreshLimits(views, schemaext.Knowledge{State: schemaext.Uninspected,
			Reason: "the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"})...), nil
	}
	for i := range views {
		if !refreshable[views[i].Name] {
			continue
		}
		schedule := chrefresh.ParseCreateQuery(statements[i])
		if schedule == nil {
			limits = append(limits, refreshLimits(views[i:i+1], schemaext.Knowledge{State: schemaext.Unrepresentable,
				Reason: "the refresh clause of the stored CREATE statement could not be read"})...)
			continue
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

// readMaterializedViewRows lists the materialized views of dbName with the
// statement each was stored as, in the same order.
func (r *Reader) readMaterializedViewRows(ctx context.Context, dbName string) ([]catalog.MaterializedView, []string, error) {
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
	var statements []string
	for rows.Next() {
		var view catalog.MaterializedView
		var statement string
		if err := rows.Scan(&view.Name, &view.Body, &view.Comment, &statement); err != nil {
			return nil, nil, err
		}
		view.Body, err = sqlqualifier.LocalViewBody(view.Body, "clickhouse", dbName, chcolumn.UnquoteIdentifier)
		if err != nil {
			return nil, nil, fmt.Errorf("materialized view %q: %w", view.Name, err)
		}
		views = append(views, view)
		statements = append(statements, statement)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return views, statements, nil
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

// skippingIndexTablePresent reports whether system.data_skipping_indices is
// available on the connected server.
func (r *Reader) skippingIndexTablePresent(ctx context.Context) (bool, error) {
	var n uint64
	err := r.db.QueryRowContext(ctx, `
		SELECT count()
		FROM system.tables
		WHERE database = 'system' AND name = 'data_skipping_indices'
	`).Scan(&n)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// readSkippingIndexes reports every data-skipping index of the database and
// what the read established about their settings. The type and granularity are
// the ClickHouse owner's observation, attached as a facet.
// system.data_skipping_indices lists every skipping index with its settings,
// so a server that has it establishes them for the whole database, including
// the absence of any index it does not list. Without it nothing is known.
func (r *Reader) readSkippingIndexes(ctx context.Context, dbName string) ([]catalog.Index, schemaext.Knowledge, error) {
	// system.data_skipping_indices was added in 21.x; on very old servers it
	// is absent. Feature-detect by probing system.tables before querying so
	// real failures aren't swallowed by an error-substring sniff.
	present, err := r.skippingIndexTablePresent(ctx)
	if err != nil {
		return nil, schemaext.Knowledge{}, fmt.Errorf("clickhouse: detect system.data_skipping_indices: %w", err)
	}
	if !present {
		return nil, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the server has no system.data_skipping_indices table"}, nil
	}

	// system.data_skipping_indices exposes `granularity` as UInt64, and the
	// owner's model keeps the whole range.
	// type_full preserves parameters such as the set size or Bloom-filter
	// probability; type contains only the index type's name, so an index read
	// from it could not be rebuilt or compared. The read requires the column
	// rather than degrading: every release line Ptah tests, 24.10 through 26.9,
	// has it, and a read without it would have to report each index's settings
	// as unknown.
	// The same inner-table subtraction the table read applies: an index on a
	// materialized view's storage belongs to a table this reader does not
	// report, and an index whose TableName names nothing in the schema is a
	// change the comparator cannot resolve.
	rows, err := r.db.QueryContext(ctx, `
		SELECT table, name, expr, type_full, granularity
		FROM system.data_skipping_indices
		WHERE database = ?
		  AND table NOT IN (`+materializedViewInnerTablesSubquery+`)
		ORDER BY table, name
	`, dbName, dbName)
	if err != nil {
		return nil, schemaext.Knowledge{}, fmt.Errorf("read system.data_skipping_indices with its type_full column, "+
			"which every release line Ptah tests (24.10 through 26.9) has; a server without it is not supported: %w", err)
	}
	defer rows.Close()

	var indexes []catalog.Index
	for rows.Next() {
		var (
			table, name, expr, idxType string
			granularity                uint64
		)
		if err := rows.Scan(&table, &name, &expr, &idxType, &granularity); err != nil {
			return nil, schemaext.Knowledge{}, err
		}
		settings, err := observedIndexSettings(idxType, granularity)
		if err != nil {
			return nil, schemaext.Knowledge{}, fmt.Errorf("index %s on %s: %w", name, table, err)
		}
		// Columns[0] holds the whole key expression, which is what the common
		// diff layer compares and what reports print for an expression index.
		// The one part says it is an expression: the server reports a key in
		// its own SQL, with a name that needs quotes quoted, so a read schema
		// written back takes the key as it is rather than as one column name.
		indexes = append(indexes, catalog.Index{
			Facets:     settings,
			Name:       name,
			TableName:  table,
			Columns:    []string{expr},
			Parts:      []catalog.IndexPart{{Expr: expr}},
			Definition: fmt.Sprintf("INDEX %s %s TYPE %s GRANULARITY %d", name, expr, idxType, granularity),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, schemaext.Knowledge{}, err
	}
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
