package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/aclitem"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/pgcatalogview"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/pgdefaultacl"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgreservedrole"
	"ptah.run/internal/pgroleaccess"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rolescope"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/routinesetting"
	"ptah.run/internal/sqlrunner"
	"ptah.run/internal/storedbody"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

// The apply log can appear between planning and execution. Keep its metadata
// out of the catalog without hiding explicit grants on older revision tables.
const applyLogSQLName = "'" + revisiontable.ApplyLog + "'"

// Reader reads schema from PostgreSQL databases
type Reader struct {
	db      sqlrunner.Runner
	schema  string
	schemas []string
	scoped  bool
	caps    capability.Capabilities
	// realm records that the connection describes every schema of its
	// database; see [Reader.SetRealmScoped].
	realm bool
	// qualified is set on a read that names the schema of every object it
	// reports, r.schema included; see [readscope.Qualified].
	qualified bool

	// dialect is the normalized name of the product on the other end of db.
	// This reader serves four of them over one wire protocol, and capabilities
	// cannot stand in: capability.Capabilities carries no dialect, and reaching
	// for a CockroachDB-only feature key as a proxy would gate a naming
	// question on an unrelated capability. See accessMethodSpelling for the one
	// answer that needs it.
	dialect string

	// relationSize records whether pg_catalog.pg_relation_size exists on the
	// connected server, and relationSizeProbed whether that has been asked yet.
	// The pair is a cache, not configuration: see supportsRelationSize.
	//
	// relationSizeMu guards them, because this is the reader's only field pair
	// written DURING a read rather than before one. Two goroutines reading
	// through the same reader -- what conn.Reader() hands out -- write it
	// concurrently, and go test -race calls that a race whether or not the two
	// answers agree.
	relationSizeMu     sync.Mutex
	relationSize       bool
	relationSizeProbed bool
}

// NewPostgreSQLReader creates a new PostgreSQL schema reader
func NewPostgreSQLReader(db sqlrunner.Runner, schema string) *Reader {
	return NewPostgreSQLReaderWithCapabilities(db, schema, capability.Postgres16())
}

// NewPostgreSQLReaderWithCapabilities creates a PostgreSQL-family schema reader
// whose PostgreSQL-specific currentCatalog reads are gated by target capabilities.
//
// The dialect defaults to PostgreSQL itself. A caller reading one of the other
// three products on this wire protocol must say so with
// NewPostgreSQLWireReaderWithCapabilities.
func NewPostgreSQLReaderWithCapabilities(
	db sqlrunner.Runner,
	schema string,
	caps capability.Capabilities,
) *Reader {
	return NewPostgreSQLWireReaderWithCapabilities(db, schema, platform.Postgres, caps)
}

// NewPostgreSQLWireReaderWithCapabilities creates a reader that knows which of
// the PostgreSQL-wire products it is reading.
//
// The dialect is a constructor argument rather than a setter so that a live
// caller cannot leave it unset: the answer it changes is one where a wrong
// default is silent, producing a plausible index description that the server it
// came from refuses (stokaro/ptah#2584).
func NewPostgreSQLWireReaderWithCapabilities(
	db sqlrunner.Runner,
	schema, dialect string,
	caps capability.Capabilities,
) *Reader {
	if schema == "" {
		schema = "public"
	}
	return &Reader{
		db:      db,
		schema:  schema,
		schemas: []string{schema},
		dialect: platform.NormalizeDialect(dialect),
		caps:    caps,
	}
}

// SetRealmScoped records whether the connection describes every schema of its
// database, as a URL that pins no search_path does. A read over such a
// connection names the schema of every object it reports when the run asks
// for it with [readscope.Qualified]. A connection limited to one schema keeps
// its objects unqualified unless the run asks for [readscope.FullyQualified].
func (r *Reader) SetRealmScoped(realm bool) {
	r.realm = realm
}

// SetSchemas restricts schema introspection to the provided allow-list.
func (r *Reader) SetSchemas(schemas []string) {
	r.schemas = normalizeSchemas(schemas, r.schema)
	r.scoped = len(schemas) > 0
}

func (r *Reader) schemasToRead() []string {
	return normalizeSchemas(r.schemas, r.schema)
}

// normalizeSchemas is schemas without blank names and repeats, in first-seen
// order, or fallback when nothing is left. A name keeps its bytes: ` a` is a
// schema of its own, not another spelling of `a`.
func normalizeSchemas(schemas []string, fallback string) []string {
	seen := make(map[string]struct{}, len(schemas)+1)
	out := make([]string, 0, len(schemas)+1)
	for _, schema := range schemas {
		if strings.TrimSpace(schema) == "" {
			continue
		}
		if _, ok := seen[schema]; ok {
			continue
		}
		seen[schema] = struct{}{}
		out = append(out, schema)
	}
	if len(out) > 0 {
		return out
	}
	if fallback == "" {
		fallback = "public"
	}
	return []string{fallback}
}

// outputSchema is the schema the read records for an object of schemaName.
// An object of r.schema, the schema an unqualified name resolves to, records
// none, and so does every object of a read that describes r.schema alone. A
// qualified read records the schema of every object; see
// [readscope.Qualified].
func (r *Reader) outputSchema(schemaName string) string {
	if r.qualified || (r.scoped && schemaName != r.schema) {
		return schemaName
	}
	return ""
}

// referencedSchema is the schema a foreign key records for the schema of the
// table it references.
//
// It is [Reader.outputSchema] without the scope condition. An unscoped read
// describes r.schema alone, so every object it reports is in r.schema and
// carries no schema. A referenced table can be anywhere, and one outside
// r.schema keeps its schema's name: read as a table of r.schema, a key into
// `crm.customers` would name a `customers` the description does not hold, and
// every command that renders the read would refuse it as unknown
// (stokaro/ptah#3906).
//
// A qualified read records the schema of r.schema too, as outputSchema does.
func (r *Reader) referencedSchema(schemaName string) string {
	if r.qualified || schemaName != r.schema {
		return schemaName
	}
	return ""
}

// qualifiedReader is r for a read that names the schema of every object; see
// [readscope.Qualified]. It is a reader of its own, since r may be shared
// between reads that ask differently.
func (r *Reader) qualifiedReader() *Reader {
	return &Reader{
		db:        r.db,
		schema:    r.schema,
		schemas:   slices.Clone(r.schemas),
		scoped:    r.scoped,
		caps:      r.caps,
		dialect:   r.dialect,
		realm:     r.realm,
		qualified: true,
	}
}

// ReadSchema is [Reader.ReadSchemaContext] under context.Background(), the
// context-free half of the pair [catalog.SchemaReader] declares. Prefer the
// Context form: only it can be told to stop.
func (r *Reader) ReadSchema() (*catalog.Database, error) {
	return r.ReadSchemaContext(context.Background())
}

// ReadSchemaContext reads the complete database schema. On a realm-scoped
// connection, a ctx carrying [readscope.Qualified] names the schema of every
// object, the current schema's included. [readscope.FullyQualified] asks for
// the same names on a connection scoped to one schema too, and so does a read
// that covers the dialect's default schema beside the current one
// ([Reader.readsDefaultBesideCurrent]), unless ctx carries
// [readscope.UnqualifiedCurrent].
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	ambiguous := r.readsDefaultBesideCurrent() && !readscope.IsUnqualifiedCurrent(ctx)
	if (r.realm && readscope.IsQualified(ctx) || readscope.IsFullyQualified(ctx) || ambiguous) && !r.qualified {
		return r.qualifiedReader().readSchema(ctx)
	}
	return r.readSchema(ctx)
}

// readsDefaultBesideCurrent reports whether the read covers the dialect's default
// schema and the current schema is another one. An object recorded without a
// schema has the identity of one in the default schema wherever no server is
// asked. With a users in the current schema a and one in public, a read that
// names the second alone holds one table twice, and fails on it.
func (r *Reader) readsDefaultBesideCurrent() bool {
	dialectDefault := identifier.ForDialect(r.dialect).DefaultSchema
	return r.schema != dialectDefault && slices.Contains(r.schemasToRead(), dialectDefault)
}

// readSchema reads the complete database schema, naming each object as
// [Reader.outputSchema] says.
func (r *Reader) readSchema(ctx context.Context) (*catalog.Database, error) {
	schema := &catalog.Database{}

	schemas, err := r.readSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read schemas: %w", err)
	}
	schema.Schemas = schemas

	if err := r.readTablesInto(ctx, schema); err != nil {
		return nil, err
	}

	// Read enums
	enums, err := r.readEnums(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read enums: %w", err)
	}
	schema.Enums = enums

	// Read PostgreSQL user-defined types (domains, composites, ranges)
	if err := r.readUserTypesInto(ctx, schema); err != nil {
		return nil, err
	}
	r.nameDescribedColumnTypes(schema)
	r.spellTypesOutsideTheRead(schema)

	// Read indexes
	indexes, err := r.readIndexes(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read indexes: %w", err)
	}
	schema.Indexes = indexes

	// Read constraints
	constraints, err := r.readConstraints(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read constraints: %w", err)
	}
	schema.Constraints = constraints
	if err := r.deleteColumnsCoverage(schema); err != nil {
		return nil, err
	}
	if err := r.readExclusions(ctx, schema); err != nil {
		return nil, err
	}

	if err := r.readCapabilityGatedObjects(ctx, schema); err != nil {
		return nil, err
	}

	if err := r.readSequencesInto(ctx, schema); err != nil {
		return nil, err
	}
	if err := r.readDependencies(ctx, schema); err != nil {
		return nil, err
	}

	if err := r.readRowSecurityWhereItExists(ctx, schema); err != nil {
		return nil, err
	}

	if err := r.readRoleManagedObjects(ctx, schema); err != nil {
		return nil, err
	}

	if err := r.leaveOutExtensionOwnedRelations(ctx, schema); err != nil {
		return nil, err
	}
	if err := r.readPublicationsAndUnmodeled(ctx, schema); err != nil {
		return nil, err
	}

	// Enhance tables with constraint information
	r.enhanceTablesWithConstraints(schema.Tables, schema.Constraints)

	// Enhance tables with primary key information from indexes
	r.enhanceTablesWithIndexes(schema.Tables, schema.Indexes)

	// Filter every read, including the one before the first apply creates
	// its log. Empty catalog lists must encode alike on both reads.
	return revisiontable.WithoutTables(schema, revisiontable.IsNative), nil
}

// readTablesInto checks that the table columns can be represented, then reads
// the tables with their inheritance, partitions and property coverage.
func (r *Reader) readTablesInto(ctx context.Context, schema *catalog.Database) error {
	if err := r.refuseUserHiddenColumns(ctx); err != nil {
		return err
	}
	tables, err := r.readTables(ctx)
	if err != nil {
		return fmt.Errorf("failed to read tables: %w", err)
	}
	semantics := identifier.ForDialect(r.dialect)
	semantics.DefaultSchema = r.schema
	builder := objectidentity.NewBuilder(semantics)
	for _, table := range tables {
		if revisiontable.IsNative(table.Name) {
			schema.UnreadTables = append(schema.UnreadTables, catalog.UnreadTable{
				Identity: builder.TablePartsVerbatim(table.Schema, table.Name),
				Reason:   "Ptah leaves its bookkeeping tables out of schema comparisons",
			})
			continue
		}
		schema.Tables = append(schema.Tables, table)
	}
	if err := r.readTableParents(ctx, schema); err != nil {
		return err
	}
	if err := r.readPartitions(ctx, schema); err != nil {
		return err
	}
	if err := r.persistenceCoverage(schema); err != nil {
		return err
	}
	return r.rowTTLCoverage(schema)
}

// spellTypesOutsideTheRead gives a column its type with the schema where the
// type is in none of the schemas read and database holds another type of that
// name.
//
// Where the search path finds b.mood, the server spells it mood. A read of
// schema a alone holds a.mood and not b.mood, so the bare name of a column typed
// b.mood would name the type it does not have: a comparison would find it equal
// to one declared as a.mood, and a plan would build it with the values of
// a.mood. A type the path does not find has its schema from the server already
// ([Reader.typeOffThePath]).
func (r *Reader) spellTypesOutsideTheRead(database *catalog.Database) {
	held := catalogfield.TypeSchemas(database)
	for i := range database.Tables {
		for j := range database.Tables[i].Columns {
			column := &database.Tables[i].Columns[j]
			userType, ok := catalogfield.BareUserType(*column)
			schemas := held[userType.Name]
			if !ok || len(schemas) == 0 ||
				slices.ContainsFunc(schemas, func(schema string) bool { return cmp.Or(schema, r.schema) == userType.Schema }) {
				continue
			}
			column.FormattedType = userType.Qualified()
		}
	}
}

// readSequencesInto reads the standalone sequences into schema where the
// server has sequences, and leaves a column of schema owning none of them
// ([keepColumnSequencesOnly]).
func (r *Reader) readSequencesInto(ctx context.Context, schema *catalog.Database) error {
	if r.caps.Has(capability.Sequences) {
		sequences, err := r.readSequences(ctx)
		if err != nil {
			return fmt.Errorf("failed to read sequences: %w", err)
		}
		schema.Sequences = sequences
	}
	keepColumnSequencesOnly(schema.Tables, schema.Sequences)
	return nil
}

// readPublicationsAndUnmodeled reads the publications, which belong to the
// whole database rather than to a schema, then the objects of the kinds Ptah
// does not model, then what reads a column, and last what a DROP takes with a
// view or a routine, which includes the indexes and triggers the reads before it
// found.
func (r *Reader) readPublicationsAndUnmodeled(ctx context.Context, schema *catalog.Database) error {
	if err := r.readPublicationObjects(ctx, schema); err != nil {
		return err
	}
	if err := r.readUnmodeledObjects(ctx, schema); err != nil {
		return err
	}
	if err := r.readColumnDependents(ctx, schema); err != nil {
		return err
	}
	return r.readHeldState(ctx, schema)
}

// readSchemas reports the schemas this read covered.
//
// It asks schemasToRead(), the same list readTables, readIndexes and every
// other read below iterate, so the schema list and the objects underneath it
// are one decision rather than two. Answering nothing at all unless an
// allow-list was passed leaves an unscoped read describing tables in `public`
// while denying it read any schema -- and whatever consumes that silence has to
// guess. stokaro/ptah#1276.
//
// Which schemas an unscoped read covers is a separate question this does not
// move: it is the connected schema. What this settles is that the read says so.
// `schema inspect` resolves its own wider scope from the URL and hands the
// names in explicitly (stokaro/ptah#1264).
func (r *Reader) readSchemas(ctx context.Context) ([]catalog.Schema, error) {
	names := r.schemasToRead()
	if r.dialect == platform.Postgres && len(names) > 1 {
		query := `SELECT n.nspname, COALESCE(obj_description(n.oid, 'pg_namespace'), '') AS schema_comment
 FROM pg_namespace n WHERE n.nspname IN (` + postgresPlaceholdersFrom(1, len(names)) + `)`
		rows, err := r.db.QueryContext(ctx, query, stringsToAny(names)...)
		if err != nil {
			return nil, fmt.Errorf("read schemas: %w", err)
		}
		defer rows.Close()
		found := make(map[string]catalog.Schema, len(names))
		for rows.Next() {
			var item catalog.Schema
			if err := rows.Scan(&item.Name, &item.Comment); err != nil {
				return nil, err
			}
			found[item.Name] = item
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		result := make([]catalog.Schema, 0, len(found))
		for _, name := range names {
			if item, ok := found[name]; ok {
				result = append(result, item)
			}
		}
		return result, nil
	}
	schemas := make([]catalog.Schema, 0, len(names))
	for _, schemaName := range names {
		schema, err := r.readSchemaInfo(ctx, schemaName)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return nil, err
		}
		schemas = append(schemas, schema)
	}
	return schemas, nil
}

func (r *Reader) readSchemaInfo(ctx context.Context, schemaName string) (catalog.Schema, error) {
	schemasQuery := `
		SELECT
			n.nspname,
			COALESCE(obj_description(n.oid, 'pg_namespace'), '') AS schema_comment
		FROM pg_namespace n
		WHERE n.nspname = $1`
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		// A currentCatalog that refuses obj_description refuses the whole statement,
		// so asking for the comment costs the schema. Reading without it
		// returns a schema with no comment, which is what a currentCatalog that
		// cannot store one has (stokaro/ptah#942).
		schemasQuery = `
		SELECT
			n.nspname,
			'' AS schema_comment
		FROM pg_namespace n
		WHERE n.nspname = $1`
	}

	var schema catalog.Schema
	err := r.db.QueryRowContext(ctx, schemasQuery, schemaName).Scan(&schema.Name, &schema.Comment)
	if err != nil {
		return catalog.Schema{}, fmt.Errorf("failed to query schema %s: %w", schemaName, err)
	}
	return schema, nil
}

// readTables reads all tables and their columns
// unloggedExpr renders the projection that reports whether a table's writes
// skip the write-ahead log.
//
// A target that has no unlogged table is not asked for pg_class
// relpersistence. The column is absent from at least one catalog this reader
// serves over the same wire protocol, and an absent column fails the whole
// table read rather than the one projection, so the constant is the safe answer
// where the true one could only ever be false.
func (r *Reader) unloggedExpr() string {
	if !pgtable.SupportsPersistence(r.dialect) {
		return "false AS unlogged"
	}
	return "COALESCE(c.relpersistence = 'u', false) AS unlogged"
}

func (r *Reader) readTables(ctx context.Context) ([]catalog.Table, error) {
	var tables []catalog.Table
	for _, schemaName := range r.catalogScopes() {
		schemaTables, err := r.readTablesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		tables = append(tables, schemaTables...)
	}
	return tables, nil
}

// rowStatsUnknownStatisticsOnly is the part of the tri-state a server with the
// statistics views can answer: the statistics carry no usable row count.
const rowStatsUnknownStatisticsOnly = `NOT COALESCE(c.reltuples >= 0 OR COALESCE(st.n_live_tup, 0) > 0, false)`

// rowStatsUnknownReltuplesOnly is the same question on a currentCatalog with no
// statistics views, where pg_class.reltuples is the only estimate there is.
const rowStatsUnknownReltuplesOnly = `NOT COALESCE(c.reltuples >= 0, false)`

// rowStatsUnknownProjection builds the row_stats_unknown projection for the
// server at hand.
//
// Statistics alone are not enough to call a row count unknown. reltuples = -1
// is the state of ANY never-analyzed relation, which includes every table that
// has never had a row inserted, so the statistics-only test marks a freshly
// created empty table as one whose row count nobody knows -- and a caller
// resolving the unknown toward a concurrent build then emits CREATE INDEX
// CONCURRENTLY, in its own non-transactional migration, for a table with
// nothing in it.
//
// pg_relation_size separates the two, because it reads the main fork's size
// from the file system rather than from statistics, so no analyze, counter
// reset, crash-recovery restart or restore moves it. Measured on PostgreSQL
// 17.10: a never-analyzed table holding 5000 rows reports 188416 and a
// never-analyzed empty one reports 0, while both report reltuples = -1 and
// n_live_tup = 0. It is the table's own main fork on purpose -- pg_table_size
// adds the TOAST relation and its index, and an empty table with one text
// column already carries an 8192-byte TOAST index.
//
// The function is asked for rather than assumed. CockroachDB does not
// implement it: on CCL v26.2.5, pg_relation_size('t'::regclass) is
// "unknown function: pg_relation_size()" (SQLSTATE 42883), and because that is
// a planning error it takes the whole table read down with it rather than one
// column -- which is what the integration suite reported. pg_catalog.pg_proc
// answers the question there (`f`) and on PostgreSQL 17.10 (`t`), so the
// projection degrades to the statistics-only test on a server without the
// function instead of failing the read.
func (r *Reader) rowStatsUnknownProjection(ctx context.Context) (string, error) {
	// A currentCatalog with no statistics views has no st to read, and asking for one
	// is a missing-FROM-clause error rather than a null (stokaro/ptah#942).
	statistics := rowStatsUnknownStatisticsOnly
	if !r.caps.Has(capability.CatalogRowStatistics) {
		statistics = rowStatsUnknownReltuplesOnly
	}
	hasRelationSize, err := r.supportsRelationSize(ctx)
	if err != nil {
		return "", err
	}
	if !hasRelationSize {
		return statistics, nil
	}
	return `(` + statistics + `)
		           AND COALESCE(pg_relation_size(c.oid), 0) > 0`, nil
}

// supportsRelationSize reports whether pg_catalog.pg_relation_size exists on
// the connected server, asking once per reader.
//
// The probe runs outside the lock, so a first read never blocks another read
// behind a round trip. Two concurrent first reads may both ask; they ask the
// same server the same question, so the second answer overwrites the first
// with its own value.
func (r *Reader) supportsRelationSize(ctx context.Context) (bool, error) {
	if supported, probed := r.cachedRelationSize(); probed {
		return supported, nil
	}
	const probe = `
		SELECT EXISTS (
			SELECT 1
			FROM pg_catalog.pg_proc p
			JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = 'pg_catalog' AND p.proname = 'pg_relation_size'
		)`
	var supported bool
	if err := r.db.QueryRowContext(ctx, probe).Scan(&supported); err != nil {
		return false, fmt.Errorf("failed to probe pg_relation_size availability: %w", err)
	}
	r.cacheRelationSize(supported)
	return supported, nil
}

func (r *Reader) cachedRelationSize() (supported, probed bool) {
	r.relationSizeMu.Lock()
	defer r.relationSizeMu.Unlock()
	return r.relationSize, r.relationSizeProbed
}

func (r *Reader) cacheRelationSize(supported bool) {
	r.relationSizeMu.Lock()
	defer r.relationSizeMu.Unlock()
	r.relationSize = supported
	r.relationSizeProbed = true
}

func (r *Reader) readTablesForSchema(ctx context.Context, schemaName string) ([]catalog.Table, error) {
	columnsByTable, err := r.readColumnsForSchema(ctx, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to read columns for schema %s: %w", schemaName, err)
	}

	// Keep bookkeeping names until readTablesInto records them as unread.
	//
	// row_stats_unknown is the tri-state EstimatedRows cannot carry on its own.
	// PostgreSQL 14 and later store pg_class.reltuples = -1 for a relation that
	// has never been vacuumed or analyzed, and the cumulative statistics view
	// reports n_live_tup = 0 both for an empty table and for one whose counters
	// were reset -- after a crash-recovery restart, a pg_stat_reset(), or a
	// restored dump. GREATEST floors all of that to 0, which reads as "empty"
	// and is how a populated table silently earned a blocking index build.
	//
	// The storage conjunct rowStatsUnknownProjection adds when the server has
	// pg_relation_size is what keeps that tri-state from swallowing every
	// ordinary empty table -- see that method.
	//
	// relkind = 'p' is the declaratively partitioned parent.
	// information_schema.tables reports it as an ordinary BASE TABLE, so the
	// currentCatalog is the only place the distinction survives, and PostgreSQL
	// rejects both CREATE INDEX CONCURRENTLY and DROP INDEX CONCURRENTLY on
	// such a relation.
	rowStatsUnknown, err := r.rowStatsUnknownProjection(ctx)
	if err != nil {
		return nil, err
	}
	tablesQuery := `
		SELECT table_schema, table_name, table_type,
		       ` + r.tableCommentExpr() + `,
		       ` + r.estimatedRowsExpr() + `,
		       ` + rowStatsUnknown + ` AS row_stats_unknown,
		       COALESCE(c.relkind = 'p', false) AS partitioned,
		       COALESCE(c.relrowsecurity, false) AS rls_enabled,
		       COALESCE(c.relforcerowsecurity, false) AS rls_forced,
		       ` + r.unloggedExpr() + `,
		       ` + r.rowTTLOptionsExpr() + `
			FROM ` + r.tablesSource() + ` t
			LEFT JOIN pg_namespace n ON n.nspname = t.table_schema
			LEFT JOIN pg_class c ON ` + relationByName("c", "n.oid", "t.table_name") + `
			` + r.rowStatisticsJoin() + `
			WHERE t.table_schema = $1
			AND t.table_type = 'BASE TABLE'
			ORDER BY table_schema, table_name`

	rows, err := r.catalogQuery(ctx, tablesQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query tables: %w", err)
	}
	defer rows.Close()

	var tables []catalog.Table
	for rows.Next() {
		var table catalog.Table
		var unlogged bool
		var rowTTLOptions string
		err := rows.Scan(
			&table.Schema,
			&table.Name,
			&table.Type,
			&table.Comment,
			&table.EstimatedRows,
			&table.RowStatsUnknown,
			&table.Partitioned,
			&table.RLSEnabled,
			&table.RLSForced,
			&unlogged,
			&rowTTLOptions,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan table: %w", err)
		}
		table.Schema = r.outputSchema(table.Schema)
		table.Columns = columnsByTable[catalogTableKey(schemaName, rows.schema, table.Name)]
		if table.Facets, err = r.rowTTLFacets(rowTTLOptions); err != nil {
			return nil, fmt.Errorf("failed to read row-level TTL for table %s: %w", table.Name, err)
		}

		if pgtable.SupportsPersistence(r.dialect) {
			if table.Facets, err = pgtable.WithObservedPersistence(table.Facets, pgtable.Persistence{Unlogged: unlogged}); err != nil {
				return nil, err
			}
		}

		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read tables for schema %s: %w", schemaName, err)
	}

	return tables, nil
}

// generatedKindExpr renders the projection carrying a generated column's kind,
// or a constant on a target whose pg_attribute has no attgenerated to read.
//
// The key names a spelling rather than a currentCatalog column, and here the two are
// the same fact: PostgreSQL 12 added `GENERATED ALWAYS AS (<expr>) STORED` and
// added pg_attribute.attgenerated to record it, so a PostgreSQL-family server
// that refuses the clause has no column for it either. Measured on
// `PostgreSQL 11.2-YB-2024.2.10.0-b0`, which is the one target this reader
// serves where the key is false: attgenerated is absent from pg_attribute
// while attidentity is present, so PostgreSQL 10's addition is there and
// PostgreSQL 12's is not.
//
// Without the gate the projection is unconditional, and the column read --
// which every table read runs first -- dies with
// `column a.attgenerated does not exist` (SQLSTATE 42703) before a single
// table is returned. A reader that cannot read is worse than one that reads a
// generated column as ordinary, and on this target it cannot be either: the
// server has no generated columns to misread (stokaro/ptah#1901).
//
// Asking the currentCatalog instead, the way [Reader.supportsRelationSize] does,
// would also work and costs a round trip. It is not needed: this fact is
// already transcribed from a live server into the preset, and reading it from
// there keeps an offline plan and a live read deciding the same way.
func (r *Reader) generatedKindExpr() string {
	if !r.caps.Has(capability.GeneratedColumns) {
		return "'' AS generated_kind"
	}
	return `COALESCE(a.attgenerated, '') AS generated_kind`
}

// generatedExpressionExpr renders the projection carrying a generated column's
// expression, or a constant where pg_catalog's helpers do not resolve. See
// [Reader.formattedTypeExpr] for why a CASE is not enough.
//
// It takes the second key for the reason [Reader.generatedKindExpr] gives: the
// CASE reads attgenerated, so a target without that column refuses this
// projection too, and gating only the kind would move the same error one line
// down the SELECT.
func (r *Reader) generatedExpressionExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) || !r.caps.Has(capability.GeneratedColumns) {
		return "'' AS generated_expression"
	}
	return `COALESCE(CASE WHEN a.attgenerated <> '' THEN pg_get_expr(ad.adbin, ad.adrelid) ELSE '' END, '') AS generated_expression`
}

// ownedSequenceExpr renders the projection naming the sequence a serial column
// owns, or a constant on a target without sequences.
//
// It takes two keys, because it asks two questions. A target with no sequences
// has no answer to give, and a target without pg_catalog's helpers has no way
// to fetch one: Spanner refuses this projection twice over, and
// `Postgres function format(text, text, text) is not supported` comes first,
// before pg_get_serial_sequence is even reached (stokaro/ptah#942).
//
// The second key is redundant only on a target that declares no sequences at
// all. It stops being redundant the moment the standalone object is earned on
// that target and the shorthand is not: a serial column is refused
// while a CREATE SEQUENCE is rendered, so "has sequences" no longer implies
// "can be asked which sequence a serial column owns" (stokaro/ptah#1856).
// columnCommentExpr projects a column's own comment, where the target has the
// currentCatalog helper that reads one.
//
// information_schema has no column for it, so col_description over the
// pg_attribute join this query already carries is the way to reach it without a
// second query. That function is pg_catalog's, and a target emulating the
// currentCatalog does not necessarily have it: measured on Spanner through PGAdapter,
// which builds pg_class and pg_attribute as views over information_schema and
// answers `function col_description(bigint, bigint) does not exist` (SQLSTATE
// 42883). The projection is one expression in a shared query, so its absence
// took the whole column read with it rather than one field
// (stokaro/ptah#2101).
//
// A target without the helper reports every comment empty, which is what it
// was reporting before this column existed.
func (r *Reader) columnCommentExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS column_comment"
	}
	return "COALESCE(col_description(cls.oid, a.attnum), '') AS column_comment"
}

// declaredCollationExpr projects the collation a column declares, empty for one
// it takes from its type. attcollation equals typcollation exactly when the
// column inherits.
//
// On a target whose descriptor states Columns.Collations the comparison reads
// the value, so it is the spelling [pgcollation.Name.Model] writes: the name
// for a collation of pg_catalog, and the schema and the name, each quoted, for
// one of another schema, since two schemas may each hold a collation of one
// name. Every other target keeps the bare name information_schema reports.
func (r *Reader) declaredCollationExpr() string {
	inherited := `WHEN a.attcollation <> 0 AND a.attcollation = coltype.typcollation THEN ''`
	bare := `COALESCE(col.collation_name, attcoll.collname, '')`
	described, _ := platform.Lookup(r.dialect)
	if !described.Columns.Collations {
		return "CASE " + inherited + " ELSE " + bare + " END"
	}
	return "CASE " + inherited +
		` WHEN attcollns.nspname IS NOT NULL AND attcollns.nspname <> 'pg_catalog' THEN ` +
		quotedNameExpr("attcollns.nspname") + ` || '.' || ` + quotedNameExpr("attcoll.collname") +
		` WHEN strpos(` + bare + `, '"') > 0 THEN ` + quotedNameExpr(bare) +
		" ELSE " + bare + " END"
}

// quotedNameExpr is a projection of name as a quoted identifier.
func quotedNameExpr(name string) string { return `'"' || replace(` + name + `, '"', '""') || '"'` }

// typeCollationExpr projects the collation of a type's or an attribute's
// COLLATE clause in the spelling [pgcollation.Name.Model] writes, empty where
// collation is the one of typ, the type it is over.
func typeCollationExpr(collation, typ string) string {
	return `COALESCE((
				SELECT CASE WHEN colln.nspname <> 'pg_catalog' THEN ` + quotedNameExpr("colln.nspname") + ` || '.' || ` + quotedNameExpr("coll.collname") + `
					WHEN strpos(coll.collname, '"') > 0 THEN ` + quotedNameExpr("coll.collname") + `
					ELSE coll.collname END
				FROM pg_collation coll
				JOIN pg_namespace colln ON colln.oid = coll.collnamespace
				WHERE coll.oid = ` + collation + `
				  AND coll.oid <> (SELECT over.typcollation FROM pg_type over WHERE over.oid = ` + typ + `)
			), '') AS declared_collation`
}

// bareTypeSchemaExpr projects the schema of the type format_type prints without
// one, which is any type the search path finds, an array's element type for an
// array. It is empty for a type of pg_catalog and for one that is printed with
// its schema. [Reader.namedType] reads it.
func (r *Reader) bareTypeSchemaExpr(typ string) string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS type_schema"
	}
	return `COALESCE((
				SELECT bare_schema.nspname
				FROM pg_type held_type
				JOIN pg_type bare_type ON bare_type.oid =
					CASE WHEN held_type.typcategory = 'A' AND held_type.typelem <> 0 THEN held_type.typelem ELSE held_type.oid END
				JOIN pg_namespace bare_schema ON bare_schema.oid = bare_type.typnamespace
				WHERE held_type.oid = ` + typ + `
				  AND bare_schema.nspname <> 'pg_catalog'
				  AND pg_type_is_visible(bare_type.oid)
			), '') AS type_schema`
}

// multirangeNameExpr projects the schema and the name of a range type's
// multirange type, both empty on a server without them. PostgreSQL 13 has no
// pg_range.rngmultitypid, and a query that names a missing column fails, so the
// column is read out of the row by its name.
func (r *Reader) multirangeNameExpr() string {
	if !r.caps.Has(capability.RangeTypes) {
		return "'' AS multirange_schema, '' AS multirange_name"
	}
	read := func(column string) string {
		return `COALESCE((
				SELECT ` + column + `
				FROM pg_type multi
				JOIN pg_namespace multin ON multin.oid = multi.typnamespace
				WHERE multi.oid::text = to_jsonb(rng) ->> 'rngmultitypid'
			), '')`
	}
	return read("multin.nspname") + " AS multirange_schema, " + read("multi.typname") + " AS multirange_name"
}

// namedType is spelled, which format_type printed, with schema in front where a
// description of this connection does not find the type by its bare name.
// schema is the one the type is in, and empty for a type of pg_catalog and for
// one that is printed with its schema.
//
// A search path of several schemas finds a type of the second one by its bare
// name too, and a description reads a bare name in the connection's schema.
func (r *Reader) namedType(schema, spelled string) string {
	ref, ok := pgtypename.Parse(spelled)
	if schema == "" || schema == r.schema || schema == "pg_catalog" || !ok || ref.Schema != "" {
		return spelled
	}
	ref.Schema = schema
	return ref.String()
}

// notNullConstraintNameExpr reads the name PostgreSQL 18 keeps for a column's
// NOT NULL.
//
// A correlated subquery rather than a join, deliberately. This projection is
// already several joins deep, and PGAdapter refuses a query past twenty of them
// outright -- one extra reference took a whole currentCatalog read with it once
// (stokaro/ptah#2101 has the shape, stokaro/ptah#2161 the key).
//
// conkey holds one element for a NOT NULL, which is what makes the array
// equality an identity rather than a containment test: a multi-column
// constraint sharing the column would not match, and must not, because it is a
// different constraint.
//
// A target without the capability reports every name empty. That is not a
// degradation: PostgreSQL 17 records nothing to report, so the read would find
// nothing to return even if it ran.
func (r *Reader) notNullConstraintNameExpr() string {
	if !r.caps.Has(capability.NamedNotNullConstraints) {
		return "'' AS not_null_constraint_name"
	}
	return `COALESCE((
				SELECT con.conname
				FROM pg_constraint con
				WHERE con.conrelid = cls.oid
					AND con.contype = 'n'
					AND con.conkey = ARRAY[a.attnum]
			), '') AS not_null_constraint_name`
}

func (r *Reader) ownedSequenceExpr() string {
	if !r.caps.Has(capability.Sequences) || !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS owned_sequence_name"
	}
	if r.readsCatalogUnfiltered() {
		return "COALESCE(" + pgcatalogview.OwnedSequence("cls.oid", "a.attnum") + ", '') AS owned_sequence_name"
	}
	return `COALESCE(
				pg_get_serial_sequence(
					format('%I.%I', col.table_schema, col.table_name),
					col.column_name
				),
				''
			) AS owned_sequence_name`
}

// tableCommentExpr renders the projection carrying a table's stored comment,
// or a constant where pg_catalog's helpers do not resolve.
//
// The currentCatalog is named. `obj_description(oid)` with one argument searches every
// system currentCatalog, and PostgreSQL's own documentation deprecates it for that
// reason: an OID is unique within a currentCatalog and not across them. Measured on
// CockroachDB 25.4, an uncommented table answered
//
//	Calculates y-intercept of the least-squares-fit linear equation determined
//	by the (X, Y) pairs.
//
// which is a builtin function's documentation reached through a colliding OID.
// The two-argument form answers NULL for the same table and the comment for a
// commented one. Nothing noticed while the value was read and never compared;
// the first comparison that used it planned `COMMENT ON TABLE ... IS NULL`
// against every CockroachDB table (stokaro/ptah#2168).
//
// The schema projection above has always named its catalog.
func (r *Reader) tableCommentExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' as table_comment"
	}
	return "COALESCE(obj_description(c.oid, 'pg_class'), '') as table_comment"
}

// estimatedRowsExpr renders the row-count estimate, falling back to pg_class
// alone where the statistics views are absent.
//
// reltuples survives on a currentCatalog with no pg_stat_all_tables -- measured on
// Spanner, which answers `0.0` for it and `relation "pg_stat_all_tables" does
// not exist` for the view. Keeping the pg_class half rather than dropping the
// estimate entirely is what lets the tri-state below still mean something
// (stokaro/ptah#942).
func (r *Reader) estimatedRowsExpr() string {
	if !r.caps.Has(capability.CatalogRowStatistics) {
		return "COALESCE(GREATEST(c.reltuples::bigint, 0), 0) AS estimated_rows"
	}
	return "COALESCE(GREATEST(c.reltuples::bigint, st.n_live_tup, 0), 0) AS estimated_rows"
}

// rowStatisticsJoin joins the statistics view the estimate reads, or nothing.
func (r *Reader) rowStatisticsJoin() string {
	if !r.caps.Has(capability.CatalogRowStatistics) {
		return ""
	}
	return "LEFT JOIN pg_stat_all_tables st ON st.relid = c.oid"
}

// domainBaseTypeExpr renders a domain's base type as the server spells it, or
// a constant where pg_catalog's helpers do not resolve.
//
// A currentCatalog without format_type has no domains either -- domains are a
// PostgreSQL type-system feature -- so the query returns no rows and the
// constant is never read. It exists because the function name is resolved
// before the empty result is (stokaro/ptah#942).
func (r *Reader) domainBaseTypeExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS base_type"
	}
	return "format_type(t.typbasetype, t.typtypmod) AS base_type"
}

// The projections below all read a pg_catalog helper, and all answer with a
// constant where those helpers do not resolve. Each is separate rather than one
// switch because the SQL differs; the decision they share is one capability.
// See [capability.PostgresCatalogFunctions].

func (r *Reader) domainCheckExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS check_expr"
	}
	return `COALESCE((
				SELECT string_agg(pg_get_expr(c.conbin, c.conrelid), ' AND ')
				FROM pg_constraint c
				WHERE c.contypid = t.oid AND c.contype = 'c'
			), '') AS check_expr`
}

func (r *Reader) indexCommentExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' as index_comment"
	}
	return "COALESCE(obj_description(i.oid, 'pg_class'), '') as index_comment"
}

func (r *Reader) indexPredicateExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' as predicate"
	}
	return "COALESCE(pg_get_expr(ix.indpred, ix.indrelid), '') as predicate"
}

func (r *Reader) constraintCheckExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "''"
	}
	return `COALESCE(max(CASE
					WHEN pc.contype = 'c' THEN pg_get_expr(pc.conbin, pc.conrelid)
				END), '')`
}

func (r *Reader) constraintDefinitionExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "''"
	}
	return "COALESCE(max(pg_get_constraintdef(pc.oid)), '')"
}

// formattedTypeExpr renders the projection that spells a column's type the way
// the server does, or a constant where pg_catalog's helpers do not resolve.
//
// A third shape reads it: a column whose type belongs to an extension. Such a
// type is reported by information_schema as the bare category USER-DEFINED with
// no modifier in any field, so vector(384) came back as vector and the
// dimension -- the only part that makes the column indexable -- was gone. The
// replay was then refused by the server with "column does not have dimensions"
// while --dry-run against the source still answered "Schema is synced", because
// both sides of that comparison read through this projection (stokaro/ptah#2121).
//
// atttypmod is what keeps that branch off everything else. An enum and a
// composite type are USER-DEFINED too and carry -1, so their spelling does not
// change; a domain is already covered by domain_name; and varchar and the other
// sized built-ins are not USER-DEFINED at all, so the sized-type branches and
// the SERIAL detection downstream stay where #1138 left them.
//
// An interval that keeps some of its fields is read the same way, because they have no
// other home here: information_schema's data_type says `interval` for `interval year to
// month`. atttypmod holds a mask of the fields above its low 16 bits, all 15 set for a
// column that keeps every field, which leaves `interval(3)` to datetime_precision. Without
// this a column holding those fields reads as holding all of them, a declaration of those
// fields plans a change on every run, and one of plain `interval` over them plans none.
//
// A bpchar without a length is read the same way. information_schema calls it
// character and reports no length, and the type character without a length is
// character(1): a document that says so refuses every longer value the column
// holds.
//
// A type outside the schemas read and the search path needs its schema.
// [Reader.typeOffThePath] asks the server for that spelling.
//
// The expression it replaces reads format_type inside a CASE that only an array
// or a domain column takes. That is not enough on a currentCatalog without the
// function: the name is resolved before any row is, so a branch no row would
// take still refuses the statement. Spanner has neither arrays nor domains, so
// the constant loses nothing there (stokaro/ptah#942).
func (r *Reader) formattedTypeExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS formatted_type"
	}
	if r.dialect == platform.CockroachDB {
		// format_type answers `interval` for `interval year to month` here, and the
		// catalog's own column keeps the fields. It answers `text(9)[]` for a
		// `string(5)[]`, a width with four bytes of header in it. Measured on v26.3.5.
		return `CASE WHEN data_type = 'interval' AND col.crdb_sql_type LIKE 'INTERVAL %' THEN col.crdb_sql_type
				WHEN data_type = 'ARRAY' AND col.crdb_sql_type LIKE 'STRING(%' THEN col.crdb_sql_type
				WHEN data_type = 'ARRAY' OR col.domain_name IS NOT NULL
				OR (data_type = 'USER-DEFINED' AND a.atttypmod <> -1)
				OR (` + r.typeOffThePath() + `)
				THEN format_type(a.atttypid, a.atttypmod)
				ELSE ''
			END AS formatted_type`
	}
	return `CASE WHEN data_type = 'ARRAY' OR col.domain_name IS NOT NULL
				OR (data_type = 'USER-DEFINED' AND a.atttypmod <> -1)
				OR (data_type = 'character' AND a.atttypmod = -1)
				OR (data_type = 'interval' AND a.atttypmod <> -1 AND (a.atttypmod >> 16) & 32767 <> 32767)
				OR (` + r.typeOffThePath() + `)
				THEN format_type(a.atttypid, a.atttypmod)
				ELSE ''
			END AS formatted_type`
}

// typeOffThePath is the condition that a column's type is a user-defined one
// whose bare name does not say which type it is: its schema is not read, and
// the session's search path does not find it. Reported as kind, the type a.kind
// of a column of b is another type wherever a statement that names kind runs: a
// plan for a session on public builds the column with public.kind.
//
// A type an extension owns stays bare, since a declaration names it so whichever
// schema the extension is installed in. The schemas read are the parameters
// after the first, in the order of [Reader.schemasToRead].
func (r *Reader) typeOffThePath() string {
	return `data_type = 'USER-DEFINED' AND col.udt_schema NOT IN (` + postgresPlaceholdersFrom(2, len(r.schemasToRead())) + `)
					AND NOT pg_type_is_visible(a.atttypid)
					AND NOT EXISTS (SELECT 1 FROM pg_depend member WHERE member.classid = 'pg_type'::regclass
						AND member.objid = a.atttypid AND member.deptype = 'e')`
}

// readColumnsForSchema reads all columns in a schema in one currentCatalog query and
// groups them by table name.
func (r *Reader) readColumnsForSchema(ctx context.Context, schemaName string) (map[string][]catalog.Column, error) {
	columnsQuery := `
		SELECT
			col.table_name,
			column_name,
			data_type,
			udt_name,
			-- information_schema erases an array's element type: data_type is
			-- the bare category "ARRAY" and character_maximum_length is null,
			-- so varchar(100)[] cannot be reconstructed from either. Only
			-- format_type carries it. Read for array and domain columns alone:
			-- preferring it everywhere would change the type string for every
			-- column and reach the SERIAL detection and the sized-type
			-- branches downstream (stokaro/ptah#1138).
			--
			-- It erases a domain the same way. data_type for a column of
			-- domain positive_int is its base type, "integer", so the column
			-- was rebuilt without the domain's CHECK and nothing said so;
			-- domain_name is how information_schema records that the
			-- declared type was a domain, and format_type spells it the way
			-- the server does, schema-qualifying it when the search path
			-- needs that. Measured against the pinned binary v1.3.0, which
			-- reports "type":"positive_int" here, so this is also the
			-- compatible answer. See #1242.
			` + r.formattedTypeExpr() + `,
			-- The same format_type answer means two different things, and only
			-- this column separates them: for an array it is a TYPE, and for a
			-- domain it is the IDENTIFIER its author picked. A comparator that
			-- normalizes the two the same way lets a name decide whether a
			-- column changed -- a domain named "waypoint" contains "int" and one
			-- named "context" contains "text". A domain over an array is
			-- reported with data_type 'ARRAY' just like a plain array column, so
			-- the distinction cannot be recovered downstream (stokaro/ptah#1138).
			--
			-- The Atlas-compatible JSON inspect surface reads the same fact for
			-- the same reason: measured against the pinned binary v1.3.0, an
			-- array column prints "type":"ARRAY" while a domain column prints
			-- "type":"positive", schema-qualified to "doms.positive" when the
			-- domain is off the search path. Carrying the fact separately is
			-- what lets each consumer pick, instead of every consumer
			-- re-deriving it from a coincidence of which other field is empty
			-- (stokaro/ptah#1242).
			COALESCE(col.domain_name, '') AS domain_name,
			-- And the schema that holds it, because the name is only half of a
			-- domain's identity. public.status and other.status are two types;
			-- a comparator given "status" for both reports no change for a
			-- column that must be converted, and the DROP DOMAIN ... CASCADE
			-- the plan keeps then takes the column. Read raw rather than
			-- through outputSchema: the domain may live outside the schemas
			-- being read, and blanking it there is exactly the erasure this
			-- projection exists to prevent (stokaro/ptah#1138).
			COALESCE(col.domain_schema, '') AS domain_schema,
			-- A domain's NOT NULL belongs to the type, not to each column.
			-- information_schema reports effective nullability; using it here
			-- would add a column constraint on export and replan it forever.
			CASE WHEN col.domain_name IS NOT NULL
			     THEN CASE a.attnotnull WHEN true THEN 'NO' WHEN false THEN 'YES' ELSE col.is_nullable END
			     ELSE col.is_nullable END AS is_nullable,
			column_default,
			character_maximum_length,
			numeric_precision,
			numeric_scale,
			datetime_precision,
			-- The collation the column declares, empty for one it takes from
			-- its type: the database default for text, C for name, and a
			-- domain's own collation for a column of that domain, citext's
			-- included. attcollation equals typcollation exactly when the
			-- column inherits; a column declared COLLATE "default" on a domain
			-- that carries another one declares "default", which
			-- information_schema hides. CockroachDB fills both the same way.
			-- A zero attcollation is a type with no collation.
			` + r.declaredCollationExpr() + ` AS declared_collation,
			-- The collation the column compares with, declared or inherited,
			-- empty for the database default. A migration linter compares it
			-- with an ALTER COLUMN ... TYPE ... COLLATE clause: a restated
			-- collation is a no-op and a changed one rebuilds every index on
			-- the column, and only this value tells the two apart
			-- (stokaro/ptah#2957).
			COALESCE(col.collation_name, '') AS collation_name,
			ordinal_position,
			` + r.generatedKindExpr() + `,
			` + r.generatedExpressionExpr() + `,
			COALESCE(a.attidentity, '') AS identity_kind,
			` + r.columnCommentExpr() + `,
			` + r.notNullConstraintNameExpr() + `,
			` + r.ownedSequenceExpr() + `,
			-- udt_name says which type a user-defined column has and not
			-- which schema holds it, so a declaration naming the schema could
			-- not be told from one naming a same-named type elsewhere
			-- (stokaro/ptah#3620).
			COALESCE(col.udt_schema, '') AS udt_schema
		FROM ` + r.columnsSource() + `
		JOIN pg_namespace n ON n.nspname = col.table_schema
		JOIN pg_class cls ON ` + relationByName("cls", "n.oid", "col.table_name") + `
		LEFT JOIN pg_attribute a ON a.attrelid = cls.oid
			AND a.attname = col.column_name
			AND NOT a.attisdropped
		LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
		LEFT JOIN pg_type coltype ON coltype.oid = a.atttypid
		LEFT JOIN pg_collation attcoll ON attcoll.oid = a.attcollation
		LEFT JOIN pg_namespace attcollns ON attcollns.oid = attcoll.collnamespace
		WHERE col.table_schema = $1
		AND col.table_name NOT IN (` + revisiontable.NativeSQLNames + `)
		` + r.hiddenColumnFilter() + `
		ORDER BY col.table_name, col.ordinal_position`

	args := []any{schemaName}
	if r.caps.Has(capability.PostgresCatalogFunctions) {
		args = append(args, stringsToAny(r.schemasToRead())...)
	}
	rows, err := r.catalogQuery(ctx, columnsQuery, schemaName, args[1:]...)
	if err != nil {
		return nil, fmt.Errorf("failed to query columns: %w", err)
	}
	defer rows.Close()

	columnsByTable := make(map[string][]catalog.Column)
	reported := make(map[columnKey]string)
	for rows.Next() {
		var col catalog.Column
		var generatedKind string
		var generatedExpression string
		var identityKind string
		var ownedSequenceName string
		var tableName string
		err := rows.Scan(
			&tableName,
			&col.Name,
			&col.DataType,
			&col.UDTName,
			&col.FormattedType,
			&col.DomainName,
			&col.DomainSchema,
			&col.IsNullable,
			&col.ColumnDefault,
			&col.CharacterMaxLength,
			&col.NumericPrecision,
			&col.NumericScale,
			&col.DatetimePrecision,
			&col.Collate,
			&col.EffectiveCollate,
			&col.OrdinalPosition,
			&generatedKind,
			&generatedExpression,
			&identityKind,
			&col.Comment,
			&col.NotNullConstraintName,
			&ownedSequenceName,
			&col.UDTSchema,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan column: %w", err)
		}
		col.FormattedType = r.userTypeSpelling(col)
		col.NumericScale = r.signedNumericScale(col.NumericScale)
		if generatedExpression != "" {
			col.GeneratedExpression = &generatedExpression
			col.GeneratedKind = postgresGeneratedKind(generatedKind)
		}
		col.IdentityGeneration = postgresIdentityGeneration(identityKind)
		col.FormattedType = cockroachSizedString(r.dialect, col)
		col.ColumnDefault = r.cockroachSequenceDefault(col.ColumnDefault)
		if col.IdentityGeneration != "" {
			// An identity column takes no default of its own. CockroachDB
			// v25.4.21 reports its identity sequence's nextval in
			// column_default, where v26.4.1 and PostgreSQL report NULL. Read
			// as a default, it makes the plan drop the default and the
			// identity sequence on every run.
			col.ColumnDefault = nil
		}

		tableName = catalogTableKey(schemaName, rows.schema, tableName)
		col.OwnedSequence = sequenceInSchema(ownedSequenceName, rows.schema)
		if ownedSequenceName != "" {
			reported[columnKey{table: tableName, column: col.Name}] = ownedSequenceName
		}
		if col.ColumnDefault != nil {
			defaultVal := *col.ColumnDefault
			col.IsAutoIncrement = col.OwnedSequence != "" &&
				strings.Contains(strings.ToLower(defaultVal), "nextval(")
		}

		columnsByTable[tableName] = append(columnsByTable[tableName], col)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := r.readIdentityOptions(ctx, schemaName, columnsByTable); err != nil {
		return nil, err
	}
	if err := r.readColumnSequences(ctx, schemaName, columnsByTable, reported); err != nil {
		return nil, err
	}
	return columnsByTable, nil
}

// signedNumericScale is the scale of a numeric column as it was declared.
// PostgreSQL 15 and later take a negative scale, numeric(5,-2) for a value
// rounded to hundreds, and keep it as an 11-bit two's complement field of the
// type modifier. information_schema prints that field without its sign, 2046
// for -2. No declared scale is above 1000, so a larger value is a negative one.
func (r *Reader) signedNumericScale(reported *int) *int {
	const signBit, fieldSize = 1024, 2048
	if reported == nil || *reported < signBit || r.dialect == platform.CockroachDB {
		return reported
	}
	return new(*reported - fieldSize)
}

// singleByteType is the name data_type and format_type give PostgreSQL's
// one-byte type, quotes included.
const singleByteType = `"char"`

// userTypeSpelling is the spelling of a column whose type is an enum, a
// composite, a range or an extension's type, where udt_name alone does not say
// it: the name needs quotes, the type is outside the schema the read describes
// by bare names, or a built-in type hides it. The query fills FormattedType for
// a type with a modifier, an array and a domain, and that spelling gets the
// schema too where the search path let the server leave it out; see
// [Reader.namedType].
//
// A type of the connection's own schema stays bare, as format_type prints it;
// see [Reader.nameDescribedColumnTypes] for a read that names every schema.
//
// The built-in type "char" needs its quotes as well: char without them is
// character(1), and udt_name has none.
func (r *Reader) userTypeSpelling(col catalog.Column) string {
	if col.DomainName == "" && col.FormattedType == "" && col.DataType == singleByteType {
		return singleByteType
	}
	schema := col.UDTSchema
	if col.DomainName != "" {
		schema = col.DomainSchema
	}
	if col.FormattedType != "" || !strings.EqualFold(col.DataType, "USER-DEFINED") || col.UDTName == "" {
		return r.namedType(schema, col.FormattedType)
	}
	schema = ""
	if col.UDTSchema != r.schema || pgtypename.BuiltIn(pgtypename.Spell("", col.UDTName)) {
		schema = col.UDTSchema
	}
	if spelled := pgtypename.Spell(schema, col.UDTName); spelled != col.UDTName {
		return spelled
	}
	return ""
}

// nameDescribedColumnTypes names the schema of each column's type that schema
// describes as an object, in a read that names the schema of every object:
// two of its schemas may hold a type of one name, and the bare name says
// neither. A type no object describes, such as citext, stays bare where the
// connection finds it by that name.
func (r *Reader) nameDescribedColumnTypes(schema *catalog.Database) {
	if !r.qualified {
		return
	}
	described := make(map[pgtypename.Declaration]bool, len(schema.Enums))
	for _, enum := range schema.Enums {
		described[pgtypename.Declaration{Schema: enum.Schema, Name: enum.Name}] = true
	}
	for _, defined := range schemaext.DefinedTypes(schema.FeatureObjects) {
		described[pgtypename.Declaration{Schema: defined.ID.Schema.Source, Name: defined.ID.Name.Source}] = true
	}
	for i := range schema.Tables {
		for j := range schema.Tables[i].Columns {
			column := &schema.Tables[i].Columns[j]
			if column.DomainName == "" && strings.EqualFold(column.DataType, "USER-DEFINED") &&
				described[pgtypename.Declaration{Schema: column.UDTSchema, Name: column.UDTName}] {
				column.FormattedType = pgtypename.Spell(column.UDTSchema, column.UDTName)
			}
		}
	}
}

// cockroachNextvalDefault is a nextval default as CockroachDB prints it: the
// sequence qualified, and the cast in upper case. A name that needs quoting is
// left out, and such a default stays as the server printed it.
var cockroachNextvalDefault = regexp.MustCompile(`^nextval\('(?:([^'".]+)\.)?([^'".]+)'::REGCLASS\)$`)

// cockroachSequenceDefault spells a CockroachDB nextval default the way
// PostgreSQL's read does. CockroachDB reads `nextval('s')` back as
// `nextval('public.s'::REGCLASS)`, measured on v26.3.2, where PostgreSQL leaves
// out the schema a name reaches by default. Compared as printed, a declared default
// differs on every run, and the plan sets it again each time.
func (r *Reader) cockroachSequenceDefault(columnDefault *string) *string {
	if r.dialect != platform.CockroachDB || columnDefault == nil {
		return columnDefault
	}
	parts := cockroachNextvalDefault.FindStringSubmatch(*columnDefault)
	if parts == nil {
		return columnDefault
	}
	// The schema the connection resolves a name to is left out, as PostgreSQL
	// prints it, on a qualified read as well: this is the default's text, not
	// a name the read records.
	name := parts[2]
	if parts[1] != "" && parts[1] != r.schema {
		name = parts[1] + "." + name
	}
	return new("nextval('" + name + "'::regclass)")
}

// sequenceInSchema answers the bare name of the sequence pg_get_serial_sequence
// reported for a column of schema, or "" when it reported none or one in
// another schema. The server quotes each part that needs it, as quote_ident
// does, so the parts are read back through the same rules.
func sequenceInSchema(reported, schema string) string {
	ref, ok := tableref.Parse(reported)
	if !ok || !ref.Qualified || ref.Schema != schema {
		return ""
	}
	return ref.Name
}

// keepColumnSequencesOnly clears a column's OwnedSequence, OwnedSequenceType and
// IsAutoIncrement where the sequence is described on its own, in sequences.
//
// pg_get_serial_sequence names every sequence a column owns, and on CockroachDB
// every sequence a column draws from as well, measured on v26.3.2. The read of
// the sequences decides which of them is part of its column. That read is the
// one answer: a sequence OWNED BY a column that does not draw from it, or by a
// domain column, or one a CockroachDB column only draws from, is described as a
// sequence of its own, and a grant on it belongs to that sequence rather than
// to a column. A default on such a sequence is an ordinary default. Read as the
// column's own, the comparison leaves it alone, and the plan drops the sequence
// under it, which the server refuses.
//
// A column left owning its sequence names it there alone, so its
// DefaultSequence is cleared; see [catalog.Column.DefaultSequence].
func keepColumnSequencesOnly(tables []catalog.Table, sequences []catalog.Sequence) {
	described := make(map[string]bool, len(sequences))
	for _, sequence := range sequences {
		described[catalog.QualifyTableName(sequence.Schema, sequence.Name)] = true
	}
	for i := range tables {
		table := &tables[i]
		for j := range table.Columns {
			column := &table.Columns[j]
			if column.OwnedSequence != "" &&
				described[catalog.QualifyTableName(table.Schema, column.OwnedSequence)] {
				column.OwnedSequence, column.OwnedSequenceType = "", ""
				column.IsAutoIncrement = false
			}
			if column.OwnedSequence != "" {
				column.DefaultSequenceSchema, column.DefaultSequence = "", ""
			}
		}
	}
}

// cockroachSizedString answers the spelling a CockroachDB STRING(n) column is
// compared and inspected by, and the column's FormattedType otherwise.
//
// CockroachDB reports a column declared STRING(10) as data_type text with a
// character_maximum_length of 10, a type of its own rather than VARCHAR(10),
// which it reports as character varying. Measured on v26.3.2. Read as text,
// the width is gone: STRING(10) and STRING(20) read the same, and a schema
// inspect writes the column unbounded. Spelled text(10), the server refuses
// it as a syntax error, so the spelling is the server's own STRING(10)
// (stokaro/ptah#4059).
func cockroachSizedString(dialect string, column catalog.Column) string {
	if dialect != platform.CockroachDB || column.FormattedType != "" ||
		!strings.EqualFold(column.DataType, "text") || column.CharacterMaxLength == nil {
		return column.FormattedType
	}
	return fmt.Sprintf("STRING(%d)", *column.CharacterMaxLength)
}

// postgresGeneratedKind maps pg_attribute.attgenerated to a generated kind: "s"
// is a STORED column, and "v" a VIRTUAL one, which PostgreSQL builds from
// version 18 and CockroachDB builds too. Any other code is a column that is
// not generated, and reads as no kind.
func postgresGeneratedKind(code string) string {
	switch code {
	case "s":
		return "STORED"
	case "v":
		return "VIRTUAL"
	default:
		return ""
	}
}

// postgresIdentityGeneration maps pg_attribute.attidentity to the canonical
// identity-generation spelling used across Ptah: "a" (GENERATED ALWAYS AS
// IDENTITY) becomes "ALWAYS", "d" (GENERATED BY DEFAULT AS IDENTITY) becomes
// "BY_DEFAULT", and anything else (including plain and SERIAL columns) is empty.
func postgresIdentityGeneration(code string) string {
	switch code {
	case "a":
		return "ALWAYS"
	case "d":
		return "BY_DEFAULT"
	default:
		return ""
	}
}

// readEnums reads all enum types
func (r *Reader) readEnums(ctx context.Context) ([]catalog.Enum, error) {
	var enums []catalog.Enum
	for _, schemaName := range r.catalogScopes() {
		schemaEnums, err := r.readEnumsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		enums = append(enums, schemaEnums...)
	}
	return enums, nil
}

func (r *Reader) readEnumsForSchema(ctx context.Context, schemaName string) ([]catalog.Enum, error) {
	// enumsortorder is ordered BY and deliberately not selected. It is a float4,
	// not an integer: initial members take 1..n, and a value added with BEFORE
	// or AFTER takes a position between its neighbors, so `ADD VALUE
	// 'processing' BEFORE 'sent'` on a two-member type produces 1, 1.5, 2. The
	// reader scanned that column into an int purely to discard it, and the
	// fractional position it was never asked about failed the scan -- taking the
	// whole schema read down with it, for a type PostgreSQL considers ordinary
	// (stokaro/ptah#2719).
	//
	// Selecting a value only to throw it away is what made a column this reader
	// has no use for able to fail it. The order the rows arrive in IS the
	// answer, and ORDER BY delivers that without the value crossing the wire.
	//
	// pg_enum has a row per value and none for CREATE TYPE e AS ENUM (), so the
	// type comes from pg_type and its values are joined to it.
	enumsQuery := `
		SELECT
			t.typname AS enum_name,
			e.enumlabel AS enum_value,
			` + r.typeCommentExpr() + `,
			` + r.enumAccessExpr() + `
		FROM pg_type t
		LEFT JOIN pg_enum e ON t.oid = e.enumtypid
		JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		WHERE t.typtype = 'e' AND n.nspname = $1` + r.extensionOwnedTypeFilter() + `
		ORDER BY t.typname, e.enumsortorder`

	rows, err := r.catalogQuery(ctx, enumsQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query enums: %w", err)
	}
	defer rows.Close()

	type enumID struct{ schema, name string }
	enumMap := make(map[enumID][]string)
	// The comment and the access are the type's, so every row of one enum
	// carries the same ones.
	enumComments, enumAccesses := make(map[enumID]string), make(map[enumID]*catalog.TypeAccess)
	// The order the rows arrive in, which the query's ORDER BY already fixed.
	// Ranging enumMap to build the result discarded it, so two reads of one
	// unchanged schema returned the enum TYPES in different orders while the
	// values inside each stayed put (stokaro/ptah#2712). catalog.Database.Enums
	// serializes as a JSON slice that schema fingerprints and a plan artifact's
	// current_schema_digest hash, so the swap reads as a stale plan.
	var enumOrder []enumID
	for rows.Next() {
		var enumName, comment, access string
		var enumValue sql.NullString
		err := rows.Scan(&enumName, &enumValue, &comment, &access)
		if err != nil {
			return nil, fmt.Errorf("failed to scan enum: %w", err)
		}
		key := enumID{rows.schema, enumName}
		enumComments[key] = comment
		if enumAccesses[key], err = enumAccess(access); err != nil {
			return nil, fmt.Errorf("enum %s: %w", enumName, err)
		}

		if _, seen := enumMap[key]; !seen {
			enumOrder = append(enumOrder, key)
			enumMap[key] = make([]string, 0)
		}
		if enumValue.Valid {
			enumMap[key] = append(enumMap[key], enumValue.String)
		}
	}
	// The terminal error, which a mid-stream driver or server failure surfaces
	// HERE and nowhere else: rows.Next() answers false for a closed result set
	// exactly as it does for an exhausted one, so a read that lost its
	// connection after the third row returns the first three and reports
	// success (stokaro/ptah#2720). catalog.Database.Enums feeds a schema
	// fingerprint and a plan's current_schema_digest, so a short answer is not
	// a smaller read -- it is enum types the planner is about to CREATE and
	// values it is about to add, from a schema that already has them.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read enums for schema %s: %w", schemaName, err)
	}

	// Nil rather than an empty slice, for the reason the MySQL constraint read
	// states: catalog.Database.Enums has no `omitempty`, so `null` and `[]` are
	// different bytes in the fingerprint this fix exists to stabilize.
	var enums []catalog.Enum
	for _, name := range enumOrder {
		values := enumMap[name]
		enums = append(enums, catalog.Enum{
			Name: name.name,
			// Same convention as tables, views and domains: blank for the
			// connection's own schema, named otherwise. Filters rebuild the
			// qualified spelling from the connection's default, which is what
			// makes `--exclude app.color` reach this enum (stokaro/ptah#933).
			Schema:  r.outputSchema(name.schema),
			Values:  values,
			Comment: enumComments[name],
			Access:  enumAccesses[name],
		})
	}

	return enums, nil
}

// readUserTypesInto reads PostgreSQL domains, composite types, and range types
// and assigns them onto schema. Split out of ReadSchema to keep that method's
// cyclomatic complexity manageable.
func (r *Reader) readUserTypesInto(ctx context.Context, schema *catalog.Database) error {
	// The whole read is skipped rather than gated projection by projection: it
	// joins pg_depend, and a missing relation is not something a constant can
	// stand in for the way a missing function is. A target without the type
	// system has nothing here to find either way (stokaro/ptah#942).
	//
	// A domain or composite type the target holds but this read cannot reach
	// is recorded as a common not-described kind, as an extension is: the
	// common record is the one every document writes, and the owner folds it
	// into its coverage before it compares. A range limit is the owner's own.
	if !r.caps.Has(capability.CatalogDependencies) {
		for _, entry := range []struct {
			kind  coverage.Kind
			holds capability.Capability
		}{
			{coverage.Domain, capability.DomainTypes}, {coverage.Composite, capability.CompositeTypes},
		} {
			if r.caps.Has(entry.holds) {
				schema.NotDescribed = schema.NotDescribed.With(coverage.Object{Kind: entry.kind, Reason: coverage.Unsupported,
					Provenance: coverage.DerivedFromTarget})
			}
		}
		knowledge := schemaext.Knowledge{State: schemaext.Complete}
		if r.caps.Has(capability.RangeTypes) {
			knowledge = schemaext.Knowledge{State: schemaext.Uninspected, Reason: "range type dependencies are unavailable"}
		}
		return recordTypeCoverage(schema, knowledge)
	}
	domains, err := r.readDomains(ctx)
	if err != nil {
		return fmt.Errorf("failed to read domains: %w", err)
	}

	composites, empty, err := r.readComposites(ctx)
	if err != nil {
		return fmt.Errorf("failed to read composite types: %w", err)
	}

	ranges, err := r.readRanges(ctx)
	if err != nil {
		return fmt.Errorf("failed to read range types: %w", err)
	}
	for _, object := range slices.Concat(domains, composites, ranges) {
		schema.FeatureObjects, err = schema.FeatureObjects.With(object)
		if err != nil {
			return err
		}
	}
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, empty...)
	return recordTypeCoverage(schema, schemaext.Knowledge{State: schemaext.Complete}, r.emptyComposites(empty)...)
}

// extensionOwnedTypeExclusion is the correlated NOT EXISTS that keeps a type an
// extension owns out of a description. It is written once and shared by the
// enum, domain, composite and range reads because they ask the same question
// of the same catalog and copies of it drift.
//
// The predicate correlates on `t`, which every one of those queries spells for
// its pg_type row.
//
// The reasoning is the one [Reader.readFunctionsForSchema] already carries for
// functions -- an extension's members "cannot be dropped independently and
// should be managed by the extension" -- and it was never applied to its catalog.
// A description that declares both `extension "lo"` and `domain "lo"` cannot be
// replayed, because CREATE EXTENSION makes the domain and the second
// declaration collides with it. Measured on PostgreSQL 17.10 (stokaro/ptah#1294):
//
//	CREATE EXTENSION lo;
//	CREATE TABLE docs (id integer PRIMARY KEY, payload lo);
//
//	Error: materialize schema on dev database: ... ERROR: type "lo" already
//	exists (SQLSTATE 42710)  SQL: CREATE DOMAIN "lo" AS oid;
//
// classid is part of the predicate rather than left to objid alone: a pg_depend
// row names its object by (classid, objid), and OIDs are drawn from one counter
// shared by every currentCatalog, so objid on its own can collide with a row of another
// class.
//
// Ownership is asked of pg_depend rather than of the type's NAME. A user type
// named close to an extension's -- `lo_own` beside `lo` -- is a user type, and a
// name filter would have to spell `NOT LIKE` with an ESCAPE clause to avoid
// treating its underscore as a wildcard, a mistake this reader has already had
// to correct elsewhere (stokaro/ptah#1291). The currentCatalog edge has no such
// failure mode.
const extensionOwnedTypeExclusion = `
		AND NOT EXISTS (
			SELECT 1 FROM pg_depend extdep
			WHERE extdep.classid = 'pg_type'::regclass
			  AND extdep.objid = t.oid
			  AND extdep.deptype = 'e'
		)`

// extensionOwnedTypeFilter is [extensionOwnedTypeExclusion] for a read that
// also runs on a target without pg_depend, where it filters nothing: the
// relation is resolved before any row is, and a target without it has no
// extension to own a type.
func (r *Reader) extensionOwnedTypeFilter() string {
	if !r.caps.Has(capability.CatalogDependencies) {
		return ""
	}
	return extensionOwnedTypeExclusion
}

// typeCommentExpr renders the projection carrying a domain's, a composite's or
// a range's own comment, correlated on the query's pg_type row `t`, or a
// constant where pg_catalog's helpers do not resolve.
//
// The catalog is named for the reason tableCommentExpr gives. On CockroachDB
// the function answers NULL for every type, because the comment is stored
// under the type's descriptor ID rather than its pg_type OID; the comparison
// does not read type comments there (capability.TypeComments).
func (r *Reader) typeCommentExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS type_comment"
	}
	return "COALESCE(obj_description(t.oid, 'pg_type'), '') AS type_comment"
}

// readDomains reads PostgreSQL domain types (typtype='d').
func (r *Reader) readDomains(ctx context.Context) ([]schemaext.Object, error) {
	var domains []schemaext.Object
	for _, schemaName := range r.catalogScopes() {
		schemaDomains, err := r.readDomainsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		domains = append(domains, schemaDomains...)
	}
	return domains, nil
}

type domainRow struct {
	ref   objectidentity.ID
	value pgtype.ObservedDomain
}

func (r *Reader) readDomainsForSchema(ctx context.Context, schemaName string) ([]schemaext.Object, error) {
	query := `
		SELECT
			n.nspname AS schema_name,
			t.typname AS domain_name,
			` + r.domainBaseTypeExpr() + `,
			` + r.bareTypeSchemaExpr("t.typbasetype") + `,
			` + typeCollationExpr("t.typcollation", "t.typbasetype") + `,
			t.typnotnull AS not_null,
			-- typdefault is the text the creating session printed, and the names
			-- in it have a schema or not as that session's search path said. The
			-- parsed expression is printed for this session, as a CHECK is.
			COALESCE(pg_get_expr(t.typdefaultbin, 0), t.typdefault, '') AS default_value,
			` + r.domainCheckExpr() + `,
			COALESCE((SELECT c.collname FROM pg_collation c
				WHERE c.oid = t.typcollation AND c.collname <> 'default'), '') AS collation_name,
			` + r.typeCommentExpr() + `
		FROM pg_type t
		JOIN pg_namespace n ON n.oid = t.typnamespace
		WHERE t.typtype = 'd' AND n.nspname = $1` +
		extensionOwnedTypeExclusion + `
		ORDER BY t.typname`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query domains for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var domains []domainRow
	for rows.Next() {
		var domain pgtype.ObservedDomain
		var rawSchema, name, baseSchema string
		if err := rows.Scan(
			&rawSchema, &name, &domain.BaseType, &baseSchema, &domain.Collate, &domain.NotNull, &domain.Default, &domain.Check, &domain.Collation, &domain.Comment,
		); err != nil {
			return nil, fmt.Errorf("failed to scan domain for schema %s: %w", schemaName, err)
		}
		domain.BaseType = r.namedType(baseSchema, domain.BaseType)
		domains = append(domains, domainRow{ref: pgtype.RefWith(identifier.ForDialect(r.dialect), pgtype.DomainKind, r.outputSchema(rawSchema), name), value: domain})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read domains for schema %s: %w", schemaName, err)
	}
	if err := r.attachDomainCheckConstraints(ctx, schemaName, domains); err != nil {
		return nil, err
	}
	var objects []schemaext.Object
	for _, domain := range domains {
		object, err := pgtype.ObservedObject(domain.ref, &domain.value)
		if err != nil {
			return nil, err
		}
		objects = append(objects, object)
	}
	return objects, nil
}

// attachDomainCheckConstraints fills in the per-constraint names the joined
// check expression cannot carry.
//
// The join above answers "what does this domain enforce"; ALTER DOMAIN asks
// "which constraint do I drop", and no amount of splitting the joined form on
// AND recovers a name the currentCatalog never put in it. Without the names a changed
// CHECK has only one route -- drop the domain and create it again -- and that
// route fails on any domain a column actually uses, which is every domain worth
// having (stokaro/ptah#1717).
func (r *Reader) attachDomainCheckConstraints(ctx context.Context, schemaName string, domains []domainRow) error {
	if len(domains) == 0 || !r.caps.Has(capability.PostgresCatalogFunctions) {
		return nil
	}
	const query = `
		SELECT
			t.typname AS domain_name,
			c.conname AS constraint_name,
			pg_get_expr(c.conbin, c.conrelid) AS constraint_expr
		FROM pg_constraint c
		JOIN pg_type t ON t.oid = c.contypid
		JOIN pg_namespace n ON n.oid = t.typnamespace
		WHERE n.nspname = $1 AND c.contype = 'c' AND t.typtype = 'd'
		ORDER BY t.typname, c.conname`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return fmt.Errorf("failed to query domain check constraints for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	byDomain := make(map[objectidentity.Key][]pgtype.DomainCheck, len(domains))
	for rows.Next() {
		var domainName string
		var check pgtype.DomainCheck
		if err := rows.Scan(&domainName, &check.Name, &check.Expression); err != nil {
			return fmt.Errorf("failed to scan domain check constraint for schema %s: %w", schemaName, err)
		}
		id := pgtype.RefWith(identifier.ForDialect(r.dialect), pgtype.DomainKind, r.outputSchema(rows.schema), domainName).Key()
		byDomain[id] = append(byDomain[id], check)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read domain check constraints for schema %s: %w", schemaName, err)
	}
	for i := range domains {
		domains[i].value.Checks = byDomain[domains[i].ref.Key()]
	}
	return nil
}

// readComposites reads PostgreSQL composite types (typtype='c'), excluding the
// implicit row types of tables (relkind other than 'c'). It answers the types
// that hold no attribute apart: the server accepts CREATE TYPE c AS (), and the
// model requires an attribute.
func (r *Reader) readComposites(ctx context.Context) (described []schemaext.Object, empty []catalog.UnmodeledObject, err error) {
	for _, schemaName := range r.catalogScopes() {
		schemaComposites, schemaEmpty, err := r.readCompositesForSchema(ctx, schemaName)
		if err != nil {
			return nil, nil, err
		}
		described, empty = append(described, schemaComposites...), append(empty, schemaEmpty...)
	}
	return described, empty, nil
}

// emptyComposites is the knowledge the read has of the composite types that
// hold no attribute, so that a declaration under the name of one is not
// compared as a type the server lacks.
func (r *Reader) emptyComposites(empty []catalog.UnmodeledObject) []schemaext.SubjectCoverage {
	limits := make([]schemaext.SubjectCoverage, 0, len(empty))
	for _, object := range empty {
		limits = append(limits, schemaext.SubjectCoverage{
			Kind:      pgtype.CompositeKind,
			Subject:   pgtype.RefWith(identifier.ForDialect(r.dialect), pgtype.CompositeKind, object.Schema, object.Name),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: object.Reason},
		})
	}
	return limits
}

func (r *Reader) readCompositesForSchema(ctx context.Context, schemaName string) ([]schemaext.Object, []catalog.UnmodeledObject, error) {
	query := `
		SELECT
			n.nspname AS schema_name,
			t.typname AS type_name,
			COALESCE(a.attname, '') AS field_name,
			COALESCE(format_type(a.atttypid, a.atttypmod), '') AS field_type,
			` + r.bareTypeSchemaExpr("a.atttypid") + `,
			` + typeCollationExpr("a.attcollation", "a.atttypid") + `,
			COALESCE(a.attnum, 0) AS attnum,
			` + r.typeCommentExpr() + `
		FROM pg_type t
		JOIN pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_class c ON c.oid = t.typrelid AND c.relkind = 'c'
		LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		WHERE t.typtype = 'c' AND n.nspname = $1` +
		extensionOwnedTypeExclusion + `
		ORDER BY t.typname, a.attnum`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query composite types for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	type key struct{ schema, name string }
	order := make([]key, 0)
	byName := make(map[key]*pgtype.ObservedComposite)
	var empty []catalog.UnmodeledObject
	for rows.Next() {
		var rawSchema, typeName, fieldType, fieldSchema, comment string
		var attNum int
		var field pgtype.Attribute
		if err := rows.Scan(&rawSchema, &typeName, &field.Name, &fieldType, &fieldSchema, &field.Collate, &attNum, &comment); err != nil {
			return nil, nil, fmt.Errorf("failed to scan composite type for schema %s: %w", schemaName, err)
		}
		k := key{r.outputSchema(rawSchema), typeName}
		if attNum == 0 {
			empty = append(empty, catalog.UnmodeledObject{Kind: "composite type", Schema: k.schema, Name: k.name, PropertyOf: "composite",
				Reason: "the type holds no attribute, and Ptah describes a composite type that holds at least one"})
			continue
		}
		composite, ok := byName[k]
		if !ok {
			composite = &pgtype.ObservedComposite{Comment: comment}
			byName[k] = composite
			order = append(order, k)
		}
		field.Type = r.namedType(fieldSchema, fieldType)
		composite.Attributes = append(composite.Attributes, field)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to read composite types for schema %s: %w", schemaName, err)
	}

	composites := make([]schemaext.Object, 0, len(order))
	for _, k := range order {
		object, err := pgtype.ObservedObject(pgtype.RefWith(identifier.ForDialect(r.dialect), pgtype.CompositeKind, k.schema, k.name), byName[k])
		if err != nil {
			return nil, nil, err
		}
		composites = append(composites, object)
	}
	return composites, empty, nil
}

// readRanges reads PostgreSQL range types (typtype='r').
func (r *Reader) readRanges(ctx context.Context) ([]schemaext.Object, error) {
	var ranges []schemaext.Object
	for _, schemaName := range r.catalogScopes() {
		schemaRanges, err := r.readRangesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, schemaRanges...)
	}
	return ranges, nil
}

func (r *Reader) readRangesForSchema(ctx context.Context, schemaName string) ([]schemaext.Object, error) {
	// The four attributes after the subtype are what makes a change to an
	// existing range type visible at all; without them the comparator had only
	// names to compare and called a changed range converged (stokaro/ptah#931
	// item 2). rngcanonical and rngsubdiff are regproc and hold 0 when the range
	// has no such function, which renders as "-", so they are nulled first.
	query := `
		SELECT
			n.nspname AS schema_name,
			t.typname AS range_name,
			format_type(rng.rngsubtype, NULL) AS subtype,
			` + r.bareTypeSchemaExpr("rng.rngsubtype") + `,
			COALESCE(CASE WHEN opcns.nspname = 'pg_catalog' THEN quote_ident(opc.opcname)
                ELSE quote_ident(opcns.nspname) || '.' || quote_ident(opc.opcname) END, '') AS subtype_opclass,
			COALESCE(CASE WHEN collns.nspname = 'pg_catalog' THEN quote_ident(coll.collname)
                ELSE quote_ident(collns.nspname) || '.' || quote_ident(coll.collname) END, '') AS collation_name,
			COALESCE(NULLIF(rng.rngcanonical, 0)::regproc::text, '') AS canonical,
			COALESCE(NULLIF(rng.rngsubdiff, 0)::regproc::text, '') AS subtype_diff,
			` + r.multirangeNameExpr() + `,
			` + r.typeCommentExpr() + `
		FROM pg_type t
		JOIN pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_range rng ON rng.rngtypid = t.oid
		LEFT JOIN pg_opclass opc ON opc.oid = rng.rngsubopc
        LEFT JOIN pg_namespace opcns ON opcns.oid = opc.opcnamespace
		LEFT JOIN pg_collation coll ON coll.oid = rng.rngcollation
        LEFT JOIN pg_namespace collns ON collns.oid = coll.collnamespace
		WHERE t.typtype = 'r' AND n.nspname = $1` +
		extensionOwnedTypeExclusion + `
		ORDER BY t.typname`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query range types for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var ranges []schemaext.Object
	for rows.Next() {
		var rangeType pgtype.ObservedRange
		var rawSchema, name, subtypeSchema, multirangeSchema, multirange string
		if err := rows.Scan(
			&rawSchema,
			&name,
			&rangeType.Subtype,
			&subtypeSchema,
			&rangeType.SubtypeOpClass,
			&rangeType.Collation,
			&rangeType.Canonical,
			&rangeType.SubtypeDiff,
			&multirangeSchema,
			&multirange,
			&rangeType.Comment,
		); err != nil {
			return nil, fmt.Errorf("failed to scan range type for schema %s: %w", schemaName, err)
		}
		rangeType.Subtype = r.namedType(subtypeSchema, rangeType.Subtype)
		if multirange != "" && (multirange != pgname.Multirange(name) || multirangeSchema != rawSchema) {
			rangeType.MultirangeTypeName = pgtypename.Spell(r.outputSchema(multirangeSchema), multirange)
		}
		object, err := pgtype.ObservedObject(pgtype.RefWith(identifier.ForDialect(r.dialect), pgtype.RangeKind, r.outputSchema(rawSchema), name), &rangeType)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, object)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read range types for schema %s: %w", schemaName, err)
	}
	return ranges, nil
}

// readIndexes reads all indexes
func (r *Reader) readIndexes(ctx context.Context) ([]catalog.Index, error) {
	var indexes []catalog.Index
	for _, schemaName := range r.catalogScopes() {
		schemaIndexes, err := r.readIndexesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, schemaIndexes...)
	}
	return indexes, nil
}

// requiredExtensionsProjection builds the correlated sub-select that names the
// extensions an index resolves to through the currentCatalog rather than through its
// own text. indclassExpr is the index's pg_index.indclass vector and
// accessMethodExpr its pg_class.relam.
//
// PostgreSQL prints an operator class in a CREATE INDEX or an EXCLUDE clause
// only when that class is not the default for the key's type on the access
// method, so the dependency this answers is one no identifier in the rendered
// document need carry. Measured on PostgreSQL 17.10 with btree_gin installed,
//
//	CREATE INDEX t_gin ON t USING gin (n int4_ops);   -- n is integer
//
// comes back from the currentCatalog as `CREATE INDEX t_gin ON public.t USING gin (n)`,
// and the same DDL replayed where btree_gin is absent fails with `data type
// integer has no default operator class for access method "gin"` (42704).
// pg_index.indclass holds the class each key resolved to, so the reader can
// answer "which extension owns it" exactly (stokaro/ptah#1286).
//
// Matching the ACCESS METHOD's name would answer it wrongly. `gin` is a pg_am
// row belonging to no extension, so treating "this index says gin" as evidence
// would pin btree_gin to every GIN index in the database -- and tsvector, jsonb
// and array columns all have core GIN operator classes, so most of them do not
// need it. The access method is read here as an OID resolved against pg_depend,
// which is a different question: it pins nothing for `gin`, and pins the owner
// for an access method an extension does supply, such as bloom's `bloom`.
//
// Both arms are unconditional on opcdefault, so a printed class is recorded
// here as well as an unprinted one. A printed class is also matchable by name
// through the extension's Provides list wherever the renderer's reference scan
// reads the attribute it lands in, and that is the answer preferred when both
// are available, because a name can be looked up in the document; see
// [ptah.run/internal/atlashclrender] omitRefusedExtension. This projection
// does not depend on either: Provides excludes names pg_catalog also supplies,
// so a class shadowed by a core one would drop out of it.
func requiredExtensionsProjection(indclassExpr, accessMethodExpr string) string {
	return `COALESCE((
				SELECT json_agg(DISTINCT e.extname)::text
				  FROM pg_depend dep
				  JOIN pg_extension e ON e.oid = dep.refobjid
				 WHERE dep.deptype = 'e'
				   AND ((dep.classid = 'pg_opclass'::regclass
				         AND dep.objid = ANY (` + indclassExpr + `::oid[]))
				     OR (dep.classid = 'pg_am'::regclass
				         AND dep.objid = ` + accessMethodExpr + `))
			), '[]')`
}

func (r *Reader) readIndexesForSchema(ctx context.Context, schemaName string) ([]catalog.Index, error) {
	// A server without pg_catalog's introspection helpers has no
	// pg_get_indexdef either, and the query below is pg_index/pg_class/pg_am/
	// pg_get_indexdef throughout, so there is nothing here to degrade: the read
	// asks the SQL-standard currentCatalog instead. The capability is the one the
	// probe already measures on every run, so the branch cannot drift from what
	// the server actually answers (stokaro/ptah#942).
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return r.readInformationSchemaIndexes(ctx, schemaName)
	}
	indexesQuery := `
		SELECT
			n.nspname as schemaname,
			t.relname as tablename,
			i.relname as indexname,
			pg_get_indexdef(i.oid) as indexdef,
			-- A key that is a column is read as the column's name, and only an
			-- expression key as the text pg_get_indexdef prints for it. That
			-- text quotes a name the way it has to be written, so a column
			-- "ParentId", "order" or "my col" arrived with its quotes and never
			-- matched the declared column: every comparison dropped the index
			-- and created it again (stokaro/ptah#3615).
			COALESCE((
				SELECT json_agg(
					CASE WHEN keys.attnum > 0 THEN keyatt.attname::text
					ELSE pg_get_indexdef(i.oid, keys.ordinality::integer, true) END
					ORDER BY keys.ordinality
				)::text
				FROM unnest(ix.indkey) WITH ORDINALITY AS keys(attnum, ordinality)
				LEFT JOIN pg_attribute keyatt
					ON keyatt.attrelid = ix.indrelid
					AND keyatt.attnum = keys.attnum
				WHERE keys.ordinality <= ix.indnkeyatts
			), '[]') as index_columns,
			-- pg_index.indkey holds 0 for a key that is an expression rather
			-- than a column. Without it the key texts above are ambiguous:
			-- lower(name) and a column literally named "lower(name)" arrive
			-- identically, and treating the former as an identifier renders
			-- CREATE INDEX ... ("lower(name)"), which PostgreSQL rejects with
			-- ERROR: column "lower(name)" does not exist. See #1242.
			COALESCE((
				SELECT json_agg(keys.attnum ORDER BY keys.ordinality)::text
				FROM unnest(ix.indkey) WITH ORDINALITY AS keys(attnum, ordinality)
				WHERE keys.ordinality <= ix.indnkeyatts
			), '[]') as index_key_attnums,
			-- pg_index.indclass names the operator class each key was built
			-- with. Only a non-default class has to be carried: dropping
			-- text_pattern_ops leaves an index PostgreSQL will not use for the
			-- LIKE prefix scans it was created for, and nothing reports it.
			-- opcdefault separates the two, so a default class reports the
			-- empty string rather than a name the emitted DDL does not need.
			--
			-- opcdefault does not settle it alone, because an operator class can
			-- take PARAMETERS and the index attribute's pg_attribute.attoptions
			-- is where PostgreSQL keeps them. Measured on PostgreSQL 17.10,
			--
			--   CREATE INDEX i ON t USING gist (tsv tsvector_ops (siglen = 64))
			--
			-- stores opcname tsvector_ops with opcdefault true and attoptions
			-- {siglen=64}: reading opcdefault alone reports the empty string and
			-- rebuilds the index with the 124-byte default signature, which is a
			-- different index that psql accepts at exit 0. A parameterised class
			-- is therefore named even when it is the type's default, because the
			-- name is the only place its parameters can hang. See #1242.
			--
			-- The three currentCatalog values are carried out separately and combined by
			-- postgresOperatorClassSpelling rather than by a CASE here. Which of
			-- them wins is the part that is easy to get wrong -- testing default
			-- before parameters silently drops the parameters of a default class
			-- -- and a rule written in Go is one a table-driven test can hold
			-- against every combination of the three.
			COALESCE((
				SELECT json_agg(
					json_build_object(
						'name', quote_ident(op.opcname),
						'is_default', COALESCE(op.opcdefault, false),
						'params', COALESCE(array_to_string(keyatt.attoptions, ', '), '')
					)
					ORDER BY keys.ordinality
				)::text
				FROM unnest(ix.indclass) WITH ORDINALITY AS keys(opcoid, ordinality)
				LEFT JOIN pg_opclass op ON op.oid = keys.opcoid
				LEFT JOIN pg_attribute keyatt
					ON keyatt.attrelid = ix.indexrelid
					AND keyatt.attnum = keys.ordinality::smallint
				WHERE keys.ordinality <= ix.indnkeyatts
			), '[]') as index_key_opclasses,
			-- pg_index.indoption is a per-key bitmask: bit 0 is DESC, bit 1 is
			-- NULLS FIRST. Measured on PostgreSQL 17.10: (a DESC) reports 3,
			-- (c DESC NULLS LAST) reports 1, (b NULLS FIRST) reports 2, and a
			-- plain ascending key reports 0.
			COALESCE((
				SELECT json_agg(keys.optionbits ORDER BY keys.ordinality)::text
				FROM unnest(ix.indoption) WITH ORDINALITY AS keys(optionbits, ordinality)
				WHERE keys.ordinality <= ix.indnkeyatts
			), '[]') as index_key_options,
			-- Which keys are CockroachDB's hidden shard column; see
			-- indexKeyHiddenExpr.
			` + r.indexKeyHiddenExpr() + ` as index_key_hidden,
			-- The collation of each key; see indexKeyCollationsExpr.
			` + r.indexKeyCollationsExpr() + ` as index_key_collations,
			-- INCLUDE payload columns are the keys past indnkeyatts. They are
			-- absent from indclass and indoption, which cover key columns
			-- only, so they are read separately rather than filtered out of
			-- the key list afterwards.
			--
			-- A payload entry is always a column, read by its name for the
			-- reason the key columns above are.
			COALESCE((
				SELECT json_agg(includeatt.attname::text ORDER BY keys.ordinality)::text
				FROM unnest(ix.indkey) WITH ORDINALITY AS keys(attnum, ordinality)
				JOIN pg_attribute includeatt
					ON includeatt.attrelid = ix.indrelid
					AND includeatt.attnum = keys.attnum
				WHERE keys.ordinality > ix.indnkeyatts
			), '[]') as index_include_columns,
			-- The access method. Losing it is not always the quiet
			-- degradation to btree it looks like: a gist index on a point
			-- column does not replay at all without it, because point has no
			-- default btree operator class. See #1242.
			am.amname as index_method,
			-- The index relation's storage parameters, the WITH (...) clause.
			-- pg_class.reloptions holds them as "name=value" strings. Measured on
			-- PostgreSQL 17.10, CREATE INDEX ... USING brin (ts)
			-- WITH (pages_per_range = 32) stores {pages_per_range=32}, and an
			-- index rebuilt without it summarizes 128 pages per range instead of
			-- 32 -- a different index that psql accepts at exit 0. See #1242.
			COALESCE(array_to_json(i.reloptions)::text, '[]') as index_storage_params,
			-- The extensions this index resolves to, from the resolved operator
			-- class OIDs and the access method OID rather than from either
			-- one's name -- including the class the DDL does print, which is
			-- the non-default one. See requiredExtensionsProjection.
			` + requiredExtensionsProjection("ix.indclass", "i.relam") + ` as index_required_extensions,
			-- The index's own object comment. It hangs off the INDEX relation,
			-- so obj_description takes indexrelid and 'pg_class'; the table's
			-- comment is a different object and is read elsewhere. Measured on
			-- PostgreSQL 17.10, the pinned Atlas community binary v1.3.0 reads
			-- this one and emits both COMMENT ON INDEX "i" IS 'keep me' and
			-- comment = "keep me" inside the index block, where Ptah emitted
			-- neither: the comment was dropped between the currentCatalog and the
			-- model, psql accepted the replay at exit 0, and the index simply
			-- had no comment. See #1242.
			` + r.indexCommentExpr() + `,
			` + r.indexPredicateExpr() + `,
			ix.indisprimary,
			ix.indisunique,
			-- The index of a partitioned table is relkind 'I', and the server
			-- keeps it invalid until every partition has a copy attached.
			-- Only an index of relkind 'i' is left invalid by a failed build.
			NOT ix.indisvalid AND i.relkind = 'i' as index_invalid,
			-- Whether this index is a partition's copy of an index on its
			-- partitioned parent. PostgreSQL records the attachment in
			-- pg_inherits over index relations, the same currentCatalog that records
			-- a partition's attachment to its parent table, and an index row
			-- there exists only for that reason.
			--
			-- The distinction matters because the copy is not separately
			-- droppable: PostgreSQL 17.10 answers
			-- DROP INDEX "events_2026_tenant_idx" with the message
			-- "cannot drop index events_2026_tenant_idx because index
			-- idx_events_tenant requires it" (SQLSTATE 2BP01). Reading relkind
			-- instead would answer a different question: the parent is 'I' and
			-- the copy is 'i', so a relkind test marks the object that IS
			-- addressable and leaves the one that is not.
			EXISTS (
				SELECT 1 FROM pg_inherits inh WHERE inh.inhrelid = i.oid
			) as partition_attached,
			-- The parent's index it is attached to, as its schema and its name.
			COALESCE((
				SELECT json_build_array(parent_schema.nspname, parent.relname)::text FROM pg_inherits inh
				JOIN pg_class parent ON parent.oid = inh.inhparent
				JOIN pg_namespace parent_schema ON parent_schema.oid = parent.relnamespace
				WHERE inh.inhrelid = i.oid
			), '') as parent_index,
			` + r.indexHashesFirstKeyExpr() + ` as index_hashes_first_key
		FROM pg_index ix
		JOIN pg_class i ON i.oid = ix.indexrelid
		JOIN pg_class t ON t.oid = ix.indrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		JOIN pg_am am ON am.oid = i.relam
		WHERE n.nspname = $1
		AND t.relname NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY t.relname, i.relname`

	rows, err := r.catalogQuery(ctx, indexesQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query indexes: %w", err)
	}
	defer rows.Close()

	var indexes []catalog.Index
	for rows.Next() {
		var row postgresIndexRow
		err := rows.Scan(
			&row.schemaName, &row.tableName, &row.indexName, &row.indexDef,
			&row.keyTexts, &row.keyAttnums, &row.keyOpclasses, &row.keyOptions, &row.keyHidden, &row.keyCollations,
			&row.includeColumns, &row.method, &row.storageParams, &row.requiredExtensions,
			&row.comment,
			&row.predicate, &row.isPrimary, &row.isUnique, &row.isInvalid, &row.partitionAttached, &row.parentIndex, &row.hashesFirstKey,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan index: %w", err)
		}

		index, err := buildPostgresIndex(r.dialect, row)
		if err != nil {
			return nil, err
		}
		index.Schema = r.outputSchema(row.schemaName)
		if row.parentIndex != "" {
			var parent [2]string
			if err := json.Unmarshal([]byte(row.parentIndex), &parent); err != nil {
				return nil, fmt.Errorf("read the parent of index %s: %w", row.indexName, err)
			}
			index.ParentIndex = catalog.QualifyTableName(r.outputSchema(parent[0]), parent[1])
		}

		indexes = append(indexes, index)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read indexes for schema %s: %w", schemaName, err)
	}

	return indexes, nil
}

// indexHashesFirstKeyExpr answers whether YugabyteDB builds the first key of an
// index on the row's table as a hash key where a statement names no direction.
// Measured on 2026.1.2: it does, unless the table is colocated or in a
// tablegroup, or yb_use_hash_splitting_by_default is off. No other engine has
// hash keys.
func (r *Reader) indexHashesFirstKeyExpr() string {
	if r.dialect != platform.YugabyteDB {
		return `false`
	}
	return `(COALESCE(current_setting('yb_use_hash_splitting_by_default', true), 'on') <> 'off'
				AND NOT COALESCE((SELECT properties.is_colocated FROM yb_table_properties(t.oid) properties), false))`
}

// postgresIndexRow is one row of the index introspection query. Each field
// names the currentCatalog value it carries, so the mapping below can be read without
// counting scan positions.
type postgresIndexRow struct {
	schemaName string
	tableName  string
	indexName  string
	indexDef   string
	// keyTexts is the JSON array of per-key texts from pg_get_indexdef.
	keyTexts string
	// keyAttnums is the JSON array of pg_index.indkey attribute numbers.
	keyAttnums string
	// keyOpclasses is the JSON array of per-key operator class names, empty
	// where the key uses its type's default class.
	keyOpclasses string
	// keyOptions is the JSON array of pg_index.indoption bitmasks.
	keyOptions string
	// keyHidden is the JSON array of per-key hidden-column flags, or an empty
	// array on a target without hidden columns. See indexKeyHiddenExpr.
	keyHidden string
	// keyCollations is the JSON array of per-key collations, or an empty array
	// on a target whose keys name none. See indexKeyCollationsExpr.
	keyCollations string
	// includeColumns is the JSON array of INCLUDE payload column texts.
	includeColumns string
	// method is pg_am.amname.
	method string
	// storageParams is the JSON array of pg_class.reloptions entries, each
	// spelled "name=value".
	storageParams string
	// requiredExtensions is the JSON array of extension names the index's
	// resolved operator classes and access method belong to.
	requiredExtensions string
	// comment is obj_description of the index relation.
	comment   string
	predicate string
	isPrimary bool
	isUnique  bool
	// isInvalid is a false pg_index.indisvalid on an index that is not the
	// parent of a partitioned table's.
	isInvalid bool
	// partitionAttached is the pg_inherits attachment of this index relation
	// to an index on the partitioned parent.
	partitionAttached bool
	// parentIndex is the schema and the name of that index, as a JSON array, and
	// empty for an index attached to none.
	parentIndex string
	// hashesFirstKey reports that the server builds the first key of an index
	// on this table as a hash key where a statement says nothing; see
	// indexHashesFirstKeyExpr.
	hashesFirstKey bool
}

// catalogOnlyAccessMethods maps the access-method names a PostgreSQL-wire server
// reports in pg_am but refuses as input, onto the names it does accept.
//
// CockroachDB's pg_am holds exactly two rows, `prefix` and `inverted`, and
// neither is a name it will take back:
//
//	CREATE INDEX p1 ON a USING PREFIX (email)
//	  ERROR: at or near "prefix": syntax error: unrecognized access method: prefix
//	CREATE INDEX p3 ON a USING INVERTED (doc)
//	  ERROR: at or near "inverted": syntax error: unrecognized access method: inverted
//
// The replacements are not chosen, they are read off the same server. Asked for
// the definition of the very indexes whose pg_am row says `prefix` or
// `inverted`, CockroachDB v26.3.1 prints:
//
//	i1 (amname prefix)    CREATE INDEX i1 ON public.a USING btree (email ASC) INCLUDE (name)
//	g1 (amname inverted)  CREATE INDEX g1 ON public.a USING gin (doc)
//	g2 (amname inverted)  CREATE INDEX g2 ON public.a USING gin (geo)
//
// g2 is a GEOMETRY index created with USING GIST, and the server itself prints
// it as `gin`, so collapsing GIST onto GIN here loses nothing that pg_am kept:
// the distinction is already gone one layer down, before this map is consulted.
// A replay of `USING gin (geo)` reproduces g2 byte for byte, so the narrowing is
// CockroachDB's rather than one introduced here.
//
// Left unmapped, `prefix` reached the renderer and came back out as
// `CREATE INDEX ... USING prefix (...)`, which is DDL CockroachDB refuses --
// so every index it described replayed as a syntax error, covering or not.
var catalogOnlyAccessMethods = map[string]string{
	"prefix":   "btree",
	"inverted": "gin",
}

// accessMethodSpelling answers what a reader should carry for an index's access
// method: the catalog's own name, unless the server is one that reports a name
// it will not accept.
//
// It is gated on the dialect rather than applied to every PostgreSQL-wire
// server, because PostgreSQL permits CREATE ACCESS METHOD and an extension is
// free to install one called `prefix`. On PostgreSQL that name would be real and
// this rewrite would corrupt it.
func accessMethodSpelling(dialect, amname string) string {
	if dialect != platform.CockroachDB {
		return amname
	}
	if replacement, ok := catalogOnlyAccessMethods[strings.ToLower(strings.TrimSpace(amname))]; ok {
		return replacement
	}
	return amname
}

// buildPostgresIndex maps one introspection row onto the dialect-neutral index
// model. It does not set Schema, which needs the reader's output-schema policy.
func buildPostgresIndex(dialect string, row postgresIndexRow) (catalog.Index, error) {
	printed := indexkey.ReadDefinition(row.indexDef, dialect)
	index := catalog.Index{
		Name:              row.indexName,
		TableName:         row.tableName,
		Definition:        row.indexDef,
		Condition:         row.predicate,
		Comment:           row.comment,
		IsUnique:          row.isUnique,
		IsPrimary:         row.isPrimary,
		Invalid:           row.isInvalid,
		Method:            accessMethodSpelling(dialect, row.method),
		NullsDistinct:     printed.NullsDistinct,
		PartitionAttached: row.partitionAttached,
	}

	columns, err := parsePostgresIndexColumns(row.keyTexts, row.indexDef, dialect)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index columns for %s: %w", row.indexName, err)
	}
	index.Columns = columns

	index.IncludeColumns, err = decodePostgresNameList(row.includeColumns)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index include columns for %s: %w", row.indexName, err)
	}

	required, err := decodePostgresNameList(row.requiredExtensions)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index required extensions for %s: %w", row.indexName, err)
	}
	index.Requires = extensionRequirements(required)

	index.Parts, err = parsePostgresIndexParts(index.Columns, row.keyAttnums)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index key parts for %s: %w", row.indexName, err)
	}

	index.Parts, err = applyPostgresIndexOpclasses(index.Parts, row.keyOpclasses)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index operator classes for %s: %w", row.indexName, err)
	}

	index.Parts, err = applyPostgresIndexOptions(dialect, index.Parts, row.keyOptions)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index key options for %s: %w", row.indexName, err)
	}

	collations, err := decodePostgresKeyList[postgresKeyCollation](row.keyCollations, len(index.Parts))
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index key collations for %s: %w", row.indexName, err)
	}
	applyPrintedIndexKeys(index.Parts, printed.Keys, dialect, collations, row.hashesFirstKey)

	index.StorageParams, err = postgresIndexStorageParams(row.storageParams)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index storage parameters for %s: %w", row.indexName, err)
	}

	index.Columns, index.Parts, err = withoutHiddenKeys(index.Columns, index.Parts, row.keyHidden)
	if err != nil {
		return catalog.Index{}, fmt.Errorf("failed to parse index hidden keys for %s: %w", row.indexName, err)
	}
	index.HashShardBuckets = hashShardBuckets(dialect, row.indexDef)
	index.Invisible, err = indexInvisible(dialect, row.indexName, row.indexDef)
	if err != nil {
		return catalog.Index{}, err
	}

	return index, nil
}

// postgresIndexStorageParams decodes pg_class.reloptions, which PostgreSQL
// reports as an array of "name=value" strings, into the storage parameters the
// model carries. An entry with no "=" is skipped rather than recorded with an
// empty value, because a valueless reloption is not something CREATE INDEX can
// be handed back.
func postgresIndexStorageParams(value string) (map[string]string, error) {
	entries, err := decodePostgresNameList(value)
	if err != nil {
		return nil, err
	}
	params := make(map[string]string)
	for _, entry := range entries {
		name, paramValue, found := strings.Cut(entry, "=")
		if !found {
			continue
		}
		params[name] = paramValue
	}
	if len(params) == 0 {
		return nil, nil
	}
	return params, nil
}

// decodePostgresNameList decodes a JSON array of names fetched alongside an
// index row -- the INCLUDE payload columns, the extensions the index resolves
// to -- and reports nil for an absent or empty one. Neither list is expected to
// be present on most indexes, so empty is not an error.
// extensionRequirements names the extensions an index or a constraint needs by
// the identity the extension owner gives them outside its own package, so the
// common model records them without naming the owner. They are sorted by
// name.
func extensionRequirements(names []string) []objectidentity.ID {
	if len(names) == 0 {
		return nil
	}
	refs := make([]objectidentity.ID, 0, len(names))
	for _, name := range slices.Sorted(slices.Values(names)) {
		refs = append(refs, pgextension.Subject(pgextension.Ref(name)))
	}
	return refs
}

func decodePostgresNameList(value string) ([]string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	var names []string
	if err := json.Unmarshal([]byte(trimmed), &names); err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, nil
	}
	return names, nil
}

// postgresKeyOperatorClass is the operator class of one index key as the
// currentCatalog reports it, before it is reduced to the spelling emitted DDL needs.
type postgresKeyOperatorClass struct {
	// Name is pg_opclass.opcname.
	Name string `json:"name"`
	// IsDefault is pg_opclass.opcdefault: this class is what the key's type
	// resolves to on this access method when CREATE INDEX names none.
	IsDefault bool `json:"is_default"`
	// Params is the class's parameters as PostgreSQL keeps them, in the index
	// attribute's pg_attribute.attoptions -- `siglen=64`, and empty for the
	// overwhelmingly common class that takes none.
	Params string `json:"params"`
}

// postgresOperatorClassSpelling reduces one key's operator class to the text
// the emitted CREATE INDEX has to carry, or the empty string when the index is
// reproduced exactly by naming no class at all.
//
// The parameter test comes first, and that order is the whole rule. A class can
// be both the key type's default and parameterised: measured on PostgreSQL
// 17.10, CREATE INDEX i ON t USING gist (tsv tsvector_ops (siglen = 64)) stores
// opcname tsvector_ops with opcdefault true and attoptions {siglen=64}. Testing
// IsDefault first reports the empty string for it and rebuilds the index with
// the 124-byte default signature -- a different index that psql accepts at exit
// 0 and that nothing reports. The class name is the only place its parameters
// can hang, so a parameterised class is named even when it is the default. See
// #1242.
func postgresOperatorClassSpelling(class postgresKeyOperatorClass) string {
	if class.Params != "" {
		return class.Name + "(" + class.Params + ")"
	}
	if class.IsDefault {
		return ""
	}
	return class.Name
}

// applyPostgresIndexOpclasses attaches the operator class of each key to its
// part.
//
// A list that does not line up with the parts is dropped rather than applied
// off by one: an operator class on the wrong key builds a different index than
// the one being read, which is worse than not carrying it at all.
func applyPostgresIndexOpclasses(parts []catalog.IndexPart, opclassesJSON string) ([]catalog.IndexPart, error) {
	opclasses, err := decodePostgresKeyList[postgresKeyOperatorClass](opclassesJSON, len(parts))
	if err != nil || opclasses == nil {
		return parts, err
	}
	for position := range parts {
		parts[position].Operator = postgresOperatorClassSpelling(opclasses[position])
	}
	return parts, nil
}

// indexKeyCollationsExpr projects the collation of each key, which
// pg_index.indcollation holds, for a target whose keys name one. A key of a
// type without a collation has none.
func (r *Reader) indexKeyCollationsExpr() string {
	described, _ := platform.Lookup(r.dialect)
	if !described.Grammar.Indexes.KeyClauses {
		return `'[]'`
	}
	return `COALESCE((
				SELECT json_agg(
					json_build_object('schema', COALESCE(collns.nspname::text, ''), 'name', COALESCE(coll.collname::text, ''))
					ORDER BY keys.ordinality
				)::text
				FROM unnest(ix.indcollation) WITH ORDINALITY AS keys(colloid, ordinality)
				LEFT JOIN pg_collation coll ON coll.oid = keys.colloid
				LEFT JOIN pg_namespace collns ON collns.oid = coll.collnamespace
				WHERE keys.ordinality <= ix.indnkeyatts
			), '[]')`
}

// postgresKeyCollation is the collation of one index key as the catalog holds
// it. Both are empty for a key of a type without one.
type postgresKeyCollation struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

// model is the spelling the schema model holds: the name alone for a collation
// PostgreSQL ships.
func (c postgresKeyCollation) model() string {
	name := pgcollation.Name{Schema: c.Schema, Name: c.Name}
	if c.Schema == "pg_catalog" {
		name.Schema = ""
	}
	return name.Model()
}

// applyPrintedIndexKeys attaches what pg_get_indexdef alone says about each key
// of the index: whether the key's collation is the one of its column or
// expression, which it then does not print, and no catalog column holds the
// collation of an expression; the schema of an operator class the search path
// does not reach; and on YugabyteDB whether the key is hashed. hashesFirst
// reports that the server hashes the first key where a statement says nothing.
//
// The keys are read by the reader of a schema file, so a file that holds the
// printed text gives the same keys. A definition that does not read as the keys
// the catalog lists adds nothing.
func applyPrintedIndexKeys(
	parts []catalog.IndexPart, printed []string, dialect string, collations []postgresKeyCollation, hashesFirst bool,
) {
	var keys []indexkey.Key
	for _, element := range printed {
		read, _, ok := indexkey.Read(element, dialect)
		if !ok {
			return
		}
		keys = append(keys, read...)
	}
	if len(keys) != len(parts) {
		return
	}
	for position := range parts {
		part, key := &parts[position], keys[position]
		if collations != nil && collations[position].Name != "" {
			part.Collation, part.CollationImplied = collations[position].model(), key.Collation == ""
			if part.CollationImplied && part.Collation == "default" {
				part.Collation, part.CollationImplied = "", false
			}
		}
		if part.Operator != "" && strings.ContainsAny(key.Operator, `."`) {
			part.Operator = key.Operator
		}
		part.Sharding = key.Sharding
		part.ShardingImplied = key.Sharding != "" &&
			(key.Sharding == catalog.IndexShardingHash) == (position == 0 && hashesFirst)
	}
}

// PostgreSQL's per-key index option bits, from pg_index.indoption.
const (
	postgresIndexOptionDesc       = 1
	postgresIndexOptionNullsFirst = 2
)

// applyPostgresIndexOptions attaches the sort direction and NULLS ordering of
// each key to its part.
//
// Only an ordering that contradicts its direction's default is recorded:
// PostgreSQL gives NULLS LAST to ASC and NULLS FIRST to DESC, so recording the
// default would make the renderer emit a clause the pinned binary does not.
//
// CockroachDB records no ordering at all. It has no NULLS clause in an index
// key and orders NULLs the other way round, first in an ascending key and last
// in a descending one, which pg_index.indoption reports: measured on v26.3.2,
// `(a)` reports 2 and `(b DESC)` reports 1. Read with PostgreSQL's defaults,
// every key carried a NULLS clause, and a description of the database wrote
// `CREATE INDEX ... ("a" NULLS FIRST)`, which CockroachDB answers with
// "unimplemented: this syntax".
func applyPostgresIndexOptions(dialect string, parts []catalog.IndexPart, optionsJSON string) ([]catalog.IndexPart, error) {
	options, err := decodePostgresKeyList[int](optionsJSON, len(parts))
	if err != nil || options == nil {
		return parts, err
	}
	for position := range parts {
		parts[position].Desc = options[position]&postgresIndexOptionDesc != 0
		if dialect != platform.CockroachDB {
			parts[position].NullsOrder = postgresNullsOrder(options[position])
		}
	}
	return parts, nil
}

// postgresNullsOrder reads the NULLS ordering out of one pg_index.indoption
// bitmask, or returns the empty string when the ordering is the default for
// the key's direction and does not have to be spelled out.
//
// The two default combinations are the two where the DESC bit and the
// NULLS FIRST bit agree: bitmask 0 is ASC NULLS LAST and bitmask 3 is
// DESC NULLS FIRST.
func postgresNullsOrder(optionBits int) string {
	descending := optionBits&postgresIndexOptionDesc != 0
	nullsFirst := optionBits&postgresIndexOptionNullsFirst != 0
	switch {
	case descending == nullsFirst:
		return ""
	case nullsFirst:
		return catalog.NullsOrderFirst
	default:
		return catalog.NullsOrderLast
	}
}

// decodePostgresKeyList decodes a per-key JSON array fetched alongside the key
// texts, returning nil when it is absent or does not have one entry per key.
func decodePostgresKeyList[T any](value string, keyCount int) ([]T, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	var decoded []T
	if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
		return nil, err
	}
	if len(decoded) != keyCount {
		return nil, nil
	}
	return decoded, nil
}

func parsePostgresIndexColumns(value, indexDef, dialect string) ([]string, error) {
	if strings.TrimSpace(value) == "" || strings.TrimSpace(value) == "[]" {
		return indexkey.ReadDefinition(indexDef, dialect).Keys, nil
	}
	var columns []string
	if err := json.Unmarshal([]byte(value), &columns); err != nil {
		return nil, err
	}
	return columns, nil
}

// parsePostgresIndexParts labels each index key as a column reference or as an
// expression, using the pg_index.indkey attribute numbers fetched alongside the
// key texts. An attnum of 0 marks an expression key.
//
// It returns nil when the attnum list is missing or does not line up with the
// key texts, which leaves Index.Parts empty and keeps the legacy
// columns-only representation rather than guessing.
func parsePostgresIndexParts(columns []string, attnumsJSON string) ([]catalog.IndexPart, error) {
	trimmed := strings.TrimSpace(attnumsJSON)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	var attnums []int
	if err := json.Unmarshal([]byte(trimmed), &attnums); err != nil {
		return nil, err
	}
	if len(attnums) != len(columns) {
		return nil, nil
	}

	parts := make([]catalog.IndexPart, len(columns))
	for position, key := range columns {
		// Attribute number 0 is PostgreSQL's marker for "this key is an
		// expression"; every real column has a positive attnum.
		if attnums[position] == 0 {
			parts[position] = catalog.IndexPart{Expr: key}
			continue
		}
		parts[position] = catalog.IndexPart{Name: key}
	}
	return parts, nil
}

// readConstraints reads the constraints represented by the common model.
func (r *Reader) readConstraints(ctx context.Context) ([]catalog.Constraint, error) {
	// The catalog read uses pg_constraint and FILTER. A server without those
	// uses the information_schema read (stokaro/ptah#942).
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		var constraints []catalog.Constraint
		for _, schemaName := range r.schemasToRead() {
			schemaConstraints, err := r.readInformationSchemaConstraints(ctx, schemaName)
			if err != nil {
				return nil, err
			}
			constraints = append(constraints, schemaConstraints...)
		}
		return constraints, nil
	}

	constraints, err := r.readBasicConstraints(ctx)
	if err != nil {
		return nil, err
	}
	return constraints, r.markInheritedConstraints(ctx, constraints)
}

// readBasicConstraints reads the constraints of every schema the read covers.
func (r *Reader) readBasicConstraints(ctx context.Context) ([]catalog.Constraint, error) {
	var constraints []catalog.Constraint
	for _, schemaName := range r.catalogScopes() {
		schemaConstraints, err := r.readBasicConstraintsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		constraints = append(constraints, schemaConstraints...)
	}
	return constraints, nil
}

// basicConstraintsQuery reads the constraints of one schema, $1, anchored in
// pg_constraint.
//
// PostgreSQL scopes constraint names to their owning tables. Joining the
// information_schema FK views by schema and name therefore cross-products
// same-named constraints on different tables. Anchor the row in
// pg_constraint by owning relation and pair conkey/confkey by ordinality so
// every local column, referenced column, and action comes from one object.
// Unnest the arrays separately because CockroachDB returns no key rows for
// the multi-array form when confkey is NULL, which hides PRIMARY KEY and
// UNIQUE columns.
func (r *Reader) basicConstraintsQuery() string {
	return `
			SELECT
				tc.table_schema,
				tc.table_name,
				tc.constraint_name,
				tc.constraint_type,
				COALESCE((json_agg(local_column.attname ORDER BY local_key_columns.ordinality)
					FILTER (WHERE local_column.attname IS NOT NULL` + r.visibleKeyColumn("local_column") + `))::text, '[]'),
				COALESCE(max(foreign_schema.nspname), ''),
				COALESCE(max(foreign_table.relname), ''),
				COALESCE((json_agg(foreign_column.attname ORDER BY local_key_columns.ordinality)
					FILTER (WHERE foreign_column.attname IS NOT NULL))::text, '[]'),
				COALESCE(max(CASE pc.confdeltype
					WHEN 'a' THEN 'NO ACTION'
					WHEN 'r' THEN 'RESTRICT'
					WHEN 'c' THEN 'CASCADE'
					WHEN 'n' THEN 'SET NULL'
					WHEN 'd' THEN 'SET DEFAULT'
				END), ''),
				COALESCE(max(CASE pc.confupdtype
					WHEN 'a' THEN 'NO ACTION'
					WHEN 'r' THEN 'RESTRICT'
					WHEN 'c' THEN 'CASCADE'
					WHEN 'n' THEN 'SET NULL'
					WHEN 'd' THEN 'SET DEFAULT'
				END), ''),
				COALESCE(bool_or(pc.condeferrable), false),
				COALESCE(bool_or(pc.condeferred), false),
				` + r.constraintCheckExpr() + `,
				` + r.constraintDefinitionExpr() + `,
				COALESCE(max(obj_description(pc.oid, 'pg_constraint')), ''),
				` + r.referencedIndexExpr() + `
		FROM ` + r.tableConstraintsSource() + ` AS tc
		JOIN pg_namespace AS constraint_schema
			ON constraint_schema.nspname = tc.table_schema
		JOIN pg_class AS constraint_table
			ON ` + relationByName("constraint_table", "constraint_schema.oid", "tc.table_name") + `
		JOIN pg_constraint AS pc
			ON pc.connamespace = constraint_schema.oid
			AND pc.conrelid = constraint_table.oid
			AND pc.conname = tc.constraint_name
		LEFT JOIN LATERAL unnest(pc.conkey)
			WITH ORDINALITY AS local_key_columns(local_attnum, ordinality)
			ON true
		LEFT JOIN LATERAL unnest(pc.confkey)
			WITH ORDINALITY AS foreign_key_columns(foreign_attnum, ordinality)
			ON foreign_key_columns.ordinality = local_key_columns.ordinality
		LEFT JOIN pg_attribute AS local_column
			ON local_column.attrelid = pc.conrelid
			AND local_column.attnum = local_key_columns.local_attnum
		LEFT JOIN pg_class AS foreign_table
			ON foreign_table.oid = pc.confrelid
		LEFT JOIN pg_namespace AS foreign_schema
			ON foreign_schema.oid = foreign_table.relnamespace
		LEFT JOIN pg_attribute AS foreign_column
			ON foreign_column.attrelid = pc.confrelid
			AND foreign_column.attnum = foreign_key_columns.foreign_attnum
		` + r.referencedIndexJoin() + `
		WHERE tc.table_schema = $1
		AND tc.table_name NOT IN (` + revisiontable.NativeSQLNames + `)
		-- A NOT NULL is the column's, and its name is read with the column; see
		-- notNullConstraintNameExpr. PostgreSQL 18 catalogs each one in
		-- pg_constraint as contype 'n', and information_schema lists it as a
		-- CHECK, so without this filter a NOT NULL reads as a CHECK with no
		-- condition that nothing declares, and the comparison plans to drop it,
		-- which drops the NOT NULL (stokaro/ptah#3927).
		AND pc.contype <> 'n'
		-- CockroachDB stores a sequence as a one-row table and catalogs that
		-- table's key, named primary, against the sequence. Nothing declares
		-- a key on a sequence, so read as a table's, the comparison plans
		-- ALTER TABLE s DROP CONSTRAINT primary for every sequence.
		AND constraint_table.relkind <> 'S'
		GROUP BY
			tc.table_schema,
			tc.table_name,
			tc.constraint_name,
			tc.constraint_type
		` + r.hiddenKeyFilter() + `
		ORDER BY tc.table_name, tc.constraint_type, tc.constraint_name`
}

// readsReferencedIndex reports whether the read of the constraints asks which
// index a foreign key depends on. Only a dialect whose comparison uses the answer
// asks, so the query other targets run keeps its joins.
func (r *Reader) readsReferencedIndex() bool {
	described, _ := platform.Lookup(r.dialect)
	return described.Comparison.ForeignKeyHoldsItsKey
}

func (r *Reader) referencedIndexExpr() string {
	if !r.readsReferencedIndex() {
		return "''"
	}
	return "COALESCE(max(referenced_index.relname), '')"
}

func (r *Reader) referencedIndexJoin() string {
	if !r.readsReferencedIndex() {
		return ""
	}
	return `LEFT JOIN pg_class AS referenced_index
			ON referenced_index.oid = pc.conindid
			AND pc.contype = 'f'`
}

func (r *Reader) readBasicConstraintsForSchema(ctx context.Context, schemaName string) ([]catalog.Constraint, error) {
	constraintsQuery := r.basicConstraintsQuery()

	rows, err := r.catalogQuery(ctx, constraintsQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query constraints: %w", err)
	}
	defer rows.Close()

	var constraints []catalog.Constraint
	for rows.Next() {
		var constraint catalog.Constraint
		var columnNames, foreignSchema, foreignTable, foreignColumns, deleteRule, updateRule, checkClause, constraintDefinition string
		var deferrable, deferred bool

		err := rows.Scan(
			&constraint.Schema,
			&constraint.TableName,
			&constraint.Name,
			&constraint.Type,
			&columnNames,
			&foreignSchema,
			&foreignTable,
			&foreignColumns,
			&deleteRule,
			&updateRule,
			&deferrable,
			&deferred,
			&checkClause,
			&constraintDefinition,
			&constraint.Comment,
			&constraint.ReferencedIndex,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan constraint: %w", err)
		}

		if err := decodeConstraintColumns(&constraint, columnNames, foreignColumns); err != nil {
			return nil, err
		}
		if foreignTable != "" {
			constraint.ForeignTable = &foreignTable
		}
		constraint.Schema = r.outputSchema(constraint.Schema)
		constraint.ForeignSchema = r.referencedSchema(foreignSchema)
		if deleteRule != "" {
			constraint.DeleteRule = &deleteRule
		}
		if updateRule != "" {
			constraint.UpdateRule = &updateRule
		}
		// Only a deferrable constraint carries a timing. Reporting "immediate"
		// for every non-deferrable one would make a schema that never asked for
		// deferral read back differently from the one that was written
		// (stokaro/ptah#1624).
		constraint.Deferrable = deferrable
		if deferrable {
			constraint.Initially = deferralTimings[deferred]
		}
		if checkClause != "" {
			constraint.CheckClause, constraint.Definition = &checkClause, constraintDefinition
		}
		printed := indexkey.ReadDefinition(constraintDefinition, r.dialect)
		constraint.NullsDistinct = printed.NullsDistinct
		constraint.IncludeColumns = printed.Include
		constraint.HashShardBuckets = hashShardBuckets(r.dialect, constraintDefinition)
		constraint.NotEnforced = postgresNotEnforcedFromDefinition(constraintDefinition)
		constraint.WithoutOverlaps, constraint.Period = postgresTemporalFromDefinition(constraint.Type, constraintDefinition)
		if constraint.Type == "FOREIGN KEY" {
			columns, err := pgtable.DeleteColumnsFromDefinition(constraintDefinition)
			if err != nil {
				return nil, fmt.Errorf("read ON DELETE column list for constraint %s: %w", constraint.Name, err)
			}
			constraint.Facets, err = pgtable.WithObservedDeleteColumns(constraint.Facets, columns)
			if err != nil {
				return nil, err
			}
			constraint.Match = postgresMatchFromDefinition(constraintDefinition)
		}
		constraint.NotValid = postgresNotValidFromDefinition(constraintDefinition)
		if cockroachUniqueIndexOnly(r.dialect, constraint.Type, constraintDefinition) {
			continue
		}

		constraints = append(constraints, constraint)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read constraints for schema %s: %w", schemaName, err)
	}

	return constraints, nil
}

func decodeConstraintColumns(constraint *catalog.Constraint, columnNames, foreignColumns string) error {
	var err error
	constraint.ColumnNames, err = decodePostgresNameList(columnNames)
	if err != nil {
		return fmt.Errorf("read columns of constraint %s: %w", constraint.Name, err)
	}
	if len(constraint.ColumnNames) > 0 {
		constraint.ColumnName = constraint.ColumnNames[0]
	}
	constraint.ForeignColumns, err = decodePostgresNameList(foreignColumns)
	if err != nil {
		return fmt.Errorf("read referenced columns of constraint %s: %w", constraint.Name, err)
	}
	if len(constraint.ForeignColumns) > 0 {
		constraint.ForeignColumn = &constraint.ForeignColumns[0]
	}
	return nil
}

// cockroachUniqueIndexOnly reports whether a UNIQUE constraint CockroachDB
// reports is a unique index that only CREATE UNIQUE INDEX can describe.
//
// CockroachDB lists every unique index in pg_constraint as a UNIQUE
// constraint, and its definition names each key's direction: measured on
// v26.3.2, `CREATE UNIQUE INDEX t_ab ON t (a, b DESC)` reports
// `UNIQUE (a ASC, b DESC)`. A common constraint carries no key direction, so a
// description of that constraint wrote `CONSTRAINT "t_ab" UNIQUE ("a", "b")`
// and dropped the index it stands for, and the database it built held an
// ascending key. Left out of the constraints, the key is read with the index,
// which keeps each key's direction. A key without a direction still reads as
// a constraint: CockroachDB builds both declarations alike.
func cockroachUniqueIndexOnly(dialect, constraintType, definition string) bool {
	if dialect != platform.CockroachDB || constraintType != "UNIQUE" {
		return false
	}
	trimmed := strings.TrimSpace(definition)
	if !strings.HasPrefix(strings.ToUpper(trimmed), "UNIQUE") {
		return false
	}
	for _, key := range indexkey.ReadDefinition(trimmed, dialect).Keys {
		if strings.HasSuffix(strings.ToUpper(strings.TrimSpace(key)), " DESC") {
			return true
		}
	}
	return false
}

// postgresNotValidFromDefinition reports whether pg_get_constraintdef ends a
// definition with NOT VALID, which it prints last, after the deferral, for a
// CHECK or foreign key the server has not validated. PostgreSQL 18.6,
// CockroachDB v26.3.2 and YugabyteDB 2026.1.2 print it the same way. The
// clause is read rather than pg_constraint.convalidated, because PostgreSQL
// 18.6 records a NOT ENFORCED constraint with convalidated false, prints no NOT
// VALID for it, and refuses to validate it.
//
// A definition ends in a clause the server writes, never in a name or an
// expression: a CHECK ends with its parenthesized condition and a foreign key
// with its referenced columns, an action or a deferral clause. So a suffix
// cannot come from text the user wrote.
func postgresNotValidFromDefinition(definition string) bool {
	return strings.HasSuffix(strings.TrimSpace(definition), " NOT VALID")
}

// closingParenthesis returns the index of the parenthesis that closes the one
// text opens with, skipping any inside a quoted identifier, or -1.
// postgresNotEnforcedFromDefinition reports whether pg_get_constraintdef
// describes a constraint the server does not check. PostgreSQL 18.6 ends such
// a CHECK or foreign key with ` NOT ENFORCED`, after its deferral clauses:
// `FOREIGN KEY (a) REFERENCES p(id) MATCH FULL DEFERRABLE NOT ENFORCED`. The
// definition is read rather than pg_constraint.conenforced, which exists only
// from PostgreSQL 18, so one query serves every server the reader reads
// (stokaro/ptah#3853).
func postgresNotEnforcedFromDefinition(definition string) bool {
	return strings.HasSuffix(definition, " NOT ENFORCED")
}

// postgresTemporalFromDefinition answers whether pg_get_constraintdef prints a
// temporal key: `PRIMARY KEY (id, valid_at WITHOUT OVERLAPS)` and `UNIQUE (id,
// k, valid_at WITHOUT OVERLAPS)` for a key, and `FOREIGN KEY (pid, PERIOD
// valid_at) REFERENCES p(id, PERIOD valid_at)` for a foreign key, measured on
// PostgreSQL 18.6. pg_constraint.conperiod is true for each. The definition is
// read rather than the column, which exists only from PostgreSQL 18, so one
// query serves every server the reader reads (stokaro/ptah#6330). A quoted
// name that spells the words is not read as the clause.
func postgresTemporalFromDefinition(constraintType, definition string) (withoutOverlaps, period bool) {
	switch constraintType {
	case "PRIMARY KEY", "UNIQUE":
		return indexOutsideQuotes(definition, " WITHOUT OVERLAPS)") >= 0, false
	case "FOREIGN KEY":
		return false, indexOutsideQuotes(definition, ", PERIOD ") >= 0
	default:
		return false, false
	}
}

// postgresMatchFromDefinition answers the MATCH type pg_get_constraintdef
// prints for a foreign key, FULL or PARTIAL, and empty for MATCH SIMPLE, which
// it does not print. The clause follows the referenced columns directly:
// `FOREIGN KEY (a, b) REFERENCES p(id, k) MATCH FULL ON DELETE CASCADE` on
// PostgreSQL 18.6, CockroachDB v26.3.2 and YugabyteDB 2026.1.2. It is found
// after the referenced column list, so a quoted name that spells the words
// cannot be read as the clause.
func postgresMatchFromDefinition(definition string) string {
	references := indexOutsideQuotes(definition, " REFERENCES ")
	if references < 0 {
		return ""
	}
	target := definition[references+len(" REFERENCES "):]
	end := closingParenthesis(target)
	if end < 0 {
		return ""
	}
	clauses := strings.TrimLeft(target[end+1:], " ")
	for _, match := range []string{"FULL", "PARTIAL"} {
		if clauses == "MATCH "+match || strings.HasPrefix(clauses, "MATCH "+match+" ") {
			return match
		}
	}
	return ""
}

// indexOutsideQuotes answers where word first appears in text outside a
// double-quoted identifier, and -1 where it does not.
func indexOutsideQuotes(text, word string) int {
	quoted := false
	for i := range len(text) {
		switch {
		case text[i] == '"':
			quoted = !quoted
		case !quoted && strings.HasPrefix(text[i:], word):
			return i
		}
	}
	return -1
}

func closingParenthesis(text string) int {
	depth := 0
	quoted := false
	for i := range len(text) {
		switch {
		case text[i] == '"':
			quoted = !quoted
		case quoted:
		case text[i] == '(':
			depth++
		case text[i] == ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// installedExtension is one row of pg_extension, as the extension owner
// observes it.
type installedExtension struct {
	name     string
	observed pgextension.ObservedExtension
}

func (r *Reader) readExtensions(ctx context.Context) ([]installedExtension, error) {
	// Use a simpler query that only relies on pg_extension and pg_namespace
	// These are core system catalogs that are consistent across PostgreSQL versions
	extensionsQuery := `
		SELECT
			e.extname AS extension_name,
			e.extversion AS installed_version,
			n.nspname AS schema_name,
			e.extrelocatable AS relocatable,
			obj_description(e.oid, 'pg_extension') AS comment
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		ORDER BY e.extname`

	rows, err := r.db.QueryContext(ctx, extensionsQuery)
	if err != nil {
		return nil, fmt.Errorf("failed to query extensions: %w", err)
	}
	defer rows.Close()

	var extensions []installedExtension
	for rows.Next() {
		var ext installedExtension
		var comment sql.NullString

		err := rows.Scan(
			&ext.name,
			&ext.observed.Version,
			&ext.observed.Schema,
			&ext.observed.Relocatable,
			&comment,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan extension: %w", err)
		}
		if comment.Valid {
			ext.observed.Comment = &comment.String
		}
		extensions = append(extensions, ext)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate extensions: %w", err)
	}

	provides, err := r.readExtensionMembers(ctx)
	if err != nil {
		return nil, err
	}
	var foreignTables map[string][]string
	if r.dialect == platform.Postgres {
		foreignTables, err = r.readExtensionForeignTables(ctx)
		if err != nil {
			return nil, err
		}
	}
	for i := range extensions {
		extensions[i].observed.Provides = provides[extensions[i].name]
		extensions[i].observed.DependentForeignTables = foreignTables[extensions[i].name]
	}

	return extensions, nil
}

// readExtensionMembers reads, per extension, the currentCatalog names that extension
// supplies, keyed by extension name.
//
// This exists because an extension is almost never referenced by its own name.
// A document that depends on `isn` says `isbn`; one that depends on `pgcrypto`
// says `gen_salt`. Asking the currentCatalog is what makes "does anything still need
// this extension" answerable without a hand-maintained table of well-known
// extensions, which would be both unbounded and wrong the moment someone
// installs an extension nobody listed.
//
// pg_depend with deptype 'e' is the extension-membership edge, and the member's
// name lives in a different currentCatalog per object class, hence the union. The five
// classes covered are the ones whose names can appear as an identifier in a
// rendered schema document: types (column types, domains), functions (defaults,
// checks, generated and index expressions, view and trigger bodies), relations
// (extension-supplied tables, views and sequences), and operator classes and
// families (index USING clauses).
//
// Measured on PostgreSQL 17.10: no pg_namespace row is ever an extension member
// for an extension installed into an existing schema, so `public` does not enter
// this set and naming the schema does not pin every extension in the database.
//
// Every arm excludes members whose name also resolves in pg_catalog. Contrib
// extensions overwhelmingly supply OVERLOADS of core functions, so their raw
// member lists contain ordinary words: measured on PostgreSQL 17.10, `citext`
// supplies fifteen names pg_catalog also supplies, among them `max`, `min`,
// `strpos`, `replace`, `split_part` and `translate`, and `pgcrypto` supplies
// `gen_random_uuid`, which core has had since 13. A name pg_catalog also
// supplies is no evidence of a dependency, because pg_catalog is always on the
// search path -- the document resolves it with the extension dropped. Counting
// such a name as evidence pins the extension to schemas that have no
// relationship to it (stokaro/ptah#1280).
//
// The exclusion cannot cost a genuine dependency. Reaching an extension's
// overload rather than the core one requires arguments of that extension's own
// type, and naming that type is what keeps the extension alive through the
// pg_type arm.
//
// The function arm drops one more class of name, and only where dropping it is
// provably free: a name that is a SQL keyword, when the SAME extension also
// contributes a type this member list reports and that type appears in the
// function's own signature. The keyword list comes from the server through
// pg_get_keywords().
//
// The reason to drop such a name at all is that the scan consuming this list
// splits SQL text into identifier-shaped words with no notion of position.
// Measured on PostgreSQL 18.4, `hstore` supplies three functions named `delete`
// and pg_catalog supplies none, so the exclusion above keeps all three, and
// `DELETE FROM audit` in a plpgsql body then reads exactly like a call to
// `delete(h, 'k')` and pins hstore to a database that does not use it
// (stokaro/ptah#1281).
//
// The list has to come from the server because no hand-written one is right.
// `delete`, `each` and `index` are UNRESERVED words: PostgreSQL 18.4 reports 78
// reserved words against 330 unreserved ones, so filtering the reserved list
// catches none of the three, and pinning the unreserved list in Go would be 330
// words that move every release.
//
// The type condition is what makes the drop safe, and it is enforced here
// rather than asserted about the extensions that happen to be installed. An
// earlier form of this filter dropped every keyword-named function member and
// justified it with a survey: over the contrib extensions this build ships, the
// keyword-named function members are hstore's `delete` and `each`, ltree's
// `index` and cube's `cube`, and every one of them takes or returns a type the
// same extension supplies, so a genuine call spells that type on a column, in a
// signature or in a cast and the pg_type arm keeps the extension. That is a
// property of contrib, not of the query. An extension supplying `merge(text,
// text)` and no type at all has its only evidence in that name, and dropping it
// leaves a document whose CHECK calls a function nothing declares -- measured
// on PostgreSQL 18.4 against a fixture extension of exactly that shape, where
// the pinned Atlas community binary v1.3.0 answered `create "names" table: pq:
// function merge(text, text) does not exist`. Requiring the answering type
// makes the redundancy a precondition instead of a coincidence; on the 46
// extensions available here it excludes the same four names as the survey did.
//
// The answering type must itself survive the pg_type arm, or the redundancy is
// asserted one level down instead of two: an extension supplying a type named
// like a pg_catalog type has that name filtered out above, so it can no longer
// answer for anything.
//
// Only this arm is filtered. A type, a relation, an operator class and an
// operator family are each named by nothing but themselves, so excluding a
// keyword-shaped one would throw away the only evidence there is. `cube` shows
// the residue that leaves: its type and its constructor share a name, the type
// arm keeps supplying it, and a view saying `GROUP BY CUBE(x)` still pins the
// extension. That is the cheaper of the two errors -- a block kept where it
// could have been dropped costs this document its compatibility, a block
// dropped where a column needs it costs a document nobody can read.
func (r *Reader) readExtensionMembers(ctx context.Context) (map[string][]string, error) {
	const membersQuery = `
		SELECT e.extname AS extension_name, t.typname AS member_name
		  FROM pg_depend d
		  JOIN pg_extension e ON e.oid = d.refobjid
		  JOIN pg_type t ON t.oid = d.objid
		 WHERE d.deptype = 'e' AND d.classid = 'pg_type'::regclass
		   AND NOT EXISTS (
		       SELECT 1 FROM pg_type core
		         JOIN pg_namespace corens ON corens.oid = core.typnamespace
		        WHERE corens.nspname = 'pg_catalog' AND core.typname = t.typname)
		UNION
		SELECT e.extname, p.proname
		  FROM pg_depend d
		  JOIN pg_extension e ON e.oid = d.refobjid
		  JOIN pg_proc p ON p.oid = d.objid
		 WHERE d.deptype = 'e' AND d.classid = 'pg_proc'::regclass
		   AND NOT EXISTS (
		       SELECT 1 FROM pg_proc core
		         JOIN pg_namespace corens ON corens.oid = core.pronamespace
		        WHERE corens.nspname = 'pg_catalog' AND core.proname = p.proname)
		   AND NOT (
		       EXISTS (
		           SELECT 1 FROM pg_get_keywords() k WHERE k.word = p.proname)
		       AND EXISTS (
		           SELECT 1
		             FROM pg_depend typedep
		             JOIN pg_type answering ON answering.oid = typedep.objid
		            WHERE typedep.deptype = 'e'
		              AND typedep.classid = 'pg_type'::regclass
		              AND typedep.refobjid = e.oid
		              -- Argument position ONLY. The redundancy this gate relies on
		              -- is that a genuine call spells the answering type, and only
		              -- an argument obliges the caller to: a return type or an OUT
		              -- parameter is named by the function, not by the call site.
		              -- Measured: an extension supplying merge(text, text)
		              -- RETURNS kwbox had its member dropped while the document
		              -- kept a CHECK calling merge, which then failed to
		              -- materialize (stokaro/ptah#1281).
		              AND answering.oid = ANY (p.proargtypes)
		              AND NOT EXISTS (
		                  SELECT 1 FROM pg_type core
		                    JOIN pg_namespace corens ON corens.oid = core.typnamespace
		                   WHERE corens.nspname = 'pg_catalog'
		                     AND core.typname = answering.typname)))
		UNION
		SELECT e.extname, c.relname
		  FROM pg_depend d
		  JOIN pg_extension e ON e.oid = d.refobjid
		  JOIN pg_class c ON c.oid = d.objid
		 WHERE d.deptype = 'e' AND d.classid = 'pg_class'::regclass
		   AND NOT EXISTS (
		       SELECT 1 FROM pg_class core
		         JOIN pg_namespace corens ON corens.oid = core.relnamespace
		        WHERE corens.nspname = 'pg_catalog' AND core.relname = c.relname)
		UNION
		SELECT e.extname, opc.opcname
		  FROM pg_depend d
		  JOIN pg_extension e ON e.oid = d.refobjid
		  JOIN pg_opclass opc ON opc.oid = d.objid
		 WHERE d.deptype = 'e' AND d.classid = 'pg_opclass'::regclass
		   AND NOT EXISTS (
		       SELECT 1 FROM pg_opclass core
		         JOIN pg_namespace corens ON corens.oid = core.opcnamespace
		        WHERE corens.nspname = 'pg_catalog' AND core.opcname = opc.opcname)
		UNION
		SELECT e.extname, opf.opfname
		  FROM pg_depend d
		  JOIN pg_extension e ON e.oid = d.refobjid
		  JOIN pg_opfamily opf ON opf.oid = d.objid
		 WHERE d.deptype = 'e' AND d.classid = 'pg_opfamily'::regclass
		   AND NOT EXISTS (
		       SELECT 1 FROM pg_opfamily core
		         JOIN pg_namespace corens ON corens.oid = core.opfnamespace
		        WHERE corens.nspname = 'pg_catalog' AND core.opfname = opf.opfname)
		 ORDER BY 1, 2`

	rows, err := r.db.QueryContext(ctx, membersQuery)
	if err != nil {
		return nil, fmt.Errorf("failed to query extension members: %w", err)
	}
	defer rows.Close()

	members := make(map[string][]string)
	for rows.Next() {
		var extensionName, memberName string
		if err := rows.Scan(&extensionName, &memberName); err != nil {
			return nil, fmt.Errorf("failed to scan extension member: %w", err)
		}
		members[extensionName] = append(members[extensionName], memberName)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate extension members: %w", err)
	}

	return members, nil
}

// readSequences reads standalone PostgreSQL sequences.
//
// It deliberately excludes implicit sequences that back a SERIAL / BIGSERIAL /
// identity column. PostgreSQL makes a SERIAL-generated sequence and a manually
// created sequence attached with OWNED BY currentCatalog-identical at the ownership
// level (both carry an auto pg_depend edge to a column), and pg_get_serial_sequence
// keys on that same ownership edge — so neither deptype nor pg_get_serial_sequence
// alone can separate them. The distinguishing signal is the owning column's
// DEFAULT: a sequence is implicit exactly when it is an identity sequence
// (INTERNAL dependency) or is owned by a column whose DEFAULT draws from that
// very sequence (the SERIAL shape). This means:
//   - a standalone sequence merely consumed via DEFAULT nextval(...) but not
//     owned by any column is surfaced (the common shared-sequence case);
//   - a sequence with a lifecycle-only OWNED BY (owner column does not draw its
//     default from it) is surfaced, with OwnedBy populated;
//   - only genuine SERIAL/identity backing sequences are excluded.
func (r *Reader) readSequences(ctx context.Context) ([]catalog.Sequence, error) {
	var sequences []catalog.Sequence
	for _, schemaName := range r.catalogScopes() {
		schemaSequences, err := r.readSequencesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		sequences = append(sequences, schemaSequences...)
	}
	return sequences, nil
}

// readSequencesForSchema reads one schema's sequences through whichever currentCatalog
// the target carries.
func (r *Reader) readSequencesForSchema(ctx context.Context, schemaName string) ([]catalog.Sequence, error) {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return r.readSequencesFromInformationSchema(ctx, schemaName)
	}
	return r.readSequencesFromPgCatalog(ctx, schemaName)
}

// readSequencesFromInformationSchema reads sequences from the SQL-standard view
// on a target without pg_sequence or the pg_catalog helpers the query below
// needs.
//
// The identifiers are quoted on purpose, and the quoting is the whole reason
// this path works. Measured 2026-08-21 against the Cloud Spanner emulator behind
// PGAdapter 0.55.2: on a database holding three sequences,
// `information_schema.sequences` answers zero rows while
// `"information_schema"."sequences"` answers three. PGAdapter matches the
// unquoted spelling and serves a stub built from `select ... where false`, so
// the sequences looked unreadable and the capability was declared false for
// that reason (stokaro/ptah#1856). Unquoting any of these identifiers restores
// the empty answer, so a schema Ptah just applied would read back as having no
// sequences and be planned again on every run.
//
// The options the view reports as NULL stay nil rather than becoming zero. A
// target that carries no increment has not set it to 0, and the comparator
// skips an option the declaration does not state -- writing 0 here would turn
// every unstated option into a difference.
func (r *Reader) readSequencesFromInformationSchema(ctx context.Context, schemaName string) ([]catalog.Sequence, error) {
	const query = `
		SELECT
			"sequence_schema",
			"sequence_name",
			"data_type",
			"start_value",
			"increment",
			"minimum_value",
			"maximum_value",
			"cycle_option",
			"counter_start_value"
		FROM "information_schema"."sequences"
		WHERE "sequence_schema" = $1
		ORDER BY "sequence_name"`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query sequences for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var sequences []catalog.Sequence
	for rows.Next() {
		var (
			seq         catalog.Sequence
			rawSchema   string
			start       sql.NullString
			increment   sql.NullString
			minValue    sql.NullString
			maxValue    sql.NullString
			cycleOption sql.NullString
			counter     sql.NullString
		)
		if err := rows.Scan(
			&rawSchema, &seq.Name, &seq.DataType,
			&start, &increment, &minValue, &maxValue, &cycleOption, &counter,
		); err != nil {
			return nil, fmt.Errorf("failed to scan sequence for schema %s: %w", schemaName, err)
		}
		seq.Schema = r.outputSchema(rawSchema)
		seq.DataType = standardSequenceType(seq.DataType)
		// The counter start is where this target records the value START
		// COUNTER WITH set, and start_value is NULL there. Preferring it keeps
		// a declared start comparable; falling back keeps the standard column
		// meaningful on a target that fills it instead.
		seq.Start = firstReportedInt64(counter, start)
		seq.Increment = reportedInt64(increment)
		seq.MinValue = reportedInt64(minValue)
		seq.MaxValue = reportedInt64(maxValue)
		seq.Cycle = strings.EqualFold(cycleOption.String, "YES")
		sequences = append(sequences, seq)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read sequences for schema %s: %w", schemaName, err)
	}
	return sequences, nil
}

// standardSequenceType spells a sequence's type the way the rest of Ptah does.
//
// Spanner reports INT64, which is the same 64-bit integer PostgreSQL's own
// information_schema calls bigint. Leaving the engine's spelling in place would
// make a declared `AS bigint` differ from the currentCatalog on every comparison and
// plan a type change that has nothing to change (stokaro/ptah#1856).
func standardSequenceType(reported string) string {
	if strings.EqualFold(reported, "INT64") {
		return "bigint"
	}
	return reported
}

// reportedInt64 turns a currentCatalog value the view may leave NULL into a pointer,
// so "not reported" stays distinguishable from zero.
func reportedInt64(value sql.NullString) *int64 {
	if !value.Valid {
		return nil
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(value.String), 10, 64)
	if err != nil {
		return nil
	}
	return &parsed
}

// firstReportedInt64 returns the first of its arguments the currentCatalog reported.
func firstReportedInt64(values ...sql.NullString) *int64 {
	for _, value := range values {
		if parsed := reportedInt64(value); parsed != nil {
			return parsed
		}
	}
	return nil
}

// cockroachIdentitySequence decides whether a sequence that pg_depend ties to
// a column with deptype 'i' is the column's identity sequence. PostgreSQL
// gives 'i' to the identity sequence alone. CockroachDB gives it to every
// sequence OWNED BY an identity column: measured on v26.4.1 and v25.4.21,
// `CREATE SEQUENCE items_extra OWNED BY items.id` on an identity column reads
// 'i' beside items_id_seq, and read as implicit the sequence is left out of
// the schema, so every plan creates it again. pg_get_serial_sequence names the
// sequence the column draws from, items_id_seq, on both versions.
const cockroachIdentitySequence = `COALESCE(
					pg_get_serial_sequence(quote_ident(owner_ns.nspname) || '.' || quote_ident(owner_tbl.relname), owner_col.attname)::REGCLASS::OID = c.oid,
					false
				)`

func (r *Reader) readSequencesFromPgCatalog(ctx context.Context, schemaName string) ([]catalog.Sequence, error) {
	identitySequence := "true"
	if r.dialect == platform.CockroachDB {
		identitySequence = cockroachIdentitySequence
	}
	serialOptions := "true"
	if r.dialect == platform.Postgres {
		serialOptions = postgresSerialOptions
	}

	query := `
		SELECT
			n.nspname AS schema_name,
			c.relname AS sequence_name,
			format_type(s.seqtypid, NULL) AS data_type,
			s.seqstart AS start_value,
			s.seqincrement AS increment_by,
			s.seqmin AS min_value,
			s.seqmax AS max_value,
			-- pg_sequence.seqcache reads 1 for every sequence on CockroachDB
			-- v26.4.1, whatever its cache; pg_sequences.cache_size reads the
			-- cache, and is seqcache itself on PostgreSQL and YugabyteDB.
			COALESCE(ps.cache_size, s.seqcache) AS cache_size,
			s.seqcycle AS is_cycled,
			owner_ns.nspname AS owned_schema,
			owner_tbl.relname AS owned_table,
			owner_col.attname AS owned_column,
			obj_description(c.oid, 'pg_class') AS comment,
			CASE
				WHEN dep.refobjid IS NULL THEN false
				WHEN dep.deptype = 'i' THEN ` + identitySequence + `
				-- A sequence a DOMAIN column draws from is not implicit, however
				-- the currentCatalog edges look. "Implicit" here means "writing the
				-- owning column back recreates this sequence on its own", and
				-- only the SERIAL shorthand and an identity column do that.
				-- Neither is available to a domain column: SERIAL always builds
				-- an integer column, so the column is written back as its domain
				-- with an ordinary nextval default, and the sequence that
				-- default names has to be created too. Calling it implicit
				-- omitted the CREATE SEQUENCE and the emitted DDL failed on
				-- replay with ERROR: relation "s" does not exist. See
				-- stokaro/ptah#1242, and #657 for the rest of this rule.
				WHEN owner_col_type.typtype = 'd' THEN false
				ELSE (` + serialOptions + `) AND EXISTS (
					SELECT 1
					FROM pg_attrdef ad
					JOIN pg_depend dd ON dd.classid = 'pg_attrdef'::regclass
						AND dd.objid = ad.oid
						AND dd.refclassid = 'pg_class'::regclass
						AND dd.refobjid = c.oid
						AND dd.deptype = 'n'
					WHERE ad.adrelid = dep.refobjid AND ad.adnum = dep.refobjsubid
				)
			END AS is_implicit
		FROM pg_sequence s
		JOIN pg_class c ON c.oid = s.seqrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_sequences ps ON ps.schemaname = n.nspname AND ps.sequencename = c.relname
		LEFT JOIN pg_depend dep ON dep.objid = c.oid
			AND dep.classid = 'pg_class'::regclass
			AND dep.refclassid = 'pg_class'::regclass
			AND dep.deptype IN ('a', 'i')
			AND dep.refobjsubid > 0
		LEFT JOIN pg_class owner_tbl ON owner_tbl.oid = dep.refobjid
		LEFT JOIN pg_namespace owner_ns ON owner_ns.oid = owner_tbl.relnamespace
		LEFT JOIN pg_attribute owner_col ON owner_col.attrelid = dep.refobjid AND owner_col.attnum = dep.refobjsubid
		LEFT JOIN pg_type owner_col_type ON owner_col_type.oid = owner_col.atttypid
		WHERE n.nspname = $1
		ORDER BY n.nspname, c.relname`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query sequences for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var sequences []catalog.Sequence
	for rows.Next() {
		var (
			seq         catalog.Sequence
			rawSchema   string
			start       int64
			increment   int64
			minValue    int64
			maxValue    int64
			cache       int64
			ownedSchema sql.NullString
			ownedTable  sql.NullString
			ownedColumn sql.NullString
			comment     sql.NullString
			isImplicit  bool
		)
		if err := rows.Scan(
			&rawSchema,
			&seq.Name,
			&seq.DataType,
			&start,
			&increment,
			&minValue,
			&maxValue,
			&cache,
			&seq.Cycle,
			&ownedSchema,
			&ownedTable,
			&ownedColumn,
			&comment,
			&isImplicit,
		); err != nil {
			return nil, fmt.Errorf("failed to scan sequence for schema %s: %w", schemaName, err)
		}
		if isImplicit {
			// Sequence is a SERIAL/identity backing sequence; it is managed by
			// its owning column, not as a standalone object.
			continue
		}
		seq.Schema = r.outputSchema(rawSchema)
		seq.Start = &start
		seq.Increment = &increment
		seq.MinValue = &minValue
		seq.MaxValue = &maxValue
		seq.Cache = &cache
		if ownedTable.Valid && ownedColumn.Valid {
			// Qualify the owner with its schema only when it differs from the
			// sequence's own schema, so same-schema owners round-trip against
			// the common unqualified `owned_by="table.column"` annotation. The
			// owner is written as tableref.Column writes a column reference,
			// a name quoted when it holds a dot, which is the form the SQL
			// schema reader records: joined with a bare dot, the column id of
			// the table "a.b" and the column "b.id" of the table a are one
			// string, and the renderer writes either as
			// `OWNED BY "a"."b"."id"`.
			var ownerSchema string
			if ownedSchema.Valid && ownedSchema.String != rawSchema {
				ownerSchema = ownedSchema.String
			}
			seq.OwnedBy = tableref.Column(ownerSchema, ownedTable.String, ownedColumn.String)
		}
		if comment.Valid {
			seq.Comment = comment.String
		}
		sequences = append(sequences, seq)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read sequences for schema %s: %w", schemaName, err)
	}
	if err := r.readSequenceCacheScopes(ctx, schemaName, sequences); err != nil {
		return nil, err
	}
	return sequences, nil
}

// readSequenceGrantsForSchema reads the GRANTs on every sequence of one
// schema: a standalone one, and the one a serial or identity column owns.
//
// A sequence a column owns is not described as an object of its own --
// readSequences leaves it to the column -- but a grant on it is a grant like
// any other, and a declaration names it as one: `GRANT USAGE ON SEQUENCE
// items_id_seq`. Without it in this read, a declared grant on such a sequence
// is never seen held and is planned again on every run, and a missing or an
// extra one is not seen at all (stokaro/ptah#4037). The grant names the
// sequence as the catalog does, which is the name a declaration uses too. The
// owner's own entry is [Reader.readOwnerPrivilegesForSchema]'s.
func (r *Reader) readSequenceGrantsForSchema(ctx context.Context, schemaName string) ([]catalog.Grant, error) {
	const query = `
		SELECT
			COALESCE(grantee.rolname, 'PUBLIC') AS grantee,
			acl.privilege_type,
			n.nspname AS schema_name,
			c.relname AS object_name,
			acl.is_grantable AS with_option,
			grantor.rolname AS grantor
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		CROSS JOIN LATERAL aclexplode(c.relacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE c.relkind = 'S'
		AND n.nspname = $1
		AND acl.grantee <> c.relowner
		ORDER BY n.nspname, c.relname, COALESCE(grantee.rolname, 'PUBLIC'), acl.privilege_type`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query sequence grants for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	for rows.Next() {
		grant := catalog.Grant{ObjectType: "SEQUENCE"}
		var rawSchema string
		if err := rows.Scan(&grant.Role, &grant.Privilege, &rawSchema, &grant.ObjectName, &grant.WithOption, &grant.GrantedBy); err != nil {
			return nil, fmt.Errorf("failed to scan sequence grant for schema %s: %w", schemaName, err)
		}
		grant.Schema = r.outputSchema(rawSchema)
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read sequence grants for schema %s: %w", schemaName, err)
	}
	return grants, nil
}

// enhanceTablesWithConstraints adds constraint information to table columns
func (r *Reader) enhanceTablesWithConstraints(tables []catalog.Table, constraints []catalog.Constraint) {
	// Create maps for quick lookup
	primaryKeys := make(map[string]map[string]bool)
	uniqueKeys := make(map[string]map[string]bool)

	for _, constraint := range constraints {
		tableName := constraint.QualifiedTableName()
		if constraint.Type == "PRIMARY KEY" {
			if primaryKeys[tableName] == nil {
				primaryKeys[tableName] = make(map[string]bool)
			}
			primaryKeys[tableName][constraint.ColumnName] = true
		}
		if constraint.Type == "UNIQUE" {
			columns := constraint.ColumnNamesOrDefault()
			if len(columns) != 1 {
				continue
			}
			if uniqueKeys[tableName] == nil {
				uniqueKeys[tableName] = make(map[string]bool)
			}
			uniqueKeys[tableName][columns[0]] = true
		}
	}

	// Update table columns with constraint information
	for i := range tables {
		for j := range tables[i].Columns {
			col := &tables[i].Columns[j]           // #nosec G602 -- index bounded by `range tables[i].Columns`
			tableName := tables[i].QualifiedName() // #nosec G602 -- index bounded by `range tables`

			if primaryKeys[tableName] != nil && primaryKeys[tableName][col.Name] {
				col.IsPrimaryKey = true
			}
			if uniqueKeys[tableName] != nil && uniqueKeys[tableName][col.Name] {
				col.IsUnique = true
			}
		}
	}
}

// enhanceTablesWithIndexes marks primary-key columns from the actual
// primary-key indexes.
//
// This is authoritative: a real SERIAL primary key has a primary-key index that
// PostgreSQL creates, so it is detected here. It deliberately does NOT infer a
// primary key from a column merely being auto-increment: a column that draws
// its default from a standalone sequence via nextval(...) is auto-increment but
// is not a primary key, and inferring one produced a phantom primary-key diff
// on an otherwise clean round-trip (issue #675).
func (r *Reader) enhanceTablesWithIndexes(tables []catalog.Table, indexes []catalog.Index) {
	primaryKeyColumns := make(map[string]map[string]bool)
	for _, index := range indexes {
		if !index.IsPrimary {
			continue
		}
		// Key on the schema-qualified table name (matching
		// enhanceTablesWithConstraints) so same-named tables in different schemas
		// do not merge their primary-key columns.
		tableName := index.QualifiedTableName()
		if primaryKeyColumns[tableName] == nil {
			primaryKeyColumns[tableName] = make(map[string]bool)
		}
		for _, column := range index.Columns {
			primaryKeyColumns[tableName][column] = true
		}
	}
	for i := range tables {
		tableName := tables[i].QualifiedName()
		for j := range tables[i].Columns {
			col := &tables[i].Columns[j]
			if primaryKeyColumns[tableName][col.Name] {
				col.IsPrimaryKey = true
			}
		}
	}
}

// readFunctions reads all PostgreSQL custom functions from the database.
//
// This function automatically excludes ALL extension-owned functions to prevent
// migration generation from attempting to drop functions that are managed by
// PostgreSQL extensions. This is a generic solution that works for any extension
// (btree_gin, pg_trgm, uuid-ossp, postgis, hstore, etc.) without requiring
// manual configuration of specific extension names.
//
// The exclusion is implemented using PostgreSQL system catalogs:
// - pg_depend: tracks dependencies between database objects
// - pg_extension: contains information about installed extensions
// - Functions with dependency type 'e' (extension) are automatically filtered out
//
// This approach is more robust than maintaining a manual list of problematic
// extensions because it automatically handles any extension that creates functions.
func (r *Reader) readFunctions(ctx context.Context) ([]catalog.Function, error) {
	var functions []catalog.Function
	for _, schemaName := range r.catalogScopes() {
		schemaFunctions, err := r.readFunctionsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		functions = append(functions, schemaFunctions...)
	}
	return functions, nil
}

func (r *Reader) readViews(ctx context.Context) ([]catalog.View, error) {
	var views []catalog.View
	for _, schemaName := range r.catalogScopes() {
		schemaViews, err := r.readViewsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		views = append(views, schemaViews...)
	}
	return views, nil
}

func (r *Reader) readViewsForSchema(ctx context.Context, schemaName string) ([]catalog.View, error) {
	viewsQuery := `
		SELECT
			n.nspname AS schema_name,
			c.relname AS view_name,
			pg_get_viewdef(c.oid, true) AS view_definition,
			` + r.viewCheckOptionExpr() + ` AS check_option,
			COALESCE(obj_description(c.oid, 'pg_class'), '') AS comment,
			COALESCE(array_to_json(c.reloptions)::text, '[]') AS options
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		` + r.viewCheckOptionJoin() + `
		WHERE n.nspname = $1
		AND c.relkind = 'v'
		AND c.relname NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY c.relname`

	rows, err := r.catalogQuery(ctx, viewsQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query views: %w", err)
	}
	defer rows.Close()

	var views []catalog.View
	for rows.Next() {
		var view catalog.View
		var options string
		err := rows.Scan(&view.Schema, &view.Name, &view.Body, &view.CheckOption, &view.Comment, &options)
		if err != nil {
			return nil, fmt.Errorf("failed to scan view: %w", err)
		}
		if view.Options, err = relationOptions(options); err != nil {
			return nil, fmt.Errorf("failed to read the options of view %s: %w", view.Name, err)
		}
		view.Schema = r.outputSchema(view.Schema)
		views = append(views, view)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read views for schema %s: %w", schemaName, err)
	}
	// A body read as stored names this database and the OIDs of its
	// relations and types where the server stores it that way; see
	// [storedbody].
	localizer := storedbody.For(r.db, r.dialect)
	for i := range views {
		var err error
		if views[i].Body, err = localizer.Localize(ctx, views[i].Body); err != nil {
			return nil, fmt.Errorf("view %s: %w", views[i].Name, err)
		}
	}
	return views, nil
}

func (r *Reader) readMaterializedViews(ctx context.Context) ([]catalog.MaterializedView, error) {
	var views []catalog.MaterializedView
	for _, schemaName := range r.catalogScopes() {
		schemaViews, err := r.readMaterializedViewsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		views = append(views, schemaViews...)
	}
	return views, nil
}

func (r *Reader) readMaterializedViewsForSchema(ctx context.Context, schemaName string) ([]catalog.MaterializedView, error) {
	viewsQuery := `
		SELECT
			n.nspname AS schema_name,
			c.relname AS view_name,
			pg_get_viewdef(c.oid, true) AS view_definition,
			COALESCE(obj_description(c.oid, 'pg_class'), '') AS comment,
			COALESCE(array_to_json(c.reloptions)::text, '[]') AS options,
			NOT COALESCE(c.relispopulated, true) AS unpopulated
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1
		AND c.relkind = 'm'
		ORDER BY c.relname`

	rows, err := r.catalogQuery(ctx, viewsQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query materialized views: %w", err)
	}
	defer rows.Close()

	var views []catalog.MaterializedView
	for rows.Next() {
		var view catalog.MaterializedView
		var options string
		err := rows.Scan(&view.Schema, &view.Name, &view.Body, &view.Comment, &options, &view.Unpopulated)
		if err != nil {
			return nil, fmt.Errorf("failed to scan materialized view: %w", err)
		}
		if view.Options, err = relationOptions(options); err != nil {
			return nil, fmt.Errorf("failed to read the options of materialized view %s: %w", view.Name, err)
		}
		view.Schema = r.outputSchema(view.Schema)
		views = append(views, view)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read materialized views for schema %s: %w", schemaName, err)
	}
	localizer := storedbody.For(r.db, r.dialect)
	for i := range views {
		var err error
		if views[i].Body, err = localizer.Localize(ctx, views[i].Body); err != nil {
			return nil, fmt.Errorf("materialized view %s: %w", views[i].Name, err)
		}
	}
	return views, nil
}

// relationOptions decodes a relation's pg_class.reloptions, read as a JSON
// array, leaving out a view's check_option, which the reader takes from
// information_schema.views and the comparison models.
func relationOptions(encoded string) ([]string, error) {
	var options []string
	if err := json.Unmarshal([]byte(encoded), &options); err != nil {
		return nil, err
	}
	options = slices.DeleteFunc(options, func(option string) bool {
		return strings.HasPrefix(strings.ToLower(option), "check_option=")
	})
	if len(options) == 0 {
		return nil, nil
	}
	return options, nil
}

func (r *Reader) readTriggers(ctx context.Context) ([]catalog.Trigger, error) {
	var triggers []catalog.Trigger
	for _, schemaName := range r.catalogScopes() {
		schemaTriggers, err := r.readTriggersForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		triggers = append(triggers, schemaTriggers...)
	}
	return triggers, nil
}

func (r *Reader) readTriggersForSchema(ctx context.Context, schemaName string) ([]catalog.Trigger, error) {
	// The WHEN condition comes out of pg_get_triggerdef, and a server without
	// the function refuses the whole statement rather than the one column, so
	// there the definition is a constant and each trigger is read without its
	// condition. See [capability.CatalogTriggerDefinitions].
	definition := "pg_get_triggerdef(trg.oid)"
	if !r.caps.Has(capability.CatalogTriggerDefinitions) {
		definition = "''"
	}
	// A row trigger on a partitioned table has a copy on each partition, which
	// PostgreSQL creates and drops with the parent's: DROP TRIGGER on one answers
	// `cannot drop trigger ... because trigger ... requires it`. Read as a trigger
	// of its own, every copy is a planned removal the server refuses. The column is
	// read through to_jsonb because the PostgreSQL 11 that YugabyteDB 2024.2 speaks
	// does not have it, and marks such a copy tgisinternal instead.
	notCopy := ""
	// A server without PostgreSQL's trigger catalog does not expose
	// constraint triggers or replication firing modes.
	state := "'O'"
	if r.readsPartitionCopies() {
		state = `CASE WHEN COALESCE(to_jsonb(trg)->>'tgconstraint','0') <> '0'
			THEN 'CONSTRAINT' ELSE COALESCE(to_jsonb(trg)->>'tgenabled','O') END`
		notCopy = "AND COALESCE(to_jsonb(trg) ->> 'tgparentid', '0') = '0'"
	}
	triggersQuery := `
		SELECT
			n.nspname AS schema_name,
			tbl.relname AS table_name,
			trg.tgname AS trigger_name,
			CASE
				WHEN (trg.tgtype & 2) <> 0 THEN 'BEFORE'
				WHEN (trg.tgtype & 64) <> 0 THEN 'INSTEAD OF'
				ELSE 'AFTER'
			END AS timing,
			concat_ws(' OR ',
				CASE WHEN (trg.tgtype & 4) <> 0 THEN 'INSERT' END,
				CASE WHEN (trg.tgtype & 8) <> 0 THEN 'DELETE' END,
				CASE WHEN (trg.tgtype & 16) <> 0 THEN 'UPDATE' || COALESCE(' OF ' || (
					SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY k.position)
					FROM unnest(trg.tgattr::int2[]) WITH ORDINALITY AS k(attnum, position)
					JOIN pg_attribute a ON a.attrelid = trg.tgrelid AND a.attnum = k.attnum
				), '') END,
				CASE WHEN (trg.tgtype & 32) <> 0 THEN 'TRUNCATE' END
			) AS event,
			CASE WHEN (trg.tgtype & 1) <> 0 THEN 'ROW' ELSE 'STATEMENT' END AS for_each,
			p.prosrc AS body,
			p.proname AS execute_function,
			fn.nspname AS function_schema,
			encode(trg.tgargs, 'hex') AS function_arguments_hex,
			COALESCE(obj_description(trg.oid, 'pg_trigger'), '') AS comment,
			` + definition + ` AS definition,
			COALESCE(trg.tgoldtable, '') AS old_table,
			COALESCE(trg.tgnewtable, '') AS new_table,
			` + state + ` AS trigger_state
		FROM pg_trigger trg
		JOIN pg_class tbl ON tbl.oid = trg.tgrelid
		JOIN pg_namespace n ON n.oid = tbl.relnamespace
		JOIN pg_proc p ON p.oid = trg.tgfoid
		JOIN pg_namespace fn ON fn.oid = p.pronamespace
		WHERE n.nspname = $1
		AND NOT trg.tgisinternal
		` + notCopy + `
		ORDER BY tbl.relname, trg.tgname`

	rows, err := r.catalogQuery(ctx, triggersQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query triggers: %w", err)
	}
	defer rows.Close()

	var triggers []catalog.Trigger
	for rows.Next() {
		var trigger catalog.Trigger
		var definition string
		var argumentsHex string
		var triggerState string
		var functionSchema string
		err := rows.Scan(
			&trigger.Schema,
			&trigger.Table,
			&trigger.Name,
			&trigger.Timing,
			&trigger.Event,
			&trigger.ForEach,
			&trigger.Body,
			&trigger.ExecuteFunction,
			&functionSchema,
			&argumentsHex,
			&trigger.Comment,
			&definition,
			&trigger.OldTable,
			&trigger.NewTable,
			&triggerState,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan trigger: %w", err)
		}
		if revisiontable.IsNative(trigger.Table) {
			continue
		}
		switch triggerState {
		case "O":
		case "D":
			trigger.Disabled = true
		default:
			mode := map[string]string{"R": "ENABLE REPLICA", "A": "ENABLE ALWAYS", "CONSTRAINT": "CONSTRAINT"}[triggerState]
			if mode == "" {
				mode = triggerState
			}
			return nil, fmt.Errorf("cannot represent %s trigger %q on %s", mode, trigger.Name, catalog.QualifyTableName(trigger.Schema, trigger.Table))
		}
		arguments, err := hex.DecodeString(argumentsHex)
		if err != nil || len(arguments) > 0 && arguments[len(arguments)-1] != 0 {
			return nil, fmt.Errorf("invalid trigger arguments for %s.%s: %q", trigger.Table, trigger.Name, argumentsHex)
		}
		if len(arguments) > 0 {
			trigger.FunctionArguments = strings.Split(string(arguments[:len(arguments)-1]), "\x00")
		}
		// The WHEN condition is read out of the definition; see
		// [triggerdef.When] for why the catalog column cannot be printed. A
		// server without pg_get_triggerdef leaves it unread, and the trigger
		// says so.
		trigger.When = triggerdef.When(definition)
		trigger.Definition = definition
		trigger.WhenUnread = !r.caps.Has(capability.CatalogTriggerDefinitions)
		trigger.Schema = r.outputSchema(trigger.Schema)
		// The function can be in any schema, as a referenced table can, and a
		// trigger written back from this read has to name the one it runs: a
		// bare name resolves along the session's search path, which need not
		// reach the function's schema on another database.
		trigger.ExecuteFunction = catalog.QualifyTableName(r.referencedSchema(functionSchema), trigger.ExecuteFunction)
		triggers = append(triggers, trigger)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read triggers for schema %s: %w", schemaName, err)
	}
	return triggers, nil
}

// describedRoutinePredicate says which rows of pg_proc are routines this
// reader describes, joined to pg_namespace as n and pg_language as l.
//
// It is one predicate for two reads, the routines and their privileges,
// because a privilege is reported on an object the description has: two
// copies would agree when the second was written and drift when the first
// learned a new exclusion, and a grant would then name a routine the
// description never mentions.
const describedRoutinePredicate = `
		-- Functions and procedures, which are the two routine kinds a schema
		-- can declare. Aggregates ('a') and window functions ('w') are left
		-- out on purpose: both are defined by naming other routines rather
		-- than by a body a schema can carry, and neither has a Ptah
		-- declaration to compare against (stokaro/ptah#1722).
		AND p.prokind IN ('f', 'p')
		AND l.lanname != 'internal'  -- Exclude internal functions
		-- Escaped for the same reason as the role filters above: a bare _
		-- is a LIKE wildcard, so the unescaped form also excluded ordinary
		-- functions such as ptahxtriggery (stokaro/ptah#1291).
		AND p.proname NOT LIKE 'ptah\_trigger\_%' ESCAPE '\'
		-- Exclude extension-owned functions to prevent migration issues
		-- Extension functions cannot be dropped independently and should be managed by the extension
		AND NOT EXISTS (
			SELECT 1 FROM pg_depend d
			JOIN pg_extension e ON e.oid = d.refobjid
			WHERE d.objid = p.oid AND d.deptype = 'e'
		)`

func (r *Reader) readFunctionsForSchema(ctx context.Context, schemaName string) ([]catalog.Function, error) {
	functionsQuery := `
		SELECT
			p.proname AS function_name,
			pg_get_function_arguments(p.oid) AS parameters,
			pg_get_function_identity_arguments(p.oid) AS identity_arguments,
			-- COALESCE because pg_get_function_result is NULL for a procedure,
			-- which is the currentCatalog stating the property that separates the two
			-- kinds (stokaro/ptah#1722).
			COALESCE(pg_get_function_result(p.oid), '') AS returns,
			-- Whether the function returns a set. CockroachDB leaves SETOF out of
			-- pg_get_function_result; see [routineargs.AsSet].
			p.proretset AS returns_set,
			l.lanname AS language,
			CASE p.prosecdef WHEN true THEN 'DEFINER' ELSE 'INVOKER' END AS security,
			CASE p.provolatile
				WHEN 'i' THEN 'IMMUTABLE'
				WHEN 's' THEN 'STABLE'
				WHEN 'v' THEN 'VOLATILE'
			END AS volatility,
			p.prosrc AS body,
			COALESCE(obj_description(p.oid, 'pg_proc'), '') AS comment,
			CASE p.prokind WHEN 'p' THEN 'procedure' ELSE 'function' END AS kind,
			-- The routine's own configuration settings, which is where a pinned
			-- search_path lives. A routine with none reports NULL rather than an
			-- empty array (stokaro/ptah#2356).
			COALESCE(array_to_string(p.proconfig, E'\n'), '') AS settings,
			p.proleakproof AS leakproof,
			p.proisstrict AS strict,
			CASE p.proparallel
				WHEN 's' THEN 'SAFE'
				WHEN 'r' THEN 'RESTRICTED'
				ELSE 'UNSAFE'
			END AS parallel
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		JOIN pg_language l ON l.oid = p.prolang
		WHERE n.nspname = $1` + describedRoutinePredicate + `
		ORDER BY p.proname, pg_get_function_identity_arguments(p.oid)`

	rows, err := r.catalogQuery(ctx, functionsQuery, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query functions: %w", err)
	}
	defer rows.Close()

	var functions []catalog.Function
	for rows.Next() {
		var fn catalog.Function
		var properties pgroutine.Properties
		var identityArguments string
		var settings string
		var returnsSet bool
		err := rows.Scan(
			&fn.Name,
			&fn.Parameters,
			&identityArguments,
			&fn.Returns,
			&returnsSet,
			&fn.Language,
			&fn.Security,
			&fn.Volatility,
			&fn.Body,
			&fn.Comment,
			&fn.Kind,
			&settings,
			&properties.Leakproof,
			&properties.Strict,
			&properties.Parallel,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan function: %w", err)
		}
		if fn.Kind != "procedure" {
			fn.Facets, err = pgroutine.WithObservedProperties(fn.Facets, properties)
			if err != nil {
				return nil, fmt.Errorf("function %s: %w", fn.Name, err)
			}
		}
		fn.Settings = routinesetting.Split(settings)
		if returnsSet {
			fn.Returns = routineargs.AsSet(fn.Returns)
		}

		// Same convention as tables, views and domains: blank for the
		// connection's own schema, named otherwise, so `--exclude app.fn_app`
		// has a qualified candidate to match (stokaro/ptah#933).
		fn.Schema = r.outputSchema(rows.schema)
		fn.IdentityArguments = &identityArguments
		functions = append(functions, fn)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read functions for schema %s: %w", schemaName, err)
	}
	if err := r.readSQLStandardBodies(ctx, schemaName, functions); err != nil {
		return nil, err
	}
	// A body read as stored names this database and the OIDs of its
	// relations and types where the server stores it that way; see
	// [storedbody].
	localizer := storedbody.For(r.db, r.dialect)
	for i := range functions {
		var err error
		if functions[i].Body, err = localizer.Localize(ctx, functions[i].Body); err != nil {
			return nil, fmt.Errorf("function %s: %w", functions[i].Name, err)
		}
	}

	return functions, nil
}

// readSQLStandardBodies reads the body of every SQL routine in functions whose
// pg_proc.prosrc is empty: one with a SQL-standard body, `BEGIN ATOMIC ...
// END` or `RETURN expression`, which PostgreSQL 14 and later keep parsed in
// prosqlbody instead, and pg_get_function_sqlbody prints.
//
// An empty prosrc is not proof of such a body: `CREATE FUNCTION f() RETURNS
// void LANGUAGE sql AS ”` leaves it empty on every version. The server is
// asked once, before the first body is read, whether it has
// pg_get_function_sqlbody, because a query naming a function the server lacks
// fails as a whole (42883 on PostgreSQL 13). Without it the body stays empty.
//
// A body read as the empty string reads nothing: a plan could not tell what
// the routine depends on, and a rollback would create it with an empty one.
func (r *Reader) readSQLStandardBodies(ctx context.Context, schemaName string, functions []catalog.Function) error {
	asked, available := false, false
	for i, fn := range functions {
		if fn.Body != "" || !strings.EqualFold(fn.Language, "sql") || fn.IdentityArguments == nil {
			continue
		}
		if !asked {
			asked = true
			if err := r.db.QueryRowContext(ctx,
				`SELECT to_regproc('pg_catalog.pg_get_function_sqlbody') IS NOT NULL`).Scan(&available); err != nil {
				return fmt.Errorf("failed to ask whether the server prints SQL-standard bodies: %w", err)
			}
		}
		if !available {
			return nil
		}
		var body sql.NullString
		err := r.db.QueryRowContext(ctx, `
			SELECT pg_get_function_sqlbody(p.oid)
			FROM pg_proc p
			JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = $1 AND p.proname = $2
			AND pg_get_function_identity_arguments(p.oid) = $3`,
			cmp.Or(fn.Schema, schemaName, r.schema), fn.Name, *fn.IdentityArguments).Scan(&body)
		if err != nil {
			return fmt.Errorf("failed to read the body of %s: %w", fn.Name, err)
		}
		functions[i].Body = strings.TrimSpace(body.String)
	}
	return nil
}

// rolesInScopeClauses returns the branches of the role-scoping union, one per
// reason a role counts as used by the inspected schemas. Each branch reads the
// currentCatalog column that carries the reason, so the reason a role is reported is
// always a fact about the inspected scope rather than about the server.
//
// The `scope` CTE the branches join against is defined by readRoles.
// defaultACL says whether the read may ask pg_default_acl; see
// [Reader.readRoleManagedObjects]. defaultPrivilegeGrantees is the placeholder
// list binding the names [Reader.readDefaultPrivilegeGrantees] found, and empty
// when it found none.
func (r *Reader) rolesInScopeClauses(defaultACL defaultACLAccess, defaultPrivilegeGrantees string) []string {
	clauses := r.grantRolesInScopeClauses()
	if r.caps.Has(capability.RowLevelSecurity) {
		// Named by a row-level security policy on a table in scope
		// (pg_policy.polroles), read in the same shape readRowSecurity uses.
		clauses = append(clauses, `SELECT policyrole FROM pg_policy pol
			JOIN pg_class c ON c.oid = pol.polrelid
			JOIN scope s ON s.oid = c.relnamespace
			CROSS JOIN LATERAL unnest(pol.polroles) AS policyrole
			WHERE c.relname <> `+applyLogSQLName)
	}
	if defaultACL == defaultACLReadable {
		// The role a default privilege in scope applies to
		// (pg_default_acl.defaclrole). Ptah renders the grantor -- it is FOR
		// ROLE, and it is half the identity -- so without this branch a
		// description carries an ALTER DEFAULT PRIVILEGES naming a role it
		// never defines. The object-type filter is the read's, so the two
		// agree on which rows the description can carry.
		clauses = append(clauses, `SELECT d.defaclrole FROM pg_default_acl d
			JOIN scope s ON s.oid = d.defaclnamespace
			WHERE `+pgdefaultacl.ScopedClassesSQL("d"))
		// The role a global default applies to. A global default applies in
		// every schema, so it is in scope whatever the scope is, and the
		// predicate is the global read's.
		clauses = append(clauses, `SELECT d.defaclrole FROM pg_default_acl d
			WHERE `+pgdefaultacl.GlobalSQL("d"))
	}
	if defaultPrivilegeGrantees != "" {
		// Granted a default privilege in scope (pg_default_acl.defaclacl).
		// The ACL is exploded in Go, as readDefaultPrivilegesForSchema
		// explodes it, so the branch matches the names that read found
		// rather than exploding the ACL itself.
		clauses = append(clauses, `SELECT g.oid FROM pg_roles g
			WHERE g.rolname IN (`+defaultPrivilegeGrantees+`)`)
	}
	return clauses
}

// grantRolesInScopeClauses are the branches of the role scoping that read
// object privileges. CockroachDB takes them from information_schema, for the
// reason [Reader.readCockroachGrants] gives.
//
// There is a branch for every grant read in [Reader.readGrants], because a
// grant the description carries names its grantee and its grantor, and a role
// the description names has to be one it defines. A grant read without a
// branch leaves the role that holds only that kind of grant out: the
// description then grants to a role it never creates, and applying it to a
// server without that role fails.
func (r *Reader) grantRolesInScopeClauses() []string {
	routines := r.caps.Has(capability.Functions)
	if r.dialect == platform.CockroachDB {
		clauses := cockroachRolesInScopeClauses()
		if routines {
			clauses = append(clauses, cockroachRoutineRolesInScopeClause)
		}
		return clauses
	}
	clauses := []string{
		// Holds a privilege on a relation in scope -- table, view,
		// materialized view or sequence (pg_class.relacl). The owner's own
		// entry is not a reason: a description leaves it out, as the grant
		// reads do.
		`SELECT acl.grantee AS roleoid FROM pg_class c
			JOIN scope s ON s.oid = c.relnamespace
			CROSS JOIN LATERAL aclexplode(c.relacl) acl
			WHERE acl.grantee <> c.relowner
			AND c.relname <> ` + applyLogSQLName,
		// Granted a privilege on a relation in scope (pg_class.relacl).
		`SELECT acl.grantor FROM pg_class c
			JOIN scope s ON s.oid = c.relnamespace
			CROSS JOIN LATERAL aclexplode(c.relacl) acl
			WHERE acl.grantee <> c.relowner
			AND c.relname <> ` + applyLogSQLName,
		// Owns a relation in scope and revoked a privilege on it from itself.
		ownerRevokedPrivilegeRoles(
			`pg_class c JOIN scope s ON s.oid = c.relnamespace AND c.relkind IN `+ownerPrivilegeRelationKinds+
				` AND c.relname <> `+applyLogSQLName,
			relationDefaultACL("c"), "c.relowner", "c.relacl",
		),
		// Holds a privilege on a schema in scope (pg_namespace.nspacl).
		`SELECT acl.grantee FROM scope s
			CROSS JOIN LATERAL aclexplode(s.nspacl) acl
			WHERE acl.grantee <> s.nspowner`,
		// Granted a privilege on a schema in scope (pg_namespace.nspacl).
		`SELECT acl.grantor FROM scope s
			CROSS JOIN LATERAL aclexplode(s.nspacl) acl
			WHERE acl.grantee <> s.nspowner`,
		// Owns a schema in scope and revoked a privilege on it from itself.
		ownerRevokedPrivilegeRoles("scope s", schemaDefaultACL("s"), "s.nspowner", "s.nspacl"),
		// Holds a privilege on a column of a relation in scope
		// (pg_attribute.attacl). A column grant leaves pg_class.relacl as it
		// was, so the relation branches do not see it. The filters are
		// readColumnGrantsForSchema's.
		`SELECT acl.grantee FROM pg_attribute a
			JOIN pg_class c ON c.oid = a.attrelid
			JOIN scope s ON s.oid = c.relnamespace
			CROSS JOIN LATERAL aclexplode(a.attacl) acl
			WHERE ` + columnGrantPredicate + ` AND c.relname <> ` + applyLogSQLName,
		// Granted a privilege on a column of a relation in scope
		// (pg_attribute.attacl).
		`SELECT acl.grantor FROM pg_attribute a
			JOIN pg_class c ON c.oid = a.attrelid
			JOIN scope s ON s.oid = c.relnamespace
			CROSS JOIN LATERAL aclexplode(a.attacl) acl
			WHERE ` + columnGrantPredicate + ` AND c.relname <> ` + applyLogSQLName,
	}
	if !routines {
		return clauses
	}
	return append(clauses,
		// Holds a privilege on a routine in scope (pg_proc.proacl), for the
		// routines readRoutineGrantsForSchema reports on. A routine whose ACL
		// is NULL explodes to no rows: its default EXECUTE goes to PUBLIC,
		// which is not a role, and the owner half is not reported.
		`SELECT acl.grantee FROM pg_proc p
			JOIN scope s ON s.oid = p.pronamespace
			JOIN pg_language l ON l.oid = p.prolang
			CROSS JOIN LATERAL aclexplode(p.proacl) acl
			WHERE true`+describedRoutinePredicate,
		// Granted a privilege on a routine in scope (pg_proc.proacl).
		`SELECT acl.grantor FROM pg_proc p
			JOIN scope s ON s.oid = p.pronamespace
			JOIN pg_language l ON l.oid = p.prolang
			CROSS JOIN LATERAL aclexplode(p.proacl) acl
			WHERE true`+describedRoutinePredicate,
	)
}

// readDefaultPrivilegeGrantees reads the roles a default privilege in schemas
// is granted to, for the branch of the role scoping that counts them as used.
//
// The ACL is selected whole and exploded in Go, because aclexplode answers no
// rows on CockroachDB v25.4.16 (stokaro/ptah#3802), and a branch built on it
// leaves a default privilege's grantee out of the description that names it
// there.
//
// The rows are the ones the defaclrole branches read: every schema-scoped row
// of the four object classes, and every global row the global read describes.
// PUBLIC is not a role and is left out. The names come
// back sorted and without duplicates, so the statement that binds them is the
// same for the same catalog.
func (r *Reader) readDefaultPrivilegeGrantees(ctx context.Context, schemas []string) ([]string, error) {
	query := `
		SELECT ` + pgdefaultacl.ListSQL("d") + ` AS acl
		FROM pg_default_acl d
		JOIN pg_namespace n ON n.oid = d.defaclnamespace
		WHERE n.nspname IN (` + postgresPlaceholders(len(schemas)) + `)
		AND ` + pgdefaultacl.ScopedClassesSQL("d") + `
		UNION ALL
		SELECT ` + pgdefaultacl.ListSQL("d") + ` AS acl
		FROM pg_default_acl d
		WHERE ` + pgdefaultacl.GlobalSQL("d")
	rows, err := r.db.QueryContext(ctx, query, stringsToAny(schemas)...)
	if err != nil {
		return nil, fmt.Errorf("failed to query default privilege grantees: %w", err)
	}
	defer rows.Close()

	var grantees []string
	for rows.Next() {
		var acl string
		if err := rows.Scan(&acl); err != nil {
			return nil, fmt.Errorf("failed to scan default privilege grantees: %w", err)
		}
		items, err := aclitem.ParseJSON(acl)
		if err != nil {
			return nil, fmt.Errorf("failed to read default privilege grantees: %w", err)
		}
		for _, item := range items {
			if item.Grantee != "" {
				grantees = append(grantees, item.Grantee)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read default privilege grantees: %w", err)
	}
	slices.Sort(grantees)
	return slices.Compact(grantees), nil
}

// readRoles reads the PostgreSQL roles the inspected scope actually uses.
//
// Roles are cluster-wide: pg_roles lists every role on the server, including
// roles that exist only for databases this reader was never pointed at.
// Reporting all of them describes objects the inspected schema does not
// contain, cannot be replayed (CREATE ROLE is not idempotent, and creating a
// fresh database does not clear cluster roles), and on a shared instance
// discloses every other tenant's role names. See stokaro/ptah#1267.
//
// "Uses" is defined here, deliberately, as any of:
//
//   - holding a privilege on a relation in a schema in scope, or on one of
//     those schemas -- or having granted one;
//   - being named by a row-level security policy on a table in scope;
//   - being named by a default privilege in a schema in scope, either as the
//     role whose new objects it applies to or as the role receiving it.
//
// Equivalently: a role is described exactly when some other statement in the
// same description can name it. Nothing else is reported, and a role that
// merely exists in the cluster certainly is not.
//
// Ownership is deliberately NOT a reason, and this was measured rather than
// assumed. A description writes no owner -- an owner is declared only by the
// desired schema, never by a read -- so an owner is a role the description
// creates and then never refers to. Because the connecting superuser owns every object
// it creates, treating ownership as a reason made every inspect describe the
// connecting role, and a diff between a populated database and an empty dev
// database in the same cluster then planned
// `CREATE ROLE "..." WITH LOGIN SUPERUSER ...` and failed to apply it at
// SQLSTATE 42710. An owner that a description does refer to still appears,
// through the privilege clauses: as the grantor of a grant it wrote, and as the
// role of a privilege it revoked from itself. The owner's own entry in an ACL
// is not a reason, because a description leaves it out.
//
// A role that belongs to the inspected schemas is still reported in full, on
// the native and the compatibility surface alike. What the scoping does cost
// is naming a role the inspected schemas do not use, which a description could
// do before -- enough to copy one cluster's roles into another. That capability
// is not discarded: readRolesInto restores the full read under
// [rolescope.DescribeAllEnvVar], and what the default leaves out is reported
// rather than dropped in silence.
//
// The privilege clauses read the grantor as well as the grantee because
// readGrants reports both. That makes this set a superset of every role name
// the rest of the description can mention, so the description never references
// a role it does not also define.
func (r *Reader) readRoles(ctx context.Context) ([]catalog.Role, error) {
	catalogAccess, err := r.rolePasswordCatalogAccess(ctx)
	if err != nil {
		return nil, err
	}
	return r.queryRoles(ctx, rolesUsedByScope, catalogAccess, r.defaultACLByCapability())
}

// readRolesInto performs both role reads and decides which of them the
// description carries.
//
// By default the description is the scoped read and the complement is carried
// separately, for the comparator alone. Under
// [rolescope.DescribeAllEnvVar] the description is the union -- every role Ptah
// manages on the server, which is what a read produced before
// stokaro/ptah#1267 -- and the complement is then empty because nothing is
// left out.
//
// Both reads happen either way, so the set the comparator takes existence from
// is byte-for-byte the same set under both settings. That is the property that
// makes the variable safe: turning it on changes what is described and can
// never make Ptah plan a CREATE ROLE for a role that is already there.
//
// The union is re-sorted by name rather than concatenated, so the fuller
// description is ordered exactly as the single unscoped query ordered it.
func (r *Reader) readRolesInto(ctx context.Context, schema *catalog.Database, defaultACL defaultACLAccess) error {
	// Resolved FIRST, before either query, so a malformed value is refused on
	// every role read and not only on the runs that would have widened the
	// description. A server whose scoped and unscoped reads happen to agree
	// leaves nothing out, and resolving below would let
	// PTAH_POSTGRES_INSPECT_ALL_ROLES=maybe pass in silence there --
	// the healthy half of a pipeline, and the only runs a CI environment file
	// is read on until the schema grows the role that makes the two differ.
	// See stokaro/ptah#1334.
	describeAll, err := rolescope.DescribeAll()
	if err != nil {
		return err
	}

	catalogAccess, err := r.rolePasswordCatalogAccess(ctx)
	if err != nil {
		return fmt.Errorf("failed to determine role password visibility: %w", err)
	}

	described, err := r.queryRoles(ctx, rolesUsedByScope, catalogAccess, defaultACL)
	if err != nil {
		return fmt.Errorf("failed to read roles: %w", err)
	}

	// The roles the description leaves out still exist on the server, and a
	// comparator that is not told so plans CREATE ROLE for them. Read the
	// complement so "not described" and "not present" stay different answers.
	// See stokaro/ptah#1267 and stokaro/ptah#1276.
	outOfScope, err := r.queryRoles(ctx, rolesNotUsedByScope, catalogAccess, defaultACL)
	if err != nil {
		return fmt.Errorf("failed to read roles outside the inspected scope: %w", err)
	}

	if describeAll {
		everyManagedRole := slices.Concat(described, outOfScope)
		slices.SortFunc(everyManagedRole, func(a, b catalog.Role) int {
			return strings.Compare(a.Name, b.Name)
		})
		schema.Roles = everyManagedRole
		schema.RolesOutOfScope = nil
		return nil
	}

	schema.Roles = described
	schema.RolesOutOfScope = outOfScope
	return nil
}

// readRolesOutOfScope reads the roles the server has that readRoles left out:
// the exact complement, over the same currentCatalog and the same reserved-name
// exclusions.
//
// Scoping the description (stokaro/ptah#1267) is right for describing a schema
// and says nothing about what the server has. The comparator asks a different
// question -- does this role exist -- and answering it from the description
// alone reads "out of scope" as "absent" and plans CREATE ROLE for a role that
// is already there, which the server refuses at SQLSTATE 42710. That is
// requirement 2 of stokaro/ptah#1276: "not described" and "not present" have
// to be distinguishable in what the comparator consumes.
//
// The two reads partition the roles this reader reports at all, so their union
// is every such role regardless of which scoping rule readRoles applies. A
// change to the scoping rule moves roles between the two lists and can never
// make a reported role look absent.
//
// The partition is over managed roles, not over pg_roles. queryRoles ends both
// statements with the exclusion [pgreservedrole.ExcludeSQL] renders, so the
// reserved roles and the bootstrap superuser are in neither list -- Ptah
// manages neither, in either direction. A desired schema that names one is
// refused before anything is compared or planned, through
// [pgreservedrole.ValidateDeclared] over the same definition of "reserved"
// (stokaro/ptah#1312), rather than being compared against nothing here. Do not
// restate this as "every role the server has".
//
// The escape is load-bearing for both reads at once: an unescaped underscore
// is a single-character wildcard, so it would drop pgbouncer, pgadmin and
// pgpool from the description and from this complement alike, leaving them in
// neither list and back in the CREATE ROLE failure this method prevents
// (stokaro/ptah#1291).
//
// The complement is spelled NOT EXISTS rather than NOT IN because a NOT IN
// over a subquery yielding a single NULL matches nothing at all, which would
// silently empty this list and restore the very defect it exists to prevent.
func (r *Reader) readRolesOutOfScope(ctx context.Context) ([]catalog.Role, error) {
	catalogAccess, err := r.rolePasswordCatalogAccess(ctx)
	if err != nil {
		return nil, err
	}
	return r.queryRoles(ctx, rolesNotUsedByScope, catalogAccess, r.defaultACLByCapability())
}

// Membership predicates for the role query, applied against the `used` set the
// scope branches build. They are complements of one another, and nothing else
// in the two queries differs.
const (
	rolesUsedByScope    = `EXISTS (SELECT 1 FROM used u WHERE u.roleoid = r.oid)`
	rolesNotUsedByScope = `NOT EXISTS (SELECT 1 FROM used u WHERE u.roleoid = r.oid)`
)

const roleAuthVisibilityQuery = `
	SELECT has_table_privilege(
		current_user,
		'pg_catalog.pg_authid',
		'SELECT'
	)`

type roleAuthCatalogAccess uint8

const (
	roleAuthCatalogHidden roleAuthCatalogAccess = iota
	roleAuthCatalogReadable
)

// rolePasswordCatalogAccess reports whether this session may read the protected
// role catalog. PostgreSQL's public pg_roles view masks rolpassword and cannot
// distinguish an absent password from a present one, so the reader must not
// infer a state from that view.
func (r *Reader) rolePasswordCatalogAccess(ctx context.Context) (roleAuthCatalogAccess, error) {
	// CockroachDB exposes pg_authid but masks rolpassword even when
	// has_table_privilege reports SELECT. Treating that answer as visibility
	// would turn a present password into an apparently absent one, so its role
	// reads never consult the protected-looking catalog.
	if r.dialect == platform.CockroachDB {
		return roleAuthCatalogHidden, nil
	}

	var readable bool
	if err := r.db.QueryRowContext(ctx, roleAuthVisibilityQuery).Scan(&readable); err != nil {
		return roleAuthCatalogHidden, fmt.Errorf("query role password visibility: %w", err)
	}
	if readable {
		return roleAuthCatalogReadable, nil
	}
	return roleAuthCatalogHidden, nil
}

// queryRoles reads pg_roles restricted by one of the two membership
// predicates above. The protected catalog appears in the statement only after
// rolePasswordCatalogAccess has established SELECT privilege for this session.
func (r *Reader) queryRoles(
	ctx context.Context,
	membership string,
	catalogAccess roleAuthCatalogAccess,
	defaultACL defaultACLAccess,
) ([]catalog.Role, error) {
	schemas := r.schemasToRead()
	placeholders := make([]string, 0, len(schemas))
	args := make([]any, 0, len(schemas))
	for i, schemaName := range schemas {
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
		args = append(args, schemaName)
	}
	granteePlaceholders := ""
	if defaultACL == defaultACLReadable {
		grantees, err := r.readDefaultPrivilegeGrantees(ctx, schemas)
		if err != nil {
			return nil, err
		}
		if len(grantees) > 0 {
			granteePlaceholders = postgresPlaceholdersFrom(len(args)+1, len(grantees))
			args = append(args, stringsToAny(grantees)...)
		}
	}
	authProjection := `NULL::boolean AS has_password`
	protectedJoin := ""
	if catalogAccess == roleAuthCatalogReadable {
		authProjection = `COALESCE(a.rolpassword IS NOT NULL AND a.rolpassword != '', false) AS has_password`
		protectedJoin = `LEFT JOIN pg_catalog.pg_authid a ON r.oid = a.oid`
	}

	accessProjection := "false, -1, ''"
	if r.dialect == platform.Postgres {
		accessProjection = `r.rolbypassrls, r.rolconnlimit,
 CASE WHEN r.rolvaliduntil IS NULL THEN ''
      WHEN NOT pg_catalog.isfinite(r.rolvaliduntil) THEN r.rolvaliduntil::text
      ELSE pg_catalog.to_char(r.rolvaliduntil AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END`
	}
	rolesQuery := `
		WITH scope AS (
			SELECT n.oid, n.nspacl, n.nspowner
			FROM pg_namespace n
			WHERE n.nspname IN (` + strings.Join(placeholders, ", ") + `)
		),
		used AS (
			` + strings.Join(r.rolesInScopeClauses(defaultACL, granteePlaceholders), `
			UNION
			`) + `
		)
		SELECT
			r.rolname AS role_name,
			r.rolcanlogin AS login,
			r.rolsuper AS superuser,
			r.rolcreatedb AS create_db,
			r.rolcreaterole AS create_role,
			r.rolinherit AS inherit,
			r.rolreplication AS replication,
` + accessProjection + `,
			` + authProjection + `,
			COALESCE(shobj_description(r.oid, 'pg_authid'), '') AS comment
		FROM pg_roles r
		` + protectedJoin + `
		-- Reserved system roles and the bootstrap superuser, excluded through
		-- the same definition the desired-schema refusal tests against, so the
		-- two cannot drift into disagreeing about what "reserved" means
		-- (stokaro/ptah#1312). The rendered fragment escapes the underscore,
		-- because LIKE reads a bare _ as a single-character wildcard: an
		-- unescaped 'pg_%' matches pgbouncer, pgadmin and pgpool, which are
		-- ordinary user roles (stokaro/ptah#1291).
		WHERE ` + membership + `
		AND ` + pgreservedrole.ExcludeSQL("r.rolname") + `
		ORDER BY r.rolname`

	rows, err := r.db.QueryContext(ctx, rolesQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query roles: %w", err)
	}
	defer rows.Close()

	var roles []catalog.Role
	for rows.Next() {
		var role catalog.Role
		var hasPassword sql.NullBool
		var limit int64
		err := rows.Scan(
			&role.Name,
			&role.Login,
			&role.Superuser,
			&role.CreateDB,
			&role.CreateRole,
			&role.Inherit,
			&role.Replication,
			&role.BypassRLS, &limit, &role.ValidUntil,
			&hasPassword,
			&role.Comment,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan role: %w", err)
		}

		if limit != -1 {
			role.ConnectionLimit = &limit
		}
		if role.ValidUntil != "" {
			role.ValidUntil, err = pgroleaccess.Expiration(role.ValidUntil)
			if err != nil {
				return nil, fmt.Errorf("read role %q: %w", role.Name, err)
			}
		}
		switch {
		case !hasPassword.Valid:
			role.PasswordState = catalog.RolePasswordUnknown
		case hasPassword.Bool:
			role.PasswordState = catalog.RolePasswordPresent
		default:
			role.PasswordState = catalog.RolePasswordAbsent
		}

		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read roles: %w", err)
	}

	return roles, nil
}

// ownerKinds maps pg_class.relkind onto the vocabulary the rest of Ptah uses.
// A relkind with no entry is not reported: an index or a TOAST table has an
// owner in the currentCatalog and is not an object an operator reasons about owning.
var ownerKinds = map[string]string{
	"r": "table",
	"p": "table",
	"v": "view",
	"m": "materialized view",
	"S": "sequence",
}

// readObjectOwners reads who owns each object in the inspected schemas.
//
// It is scoped the way the object reads are, not the way the role read is: an
// owner is a property OF an object, so the answer is about the objects this
// description covers. The schemas themselves are included, because a schema is
// an object somebody owns and the one whose ownership decides who may create
// in it.
//
// Ownership is an observation and never a declaration. A comparison reads a
// view's or a materialized view's owner here only where the desired schema
// declares one, and the note above readRoles records what happened the last
// time ownership leaked into the description: every inspect described the
// connecting superuser, and a diff then planned CREATE ROLE for it
// (stokaro/ptah#1950).
func (r *Reader) readObjectOwners(ctx context.Context) ([]catalog.ObjectOwner, error) {
	schemas := r.schemasToRead()
	placeholders := make([]string, 0, len(schemas))
	args := make([]any, 0, len(schemas))
	for i, schemaName := range schemas {
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
		args = append(args, schemaName)
	}
	list := strings.Join(placeholders, ", ")

	query := `
		SELECT c.relkind::text AS kind, n.nspname AS schema_name, c.relname AS object_name,
		       owner.rolname AS owner_name, owner.rolcanlogin AS owner_can_login
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_roles owner ON owner.oid = c.relowner
		WHERE n.nspname IN (` + list + `)
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
		  AND c.relname <> ` + applyLogSQLName + `
		UNION ALL
		SELECT 'schema' AS kind, '' AS schema_name, n.nspname AS object_name,
		       owner.rolname AS owner_name, owner.rolcanlogin AS owner_can_login
		FROM pg_namespace n
		JOIN pg_roles owner ON owner.oid = n.nspowner
		WHERE n.nspname IN (` + list + `)
		ORDER BY kind, schema_name, object_name`

	// The two halves of the UNION reuse $1..$n rather than continuing the
	// numbering, so the arguments are passed once: a placeholder that appears
	// twice is still one parameter, and passing them twice answers
	// `expected 1 arguments, got 2`.
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query object owners: %w", err)
	}
	defer rows.Close()

	owners := make([]catalog.ObjectOwner, 0)
	for rows.Next() {
		var kind, schemaName, name, owner string
		var canLogin bool
		if err := rows.Scan(&kind, &schemaName, &name, &owner, &canLogin); err != nil {
			return nil, fmt.Errorf("failed to scan object owner: %w", err)
		}
		resolved := kind
		if mapped, ok := ownerKinds[kind]; ok {
			resolved = mapped
		}
		owners = append(owners, catalog.ObjectOwner{
			Kind: resolved, Schema: schemaName, Name: name, Owner: owner, OwnerCanLogin: new(canLogin),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read object owners: %w", err)
	}
	return owners, nil
}

type grantOwnerTarget struct {
	kind, schema, name, arguments string
}

// attachGrantObjectOwners gives the planner the owner of each observed grant.
// Routine owner observation rows already carry that fact, including when the
// owner revoked its own EXECUTE. Relation and schema owners come from the
// catalog's object ownership read.
func (r *Reader) attachGrantObjectOwners(schema *catalog.Database) {
	owners := make(map[grantOwnerTarget]string, len(schema.ObjectOwners)+len(schema.Grants))
	for _, owner := range schema.ObjectOwners {
		kind := "TABLE"
		switch owner.Kind {
		case "schema":
			kind = "SCHEMA"
		case "sequence":
			kind = "SEQUENCE"
		case "table", "view", "materialized view":
		default:
			continue
		}
		key := grantOwnerTarget{kind: kind, schema: r.outputSchema(owner.Schema), name: owner.Name}
		owners[key] = owner.Owner
	}
	for _, grant := range schema.Grants {
		if grant.Implicit && grant.Role != "PUBLIC" && (grant.ObjectType == "FUNCTION" || grant.ObjectType == "PROCEDURE") {
			key := grantOwnerTarget{kind: grant.ObjectType, schema: grant.Schema, name: grant.ObjectName, arguments: grant.Arguments}
			owners[key] = grant.Role
		}
	}
	for i := range schema.Grants {
		grant := &schema.Grants[i]
		key := grantOwnerTarget{kind: grant.ObjectType, schema: grant.Schema, name: grant.ObjectName, arguments: grant.Arguments}
		grant.ObjectOwner = owners[key]
	}
}

// readRoleMemberships reads the role-in-role edges between the roles Ptah
// manages.
//
// It is NOT scoped the way readRoles is. A membership is a property of the
// cluster's role graph rather than of a schema, and the question it answers --
// which roles reach which privileges through which other roles -- is wrong if
// the answer stops at the schemas this read happened to name. A membership
// whose other end is out of the described scope is exactly the edge an analysis
// needs to see. A saved plan's source fingerprint needs the same whole graph,
// because the chain from a role it depends on can run through roles the read
// does not describe; [ptah.run/internal/rolegraph.ForPlan] follows that chain and
// leaves out what it does not reach.
//
// Both ends exclude the reserved system roles, through the same
// [pgreservedrole.ExcludeSQL] the role read uses, so the two lists cannot come to
// disagree about what "reserved" means (stokaro/ptah#1950).
func (r *Reader) readRoleMemberships(ctx context.Context) ([]catalog.RoleMembership, error) {
	options := `NULL::boolean AS inherit_option, NULL::boolean AS set_option`
	if r.dialect == platform.Postgres {
		// PostgreSQL 16 adds these keys. Reading the row as JSON gives NULL
		// for either key on older servers without a version-dependent query.
		options = `(to_jsonb(m)->>'inherit_option')::boolean, (to_jsonb(m)->>'set_option')::boolean`
	}
	query := `
		SELECT
			role.rolname AS role_name,
			member.rolname AS member_name,
			m.admin_option,
			` + options + `
		FROM pg_auth_members m
		JOIN pg_roles role ON role.oid = m.roleid
		JOIN pg_roles member ON member.oid = m.member
		WHERE ` + pgreservedrole.ExcludeSQL("role.rolname") + `
		AND ` + pgreservedrole.ExcludeSQL("member.rolname") + `
		ORDER BY role.rolname, member.rolname`

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query role memberships: %w", err)
	}
	defer rows.Close()

	memberships := make([]catalog.RoleMembership, 0)
	for rows.Next() {
		var membership catalog.RoleMembership
		var inheritOption, setOption sql.NullBool
		if err := rows.Scan(&membership.Role, &membership.Member, &membership.AdminOption, &inheritOption, &setOption); err != nil {
			return nil, fmt.Errorf("failed to scan role membership: %w", err)
		}
		if inheritOption.Valid {
			membership.InheritOption = new(inheritOption.Bool)
		}
		if setOption.Valid {
			membership.SetOption = new(setOption.Bool)
		}
		memberships = append(memberships, membership)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read role memberships: %w", err)
	}
	return memberships, nil
}

// readWideAccessInto records the access to every relation that no grant
// states. Only PostgreSQL has the predefined roles [Reader.readWideAccess]
// reads. CockroachDB's admin role and YugabyteDB's yb_superuser give access
// the same way, and nothing here reads them, so on those dialects the access
// stays unestablished and the security analysis reports the reach rules
// skipped.
func (r *Reader) readWideAccessInto(ctx context.Context, schema *catalog.Database) error {
	if r.dialect != platform.Postgres {
		return nil
	}
	wide, err := r.readWideAccess(ctx)
	if err != nil {
		return fmt.Errorf("failed to read membership in the roles that read or write all data: %w", err)
	}
	schema.WideAccess = wide
	return nil
}

// readWideAccess reads the members of pg_read_all_data and pg_write_all_data,
// the PostgreSQL 14 roles that read or change every relation with no grant on
// any of them. The role read leaves both out, because Ptah manages no reserved
// role, so without this a member of either reaches the whole database while
// the grants say it reaches nothing.
//
// A membership with neither the inherit nor the set option, which PostgreSQL
// 16 can state, gives the member no access and is not reported, and one with
// only the set option is marked as access the member has after SET ROLE. A
// server without the roles returns no rows.
func (r *Reader) readWideAccess(ctx context.Context) ([]catalog.WideAccess, error) {
	query := `
		SELECT role.rolname, member.rolname,
		(to_jsonb(m)->>'inherit_option')::boolean, (to_jsonb(m)->>'set_option')::boolean
		FROM pg_auth_members m
		JOIN pg_roles role ON role.oid = m.roleid
		JOIN pg_roles member ON member.oid = m.member
		WHERE role.rolname IN ('pg_read_all_data', 'pg_write_all_data')
		AND ` + pgreservedrole.ExcludeSQL("member.rolname") + `
		ORDER BY member.rolname, role.rolname`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	access := make([]catalog.WideAccess, 0)
	for rows.Next() {
		var role, member string
		var inheritOption, setOption sql.NullBool
		if err := rows.Scan(&role, &member, &inheritOption, &setOption); err != nil {
			return nil, err
		}
		if inheritOption.Valid && !inheritOption.Bool && setOption.Valid && !setOption.Bool {
			continue
		}
		access = append(access, catalog.WideAccess{
			Role: member, Read: role == "pg_read_all_data", Write: role == "pg_write_all_data", Source: role,
			SwitchOnly: inheritOption.Valid && !inheritOption.Bool,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return access, nil
}

func (r *Reader) readGrants(ctx context.Context) ([]catalog.Grant, error) {
	if r.dialect == platform.CockroachDB {
		return r.readCockroachGrants(ctx)
	}
	var grants []catalog.Grant
	for _, schemaName := range r.catalogScopes() {
		tableGrants, err := r.readTableGrantsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		grants = append(grants, tableGrants...)

		columnGrants, err := r.readColumnGrantsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		grants = append(grants, columnGrants...)

		schemaGrants, err := r.readSchemaGrantsForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		grants = append(grants, schemaGrants...)

		ownerPrivileges, err := r.readOwnerPrivilegesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		grants = append(grants, ownerPrivileges...)

		if r.caps.Has(capability.Sequences) {
			sequenceGrants, err := r.readSequenceGrantsForSchema(ctx, schemaName)
			if err != nil {
				return nil, err
			}
			grants = append(grants, sequenceGrants...)
		}

		if r.caps.Has(capability.Functions) {
			routineGrants, err := r.readRoutineGrantsForSchema(ctx, schemaName)
			if err != nil {
				return nil, err
			}
			grants = append(grants, routineGrants...)
		}
	}
	r.orderGrants(grants)
	return grants, nil
}

// readRoutineGrantsForSchema reads the privileges on the routines
// [describedRoutinePredicate] describes, one row per privilege plus an owner
// observation row for each routine.
//
// A routine whose pg_proc.proacl is NULL holds its default ACL, which nobody
// wrote: measured on PostgreSQL 18, a new function is executable by PUBLIC and
// by its owner, and the first GRANT or REVOKE on it materializes the ACL, so
// `REVOKE ALL ... FROM PUBLIC` leaves `{owner=X/owner}`. CockroachDB 26.3
// answers the same way: proacl is NULL on a new function, SHOW GRANTS lists
// public EXECUTE, and the first REVOKE writes the ACL. An implicit owner row
// records that grants for the routine were read, even when the owner revoked
// EXECUTE from itself: its privilege is empty then. An excluded grant
// collection has no such row, and a rollback must not infer a PUBLIC revoke.
// The PUBLIC half of a default ACL is also reported as an implicit grant.
//
// The argument types come from pg_get_function_identity_arguments, which the
// routine read already asks for, so the two reads name a routine the same way.
func (r *Reader) readRoutineGrantsForSchema(ctx context.Context, schemaName string) ([]catalog.Grant, error) {
	query := `
		SELECT
			p.proname,
			pg_get_function_identity_arguments(p.oid),
			CASE p.prokind WHEN 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END,
			p.proacl IS NULL,
			COALESCE(grantee.rolname, 'PUBLIC'),
			COALESCE(acl.privilege_type, ''),
			COALESCE(acl.is_grantable, false),
			COALESCE(grantor.rolname, ''),
			false
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		JOIN pg_language l ON l.oid = p.prolang
		LEFT JOIN LATERAL aclexplode(p.proacl) acl ON true
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		LEFT JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE n.nspname = $1` + describedRoutinePredicate + `
		-- An ACL emptied by revoking everything explodes to no rows, and the
		-- LEFT JOIN would still yield one with no privilege in it.
		AND (p.proacl IS NULL OR acl.grantee IS NOT NULL)
		-- The same roles the table grant read leaves out.
		AND (acl.grantee IS NULL OR acl.grantee <> p.proowner)
		UNION ALL
		SELECT
			p.proname,
			pg_get_function_identity_arguments(p.oid),
			CASE p.prokind WHEN 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END,
			false,
			pg_get_userbyid(p.proowner),
			CASE WHEN p.proacl IS NULL OR EXISTS (
				SELECT 1 FROM aclexplode(p.proacl) owner_acl
				WHERE owner_acl.grantee = p.proowner AND owner_acl.privilege_type = 'EXECUTE'
			) THEN 'EXECUTE' ELSE '' END,
			false,
			'',
			true
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		JOIN pg_language l ON l.oid = p.prolang
		WHERE n.nspname = $1` + describedRoutinePredicate + `
		ORDER BY 1, 2, 5, 6`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query routine grants for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	for rows.Next() {
		var grant catalog.Grant
		var defaultACL, owner bool
		if err := rows.Scan(
			&grant.ObjectName, &grant.Arguments, &grant.ObjectType, &defaultACL,
			&grant.Role, &grant.Privilege, &grant.WithOption, &grant.GrantedBy, &owner,
		); err != nil {
			return nil, fmt.Errorf("failed to scan routine grant for schema %s: %w", schemaName, err)
		}
		if defaultACL {
			grant.Role, grant.Privilege, grant.WithOption, grant.GrantedBy = "PUBLIC", "EXECUTE", false, ""
			grant.Implicit = true
		}
		if owner {
			grant.Implicit = true
			if grant.Privilege == "" {
				grant.Privilege = "EXECUTE"
				grant.IsPartialRevoke = true
			}
		}
		grant.Schema = r.outputSchema(rows.schema)
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read routine grants for schema %s: %w", schemaName, err)
	}
	return grants, nil
}

// columnGrantPredicate says which rows of pg_attribute carry a column grant
// this reader describes, joined to pg_class as c and pg_attribute as a: the
// live columns of the relation kinds a column privilege applies to.
//
// It is one predicate for the column grant read and the role scoping, for the
// reason [describedRoutinePredicate] gives: a role the read reports a grant to
// has to be a role the description defines.
const columnGrantPredicate = `c.relkind IN ('r', 'v', 'f', 'p', 'm')
		AND a.attnum > 0
		AND NOT a.attisdropped
		AND a.attacl IS NOT NULL`

// readColumnGrantsForSchema reads the privileges granted on columns, one row
// per privilege and column, from pg_attribute.attacl.
//
// information_schema.column_privileges is not read: measured on PostgreSQL 18,
// it also reports a row per column for a table-level GRANT SELECT, and those
// rows would read as column grants nobody wrote. attacl holds only what was
// granted on the column itself; a REVOKE of the table privilege empties it too.
// So an owner's row here is a statement somebody wrote, and it stays, unlike the
// owner's entry in the table's ACL. The relation kinds are the ones a column
// privilege applies to.
func (r *Reader) readColumnGrantsForSchema(ctx context.Context, schemaName string) ([]catalog.Grant, error) {
	query := `
		SELECT
			COALESCE(grantee.rolname, 'PUBLIC'),
			acl.privilege_type,
			c.relname,
			a.attname,
			acl.is_grantable,
			COALESCE(grantor.rolname, '')
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		CROSS JOIN LATERAL aclexplode(a.attacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		LEFT JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE n.nspname = $1
		AND ` + columnGrantPredicate + `
		AND c.relname <> ` + applyLogSQLName + `
		ORDER BY c.relname, a.attname, 1, 2`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query column grants for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	for rows.Next() {
		grant := catalog.Grant{ObjectType: "TABLE"}
		if err := rows.Scan(
			&grant.Role, &grant.Privilege, &grant.ObjectName, &grant.Column, &grant.WithOption, &grant.GrantedBy,
		); err != nil {
			return nil, fmt.Errorf("failed to scan column grant for schema %s: %w", schemaName, err)
		}
		grant.Schema = r.outputSchema(rows.schema)
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read column grants for schema %s: %w", schemaName, err)
	}
	return grants, nil
}

func (r *Reader) readTableGrantsForSchema(ctx context.Context, schemaName string) ([]catalog.Grant, error) {
	query := `
		SELECT
			grantee,
			privilege_type,
			table_schema,
			table_name,
			is_grantable = 'YES' AS with_option,
			COALESCE(grantor, '') AS grantor
		FROM (` + pgcatalogview.TableGrants + `) g
		WHERE table_schema = $1
		AND table_name <> ` + applyLogSQLName + `
		-- Not the owner's own entry. The source reports it whether or not
		-- pg_class.relacl is null, and the first GRANT on a relation writes it
		-- out. Describing it as a GRANT describes something no one wrote, and
		-- CREATE TABLE establishes it for the new owner on replay anyway. It
		-- also makes the description name a role it does not define
		-- (stokaro/ptah#1267), and the pinned Atlas community binary refuses
		-- such a document. readOwnerPrivilegesForSchema reports it instead.
		AND EXISTS (
			SELECT 1 FROM pg_namespace n
			JOIN pg_class c ON ` + relationByName("c", "n.oid", "g.table_name") + `
			WHERE n.nspname = g.table_schema
			AND g.grantee <> pg_get_userbyid(c.relowner)
		)
		UNION ALL
		-- MAINTAIN, which PostgreSQL 17 added, is left out of
		-- information_schema.table_privileges and of the source above: measured
		-- on PostgreSQL 18, GRANT ALL writes arwdDxtm to relacl and
		-- role_table_grants reports seven rows. Without this branch a declared
		-- MAINTAIN is never seen held and is granted again on every run. The
		-- rows are read from the ACL for the relation kinds the source covers.
		SELECT
			COALESCE(grantee.rolname, 'PUBLIC'),
			acl.privilege_type,
			n.nspname,
			c.relname,
			acl.is_grantable,
			grantor.rolname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		CROSS JOIN LATERAL aclexplode(c.relacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE n.nspname = $1
		AND c.relkind IN ('r', 'v', 'f', 'p')
		AND c.relname <> ` + applyLogSQLName + `
		AND acl.privilege_type = 'MAINTAIN'
		AND acl.grantee <> c.relowner
		UNION ALL
		-- A materialized view's privileges, every one of them, because the
		-- relation kinds above are the SQL-standard ones. A plan that drops
		-- the view and creates it again gives back the privileges read here.
		SELECT
			COALESCE(grantee.rolname, 'PUBLIC'),
			acl.privilege_type,
			n.nspname,
			c.relname,
			acl.is_grantable,
			grantor.rolname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		CROSS JOIN LATERAL aclexplode(c.relacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE n.nspname = $1
		AND c.relkind = 'm'
		AND c.relname <> ` + applyLogSQLName + `
		AND acl.grantee <> c.relowner
		ORDER BY 3, 4, 1, 2`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query table grants for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	for rows.Next() {
		grant := catalog.Grant{ObjectType: "TABLE"}
		if err := rows.Scan(&grant.Role, &grant.Privilege, &grant.Schema, &grant.ObjectName, &grant.WithOption, &grant.GrantedBy); err != nil {
			return nil, fmt.Errorf("failed to scan table grant for schema %s: %w", schemaName, err)
		}
		grant.Schema = r.outputSchema(grant.Schema)
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read table grants for schema %s: %w", schemaName, err)
	}
	return grants, nil
}

func (r *Reader) readSchemaGrantsForSchema(ctx context.Context, schemaName string) ([]catalog.Grant, error) {
	const query = `
		SELECT
			COALESCE(grantee.rolname, 'PUBLIC') AS grantee,
			acl.privilege_type,
			n.nspname AS schema_name,
			acl.is_grantable AS with_option,
			grantor.rolname AS grantor
		FROM pg_namespace n
		CROSS JOIN LATERAL aclexplode(n.nspacl) acl
		LEFT JOIN pg_roles grantee ON grantee.oid = acl.grantee
		JOIN pg_roles grantor ON grantor.oid = acl.grantor
		WHERE n.nspname = $1
		-- Not the owner's own entry. PostgreSQL creates public owned by
		-- pg_database_owner, with that role's own rights in nspacl, so a read
		-- that keeps them describes a grant on every stock database, and the
		-- strict compatibility surface refuses every one. Another schema's
		-- grant to the role is declared, and it stays.
		AND acl.grantee <> n.nspowner
		ORDER BY n.nspname, COALESCE(grantee.rolname, 'PUBLIC'), acl.privilege_type`

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query schema grants for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	for rows.Next() {
		grant := catalog.Grant{ObjectType: "SCHEMA"}
		if err := rows.Scan(&grant.Role, &grant.Privilege, &grant.ObjectName, &grant.WithOption, &grant.GrantedBy); err != nil {
			return nil, fmt.Errorf("failed to scan schema grant for schema %s: %w", schemaName, err)
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read schema grants for schema %s: %w", schemaName, err)
	}
	return grants, nil
}

// readDefaultPrivileges reads what ALTER DEFAULT PRIVILEGES established for the
// schemas under this read, one row per granted privilege.
//
// The gate is the caller's: pg_default_acl is a relation a server either has or
// does not, and asking a server without it costs the whole read.
func (r *Reader) readDefaultPrivileges(ctx context.Context) ([]defaultPrivilegeRow, error) {
	var privileges []defaultPrivilegeRow
	for _, schemaName := range r.catalogScopes() {
		schemaPrivileges, err := r.readDefaultPrivilegesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		privileges = append(privileges, schemaPrivileges...)
	}
	return privileges, nil
}

// readDefaultPrivilegesForSchema reads one schema's pg_default_acl entries.
//
// The grain is one privilege per row: the catalog stores a merged ACL per
// (defaclrole, defaclnamespace, defaclobjtype), and grantability is recorded
// per privilege inside it. Folding the rows back into a declaration is the
// desired side's job, and a read that collapsed them here would have to pick
// one grantability for the whole identity and compare a guess against the
// catalog forever.
//
// The ACL is selected whole, through [pgdefaultacl.ListSQL], and exploded here rather
// than by aclexplode, which answers no rows on CockroachDB v25.4.16: a read
// built on it finds no default privilege there, so a declared one is planned
// again on every run (stokaro/ptah#3802).
//
// The join to pg_namespace is an inner join deliberately: it drops the global
// entries, which pg_default_acl records with defaclnamespace 0 and which apply
// in every schema of the database. Their ACL is a different kind of value: a
// global row holds the whole ACL, the built-in defaults included, where a
// schema-scoped row holds only what was added. REVOKE EXECUTE ON FUNCTIONS FROM
// PUBLIC stores {owner=X/owner}, measured on PostgreSQL 18.6, so exploding it
// as grants would describe the owner's implicit right and lose the revoke.
// [Reader.readGlobalDefaultPrivileges] reads them instead, as their difference
// from the built-in default. CockroachDB's FOR ALL ROLES, recorded with
// defaclrole 0, is left out as well, because a declaration's grantor is a
// role, and role 0 has only the name `unknown (OID=0)`; the complement of
// [pgdefaultacl.UndescribedSQL] leaves it out, and
// [Reader.readUndescribedDefaultPrivileges] lists it for the read surfaces to
// report. The object-type filter keeps the four classes IN SCHEMA can name,
// and its CASE is what turns the catalog's one-character codes into the
// keywords a statement writes.
//
// Every row carries its schema, the connected one included, unlike the other
// reads here. A table in the connected schema is spelled unqualified, but a
// default privilege has no unqualified spelling: its schema is the IN SCHEMA
// clause, and the statement without that clause is the global default above.
// Blanked, the schema reaches the renderer as no schema, which it refuses for
// the whole description, and the comparator as a schema no declaration names,
// so a declared default privilege is planned again on every run
// (stokaro/ptah#3732).
//
// The grantee carries the reserved-name exclusion the other grant reads carry;
// see [explodeDefaultPrivileges].
func (r *Reader) readDefaultPrivilegesForSchema(
	ctx context.Context,
	schemaName string,
) ([]defaultPrivilegeRow, error) {
	query := `
		SELECT
			pg_get_userbyid(d.defaclrole) AS grantor,
			n.nspname AS schema_name,
			` + pgdefaultacl.ObjectTypeSQL("d") + ` AS object_type,
			` + pgdefaultacl.ListSQL("d") + ` AS acl
		FROM pg_default_acl d
		JOIN pg_namespace n ON n.oid = d.defaclnamespace
		WHERE n.nspname = $1
		AND NOT ` + pgdefaultacl.UndescribedSQL("d") + `
		AND ` + pgdefaultacl.ScopedClassesSQL("d")

	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query default privileges for schema %s: %w", schemaName, err)
	}
	defer rows.Close()

	var privileges []defaultPrivilegeRow
	for rows.Next() {
		// The schema is scanned as pg_namespace names it and never passed
		// through outputSchema, which blanks the connected schema. See
		// [defaultPrivilegeRow] for why this family is the exception.
		var identity defaultPrivilegeRow
		var acl string
		if err := rows.Scan(&identity.Grantor, &identity.Schema, &identity.ObjectType, &acl); err != nil {
			return nil, fmt.Errorf("failed to scan default privilege for schema %s: %w", schemaName, err)
		}
		items, err := aclitem.ParseJSON(acl)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to read the default privileges %s set on %s in schema %s: %w",
				identity.Grantor, identity.ObjectType, schemaName, err,
			)
		}
		privileges = append(privileges, explodeDefaultPrivileges(identity, items)...)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read default privileges for schema %s: %w", schemaName, err)
	}
	slices.SortFunc(privileges, compareDefaultPrivileges)
	if schemaName == "" {
		positions := make(map[string]int, len(r.schemas))
		for i, name := range r.schemas {
			positions[name] = i
		}
		slices.SortStableFunc(privileges, func(a, b defaultPrivilegeRow) int { return cmp.Compare(positions[a.Schema], positions[b.Schema]) })
	}
	return privileges, nil
}

// explodeDefaultPrivileges turns one pg_default_acl row into one entry per
// granted privilege, which is the grain aclexplode answers. identity carries
// the row's grantor, schema and object type.
//
// The description leaves the entries of a reserved grantee out; see
// [describedDefaults].
func explodeDefaultPrivileges(identity defaultPrivilegeRow, items []aclitem.Item) []defaultPrivilegeRow {
	var privileges []defaultPrivilegeRow
	for _, item := range items {
		grantee := pgdefaultacl.GranteeName(item)
		for _, privilege := range item.Privileges {
			entry := identity
			entry.Grantee = grantee
			entry.Privilege = privilege.Name
			entry.WithOption = privilege.Grantable
			privileges = append(privileges, entry)
		}
	}
	return privileges
}

// compareDefaultPrivileges orders default privileges by schema, grantor,
// object type, grantee and privilege, byte by byte. The order is Ptah's rather
// than the server's, so two descriptions of one catalog do not differ by row
// order, whatever collation or ACL order the server has.
func compareDefaultPrivileges(a, b defaultPrivilegeRow) int {
	return cmp.Or(
		strings.Compare(a.Schema, b.Schema),
		strings.Compare(a.Grantor, b.Grantor),
		strings.Compare(a.ObjectType, b.ObjectType),
		strings.Compare(a.Grantee, b.Grantee),
		compareRevoked(a.Revoked, b.Revoked),
		strings.Compare(a.Privilege, b.Privilege),
	)
}

// compareRevoked orders a grant before a revoke.
func compareRevoked(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	default:
		return 1
	}
}

// readAllViews reads views from whichever currentCatalog the server has. A view is not
// an object kind a preset rules out -- every dialect this reader serves has
// views -- so the choice is which currentCatalog can answer, not whether to ask.
func (r *Reader) readAllViews(ctx context.Context) ([]catalog.View, error) {
	if r.caps.Has(capability.PostgresCatalogFunctions) {
		return r.readViews(ctx)
	}
	var views []catalog.View
	for _, schemaName := range r.schemasToRead() {
		schemaViews, err := r.readInformationSchemaViews(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		views = append(views, schemaViews...)
	}
	return views, nil
}

// defaultACLAccess says whether a read may ask pg_default_acl.
type defaultACLAccess int

const (
	// defaultACLUnread leaves the relation alone: the server has none, or it
	// refused to produce it.
	defaultACLUnread defaultACLAccess = iota
	// defaultACLReadable reads it.
	defaultACLReadable
)

// defaultACLByCapability is what the preset alone says: readable where the
// catalog has pg_default_acl. [Reader.readRoleManagedObjects] then asks the
// server whether it produces the relation.
func (r *Reader) defaultACLByCapability() defaultACLAccess {
	if r.caps.Has(capability.CatalogDefaultPrivileges) {
		return defaultACLReadable
	}
	return defaultACLUnread
}

// readRoleManagedObjects reads what a server's role model carries: the roles
// themselves, the grants on objects, the memberships between roles, who owns
// each object, and the defaults a role's new objects get.
//
// It sits beside readCapabilityGatedObjects for the same reason: the reads are
// one idea -- ask only for what this server can have -- and inline they push
// ReadSchemaContext past the nesting limit, which is what the limit is for.
//
// The default privileges answer a second gate inside the first. RoleManagement
// says the server models roles and object privileges, and each engine satisfies
// it in its own vocabulary; CatalogDefaultPrivileges says something narrower --
// this server has pg_default_acl. A missing relation is a parse failure, so a
// server that manages roles without that catalog would lose the whole
// description rather than this one family.
//
// A server that has the relation can still refuse to produce it. CockroachDB
// v26.2.7 refuses every read of pg_default_acl once a default privilege names a
// role that needs quoting, and failing the read over that would stop `ptah db
// read`, `schema compare` and everything else at the role read
// (stokaro/ptah#3816). So the relation is read once before anything asks for
// it, and a refusal is recorded as unknown owner coverage:
// the description carries no default privilege, the role scoping leaves out
// the reasons it would have read there, and the comparator withholds what it
// cannot confirm instead of reading the silence as absence.
func (r *Reader) readRoleManagedObjects(ctx context.Context, schema *catalog.Database) error {
	if !r.caps.Has(capability.RoleManagement) {
		return recordDefaultPrivilegeCoverage(schema, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the target does not expose role management"}, nil)
	}

	defaultACL := r.defaultACLByCapability()
	if defaultACL == defaultACLUnread {
		if err := recordDefaultPrivilegeCoverage(schema, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the target does not expose pg_default_acl"}, nil); err != nil {
			return err
		}
	}
	if defaultACL == defaultACLReadable {
		readable, err := pgdefaultacl.Readable(ctx, r.db)
		if err != nil {
			return fmt.Errorf("failed to read default privileges: %w", err)
		}
		if !readable {
			defaultACL = defaultACLUnread
			if err := recordDefaultPrivilegeCoverage(schema, schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "the server refused to read pg_default_acl"}, nil); err != nil {
				return err
			}
		}
	}

	if err := r.readRolesInto(ctx, schema, defaultACL); err != nil {
		return err
	}
	if err := r.readRoleSettings(ctx, schema); err != nil {
		return err
	}

	grants, err := r.readGrants(ctx)
	if err != nil {
		return fmt.Errorf("failed to read grants: %w", err)
	}
	schema.Grants = grants

	memberships, err := r.readRoleMemberships(ctx)
	if err != nil {
		return fmt.Errorf("failed to read role memberships: %w", err)
	}
	schema.RoleMemberships = memberships

	if err := r.readWideAccessInto(ctx, schema); err != nil {
		return err
	}

	if err := r.readConnectedRole(ctx, schema); err != nil {
		return err
	}

	owners, err := r.readObjectOwners(ctx)
	if err != nil {
		return fmt.Errorf("failed to read object owners: %w", err)
	}
	schema.ObjectOwners = owners
	r.attachGrantObjectOwners(schema)

	if defaultACL != defaultACLReadable {
		return nil
	}
	defaultPrivileges, err := r.readDefaultPrivileges(ctx)
	if err != nil {
		return fmt.Errorf("failed to read default privileges: %w", err)
	}
	global, ownerUndescribed, err := r.readGlobalDefaultPrivileges(ctx)
	if err != nil {
		return fmt.Errorf("failed to read global default privileges: %w", err)
	}

	undescribed, err := r.readUndescribedDefaultPrivileges(ctx)
	if err != nil {
		return fmt.Errorf("failed to read undescribed default privileges: %w", err)
	}
	defaults := slices.Concat(global, defaultPrivileges)
	schema.CreationPrivileges = creationPrivileges(schema.ConnectedRole, defaults)
	return r.recordDefaultPrivilegeObjects(schema, defaults, slices.Concat(undescribed, ownerUndescribed))
}

// readConnectedRole reads the role of the connection and what it may do for
// others. The superuser bit decides whether a REVOKE runs as the object's owner.
func (r *Reader) readConnectedRole(ctx context.Context, schema *catalog.Database) error {
	if err := r.db.QueryRowContext(ctx, `SELECT rolname, rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(
		&schema.ConnectedRole, &schema.ConnectedRoleSuperuser,
	); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to read the connected role: %w", err)
	}
	var err error
	schema.RolesNotInherited, err = r.readRolesNotInherited(ctx)
	return err
}

// readRolesNotInherited reads the roles the connection's role is a member of
// without their rights; see [catalog.Database.RolesNotInherited].
func (r *Reader) readRolesNotInherited(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT rolname FROM pg_catalog.pg_roles
		WHERE pg_has_role(current_user, oid, 'MEMBER') AND NOT pg_has_role(current_user, oid, 'USAGE')
		ORDER BY rolname`)
	if err != nil {
		return nil, fmt.Errorf("failed to read the roles the connection does not inherit: %w", err)
	}
	defer rows.Close()
	var roles []string
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, fmt.Errorf("failed to read the roles the connection does not inherit: %w", err)
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the roles the connection does not inherit: %w", err)
	}
	return roles, nil
}

// readGlobalDefaultPrivileges reads what ALTER DEFAULT PRIVILEGES established
// without IN SCHEMA, as the difference from the built-in default: one entry per
// privilege a global row adds, and one with Revoked set per privilege of the
// built-in default it takes away. See [defaultPrivilegeRow] and
// [pgdefaultacl.GlobalDeltas].
//
// The rows are read whatever schemas the read covers. They apply in every
// schema of the database, so a read scoped to one schema is about them too, as
// it is about a role.
//
// PostgreSQL and YugabyteDB answer the built-in default with acldefault. On
// CockroachDB the owner and PUBLIC cannot be read out of pg_default_acl, so
// SHOW DEFAULT PRIVILEGES names what each role holds; the owner's part of a
// class it cannot be named for is returned as the second value, for the read
// surfaces to report.
func (r *Reader) readGlobalDefaultPrivileges(
	ctx context.Context,
) ([]defaultPrivilegeRow, []defaultPrivilegeLimit, error) {
	if r.dialect == platform.CockroachDB {
		return r.readCockroachGlobalDefaultPrivileges(ctx)
	}
	query := `
		SELECT
			pg_get_userbyid(d.defaclrole) AS grantor,
			` + pgdefaultacl.ObjectTypeSQL("d") + ` AS object_type,
			` + pgdefaultacl.ListSQL("d") + ` AS acl,
			` + pgdefaultacl.BuiltinListSQL("d") + ` AS builtin
		FROM pg_default_acl d
		WHERE ` + pgdefaultacl.GlobalSQL("d")
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query global default privileges: %w", err)
	}
	defer rows.Close()

	var privileges []defaultPrivilegeRow
	for rows.Next() {
		var identity defaultPrivilegeRow
		var acl, builtin string
		if err := rows.Scan(&identity.Grantor, &identity.ObjectType, &acl, &builtin); err != nil {
			return nil, nil, fmt.Errorf("failed to scan global default privilege: %w", err)
		}
		held, err := aclitem.ParseJSON(acl)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to read the global default privileges %s set on %s: %w", identity.Grantor, identity.ObjectType, err)
		}
		base, err := aclitem.ParseJSON(builtin)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to read the built-in default privileges of %s on %s: %w", identity.Grantor, identity.ObjectType, err)
		}
		privileges = append(privileges, globalDefaultPrivileges(identity, pgdefaultacl.GlobalDeltas(held, base))...)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to read global default privileges: %w", err)
	}
	slices.SortFunc(privileges, compareDefaultPrivileges)
	return privileges, nil, nil
}

// readCockroachGlobalDefaultPrivileges is [Reader.readGlobalDefaultPrivileges]
// on CockroachDB, read through [pgdefaultacl.ReadGlobalFromShow].
func (r *Reader) readCockroachGlobalDefaultPrivileges(
	ctx context.Context,
) ([]defaultPrivilegeRow, []defaultPrivilegeLimit, error) {
	classes, err := pgdefaultacl.ReadGlobalFromShow(ctx, r.db)
	if err != nil {
		return nil, nil, err
	}
	var privileges []defaultPrivilegeRow
	var undescribed []defaultPrivilegeLimit
	for _, class := range classes {
		identity := defaultPrivilegeRow{Grantor: class.Grantor, ObjectType: class.ObjectType}
		privileges = append(privileges, globalDefaultPrivileges(identity, class.Deltas)...)
		if class.OwnerUndescribed {
			undescribed = append(undescribed, defaultPrivilegeLimit{
				Grantor: class.Grantor, ObjectType: class.ObjectType, OwnerPartial: true,
			})
		}
	}
	slices.SortFunc(privileges, compareDefaultPrivileges)
	return privileges, undescribed, nil
}

// globalDefaultPrivileges turns the differences of one global row into catalog
// entries. A reserved grantee is left out, as [explodeDefaultPrivileges] leaves
// it out of a schema-scoped row.
func globalDefaultPrivileges(identity defaultPrivilegeRow, deltas []pgdefaultacl.Delta) []defaultPrivilegeRow {
	var privileges []defaultPrivilegeRow
	for _, delta := range deltas {
		grantee := pgdefaultacl.GranteeName(aclitem.Item{Grantee: delta.Grantee})
		entry := identity
		entry.Grantee = grantee
		entry.Privilege = delta.Privilege
		entry.WithOption = delta.WithOption
		entry.Revoked = delta.Revoked
		privileges = append(privileges, entry)
	}
	return privileges
}

// readUndescribedDefaultPrivileges lists the pg_default_acl rows the reads above
// leave out: the ones recorded with defaclrole 0, which is CockroachDB's FOR
// ALL ROLES, and a global row of an object class Ptah does not model. No
// declaration can name either, so the description does not carry them, and the
// list exists so that the read surfaces can say what was left out
// (stokaro/ptah#3737, stokaro/ptah#3770).
//
// It is a read of its own rather than a second projection of the schema-scoped
// read, because that read is asked once per inspected schema and a row without
// a schema belongs to none: it applies in every schema of the database, so a
// read scoped to one schema still has to report it. A FOR ALL ROLES row with a
// schema is kept only when the read covers that schema, as the described rows
// are. It asks for the identity only.
//
// Role 0 is spelled `unknown (OID=0)` by pg_get_userbyid, measured on
// CockroachDB v25.4.16, v26.2.7 and v26.3.1, so the grantor is left empty for it
// rather than reported under a name no role has.
func (r *Reader) readUndescribedDefaultPrivileges(ctx context.Context) ([]defaultPrivilegeLimit, error) {
	query := `
		SELECT
			CASE WHEN d.defaclrole = 0 THEN '' ELSE pg_get_userbyid(d.defaclrole) END AS grantor,
			COALESCE(n.nspname, '') AS schema_name,
			` + pgdefaultacl.ObjectTypeSQL("d") + ` AS object_type
		FROM pg_default_acl d
		LEFT JOIN pg_namespace n ON n.oid = d.defaclnamespace
		WHERE ` + pgdefaultacl.UndescribedSQL("d") + `
		ORDER BY schema_name, grantor, object_type`

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query undescribed default privileges: %w", err)
	}
	defer rows.Close()

	inScope := make(map[string]bool)
	for _, schemaName := range r.schemasToRead() {
		inScope[schemaName] = true
	}
	var privileges []defaultPrivilegeLimit
	for rows.Next() {
		var privilege defaultPrivilegeLimit
		if err := rows.Scan(&privilege.Grantor, &privilege.Schema, &privilege.ObjectType); err != nil {
			return nil, fmt.Errorf("failed to scan undescribed default privilege: %w", err)
		}
		if privilege.Schema != "" && !inScope[privilege.Schema] {
			continue
		}
		privileges = append(privileges, privilege)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read undescribed default privileges: %w", err)
	}
	return privileges, nil
}

// readCapabilityGatedObjects reads the object kinds whose presence a capability
// preset decides, so ReadSchema states the order and this states the gates.
//
// Splitting them apart is not only tidiness: four gates inline pushed
// ReadSchema past the cognitive-complexity limit, and the reads they guard are
// one idea -- ask only for what this server can have.
func (r *Reader) readCapabilityGatedObjects(ctx context.Context, schema *catalog.Database) error {
	// Extensions are pg_extension, and pg_catalog is where that lives. A server
	// without it has no extension mechanism to describe -- but this read cannot
	// prove that, only that it could not look, so the kind is recorded as not
	// described. The comparator then withholds rather than concluding an
	// extension is missing from a read that never asked (stokaro/ptah#942).
	if r.caps.Has(capability.PostgresCatalogFunctions) {
		if err := r.readExtensionObjects(ctx, schema); err != nil {
			return fmt.Errorf("failed to read extensions: %w", err)
		}
	} else {
		schema.NotDescribed = schema.NotDescribed.With(coverage.Object{
			Kind:       coverage.Extension,
			Reason:     coverage.Unsupported,
			Provenance: coverage.DerivedFromTarget,
		})
	}

	// Three object kinds a preset can rule out entirely, read only where it
	// does not. This is the gate readSequences, readRLSPolicies and
	// readRolesInto already carry, and it needs no not-described marker for the
	// same reason they do not: a server whose preset says it has no triggers
	// HAS none, so reporting none is the truth rather than a read that did not
	// look. Each of these reads is a pg_proc/pg_matviews/pg_trigger query, so
	// without the gate a server that has neither the objects nor the currentCatalog
	// failed the whole read asking whether objects exist that its own preset
	// already says cannot.
	if r.caps.Has(capability.Functions) {
		functions, err := r.readFunctions(ctx)
		if err != nil {
			return fmt.Errorf("failed to read functions: %w", err)
		}
		schema.Functions = functions
		if err := r.functionPropertiesCoverage(schema); err != nil {
			return err
		}
	}

	views, err := r.readAllViews(ctx)
	if err != nil {
		return fmt.Errorf("failed to read views: %w", err)
	}
	// Read before the views are stored, because it decides which of them are
	// views at all: a continuous aggregate arrives in the view read and is not
	// one. It takes the extension list because that is what says whether the
	// currentCatalog exists: asking a server that has no TimescaleDB would fail the
	// statement, and a failed statement aborts the enclosing transaction --
	// every later read then answers SQLSTATE 25P02 (stokaro/ptah#1026).
	aggregates, err := r.readContinuousAggregates(ctx, pgextension.Names(schema.FeatureObjects))
	if err != nil {
		return fmt.Errorf("failed to read continuous aggregates: %w", err)
	}
	schema.Views = withoutContinuousAggregates(views, aggregates)

	// Read from the same extension list and for the same reason: a hypertable
	// is an ordinary table everywhere but here, so nothing else in this
	// description can say that one is partitioned (stokaro/ptah#1026).
	hypertables, err := r.readHypertables(ctx, pgextension.Names(schema.FeatureObjects))
	if err != nil {
		return fmt.Errorf("failed to read hypertables: %w", err)
	}
	if err := r.attachTimescale(schema, hypertables, aggregates); err != nil {
		return fmt.Errorf("failed to record TimescaleDB objects: %w", err)
	}

	if r.caps.Has(capability.MaterializedViews) {
		matViews, err := r.readMaterializedViews(ctx)
		if err != nil {
			return fmt.Errorf("failed to read materialized views: %w", err)
		}
		schema.MatViews = matViews
	}

	if r.caps.Has(capability.Triggers) {
		triggers, err := r.readTriggers(ctx)
		if err != nil {
			return fmt.Errorf("failed to read triggers: %w", err)
		}
		schema.Triggers = triggers
	}

	return nil
}

// deferralTimings maps pg_constraint.condeferred onto the timing an HCL
// document spells. It is a table rather than a function taking the bool,
// because a function whose whole body branches on its only parameter is the
// control-coupling shape revive refuses -- and the table reads as what it is,
// two names for two states.
var deferralTimings = map[bool]string{true: "deferred", false: "immediate"}
