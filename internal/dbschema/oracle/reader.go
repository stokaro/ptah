// Package oracle reads schema information from Oracle databases.
//
// Oracle's catalog is a third shape beside information_schema and pg_catalog:
// the ALL_* views, keyed by OWNER rather than by a schema column, with an
// object's owner and its schema being the same thing because in Oracle a schema
// IS a user.
//
// Two version differences decide which columns these queries may name, and both
// were measured rather than read. On 21.3, ALL_TAB_COLUMNS has no
// DATA_DEFAULT_VC and no DOMAIN_NAME -- both answer ORA-00904 -- while 23.26 has
// them. A reader written against the newer catalog fails on the older line at
// its very first column query, so the LONG column DATA_DEFAULT is what is read
// here. SEARCH_CONDITION_VC and TEXT_VC exist on both, and hold the first 4000
// bytes of the LONG column beside them, so a text is read from the LONG and the
// shorter column serves a filter alone.
package oracle

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/feature/oratype"
	"ptah.run/internal/builtindialects"
	lockbuiltin "ptah.run/internal/dblockext/builtin"
	"ptah.run/internal/oraclecollation"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlrunner"
	"ptah.run/internal/viewcheck"
)

// Reader reads schema information from Oracle databases.
type Reader struct {
	db     sqlrunner.Runner
	schema string
	caps   capability.Capabilities
}

// NewOracleReader constructs a reader scoped to one schema.
//
// The schema is the owner every query filters on. An empty one is a
// programming error rather than a default: unlike PostgreSQL's `public` or SQL
// Server's `dbo`, Oracle has no schema every database carries, so there is no
// name to fall back to. The connection layer fills it from
// SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA').
func NewOracleReader(db sqlrunner.Runner, schema string) *Reader {
	return NewOracleReaderWithCapabilities(db, schema, capability.Oracle23())
}

// NewOracleReaderWithCapabilities is NewOracleReader told which release line it
// is reading.
//
// One read is gated on it, and the gate is not an optimization: ALL_DOMAINS
// does not exist on Oracle 21, and a query naming a relation the server does
// not have fails the STATEMENT -- which, inside a transaction, leaves every
// later read answering that the transaction is aborted rather than answering
// the question asked. Deciding from the preset means the statement is never
// sent (stokaro/ptah#1920).
//
// A dictionary query the server answers with ORA-12847 runs again
// ([reparsingRunner]).
func NewOracleReaderWithCapabilities(
	db sqlrunner.Runner,
	schema string,
	caps capability.Capabilities,
) *Reader {
	return &Reader{
		db:     reparsingRunner{Runner: db},
		schema: strings.ToUpper(strings.TrimSpace(schema)),
		caps:   caps,
	}
}

// ReadSchema is [Reader.ReadSchemaContext] under context.Background(), the
// context-free half of the pair [catalog.SchemaReader] declares. Prefer the
// Context form: only it can be told to stop.
func (r *Reader) ReadSchema() (*catalog.Database, error) {
	return r.ReadSchemaContext(context.Background())
}

// ReadSchemaContext reads the objects Ptah renders for Oracle.
//
// The read describes one account, the schema every object it reads is in, so
// no object carries that schema: a table, its constraints and its indexes, a
// sequence, a view, a materialized view, a trigger, a routine, a synonym and a grant on
// one of them are named without it. Naming the account writes a migration
// that runs against the account it was planned from, whichever account
// applies it: `DROP TABLE APP.T PURGE` from a read of APP, run as another
// account, answers ORA-00942 or drops APP's table. A name of another account
// keeps that account: a foreign key to its table, and a synonym for its
// object.
//
// A read marked [readscope.Snapshot] refuses a schema with unread objects or
// properties, including roles and grants the account cannot read
// ([readscope.SnapshotIncomplete]).
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	schema, err := r.readSchema(ctx)
	if err != nil || !readscope.IsSnapshot(ctx) {
		return schema, err
	}
	if err := snapshotRefusal(schema); err != nil {
		return nil, err
	}
	return schema, nil
}

// snapshotRefusal lists every part of the schema that a snapshot would omit.
func snapshotRefusal(schema *catalog.Database) error {
	var parts []readscope.UnreadPart
	if record, ok := schema.NotDescribed.Limit(coverage.Role); ok && record.Reason == coverage.NotInspected {
		parts = append(parts, readscope.UnreadPart{
			Part: "the roles and their grants", Reason: "the account may not read DBA_ROLES", Grant: "SELECT on SYS.DBA_ROLES",
		})
	}
	for _, object := range schema.UnmodeledObjects {
		parts = append(parts, readscope.UnreadPart{Part: object.Kind + " " + object.Name, Reason: object.Reason})
	}
	for _, table := range schema.UnreadTables {
		parts = append(parts, readscope.UnreadPart{Part: table.Identity.String(), Reason: table.Reason})
	}
	for _, view := range schema.UnreadViews {
		parts = append(parts, readscope.UnreadPart{Part: "view " + view.Name, Reason: view.Reason})
	}
	return readscope.SnapshotIncomplete("oracle", parts)
}

// readSchema is [Reader.ReadSchemaContext] without the snapshot refusal.
func (r *Reader) readSchema(ctx context.Context) (*catalog.Database, error) {
	schema := &catalog.Database{
		Schemas: []catalog.Schema{{Name: r.schema}},
		// Every name below is read from the data dictionary, which stores a
		// quoted name as written and an unquoted one in upper case.
		StoredNames: true,
	}

	tables, undescribed, err := r.readTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read tables: %w", err)
	}
	schema.Tables = tables

	constraints, generatedKeys, err := r.readConstraints(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read constraints: %w", err)
	}
	schema.Constraints = constraints

	indexes, err := r.readIndexes(ctx, schema.Tables)
	if err != nil {
		return nil, fmt.Errorf("oracle: read indexes: %w", err)
	}
	schema.Indexes = indexes

	// Ptah's own revision tables are bookkeeping, not schema. Reported, they
	// read as tables no declaration has, and `migrations generate` plans
	// `DROP TABLE IF EXISTS PTAH.schema_migrations PURGE` and the same for the
	// log once a migration has been applied, measured on 23.26
	// (stokaro/ptah#4029). So is the table Oracle's migration lock keeps its
	// rows in: reported, `schema apply` plans to drop the table its own lock
	// holds a row of. The lock service names it, because only a lock that
	// keeps a table makes one Ptah's. The names compare exactly: the migrator
	// writes them quoted, so Oracle stores them in lower case as written, and
	// SCHEMA_MIGRATIONS, which an unquoted schema_migrations creates, is a
	// table of the user's.
	schema = revisiontable.WithoutTables(schema, revisiontable.IsNative)
	schema = revisiontable.WithoutTables(schema, isLockTable)
	schema = withoutTables(schema, r.schema, undescribed.kept, catalog.UnreadTable{Reason: keptTableReason, Kept: true})
	schema = withoutTables(schema, r.schema, undescribed.temporary, catalog.UnreadTable{Reason: globalTemporaryReason})
	if err := r.readPhysicalAttributes(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read physical attributes: %w", err)
	}

	sequences, err := r.readSequences(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read sequences: %w", err)
	}
	schema.Sequences = sequences

	views, unreadViews, err := r.readViews(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read views: %w", err)
	}
	schema.Views = views
	schema.UnreadViews = unreadViews

	matViews, err := r.readMaterializedViews(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read materialized views: %w", err)
	}
	schema.MatViews = matViews
	if err := r.nameViewColumns(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read view columns: %w", err)
	}

	if err := r.readTriggers(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read triggers: %w", err)
	}

	keepDescribedOracleTriggers(schema)

	if err := r.readSynonyms(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read synonyms: %w", err)
	}

	if err := r.readRolesInto(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: %w", err)
	}

	if r.caps.Has(capability.DomainTypes) {
		if err := r.readDomains(ctx, schema); err != nil {
			return nil, fmt.Errorf("oracle: read domains: %w", err)
		}
		if err := r.adoptDomainColumns(ctx, schema); err != nil {
			return nil, fmt.Errorf("oracle: read domain columns: %w", err)
		}
	}

	if r.caps.Has(capability.CompositeTypes) {
		if err := r.readComposites(ctx, schema); err != nil {
			return nil, fmt.Errorf("oracle: read composite types: %w", err)
		}
	}

	markUndescribedGrants(schema, slices.Concat(undescribed.temporary, undescribed.kept))
	if err := r.readRoutines(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read functions: %w", err)
	}
	if err := r.readUnmodeledProperties(ctx, schema); err != nil {
		return nil, fmt.Errorf("oracle: read unmodeled properties: %w", err)
	}

	stated, err := r.readStatedNotNull(ctx)
	if err != nil {
		return nil, fmt.Errorf("oracle: read not null constraints: %w", err)
	}
	markKeyColumns(schema, stated)
	keepKeyOrder(schema, generatedKeys)
	schema.Constraints = withoutGeneratedKeys(schema.Constraints, generatedKeys)
	return schema, nil
}

// readRoutines reads the functions and procedures into schema, and records the
// clauses it does not describe.
//
// One read serves both keys, because one catalog row serves both objects:
// ALL_PROCEDURES tells a function from a procedure by OBJECT_TYPE, and asking
// for one kind and not the other would mean a second query for the same view.
// A target declaring neither key is not asked at all.
func (r *Reader) readRoutines(ctx context.Context, schema *catalog.Database) error {
	if !r.caps.Has(capability.Functions) && !r.caps.Has(capability.Procedures) {
		return nil
	}
	functions, unmodeled, err := r.readFunctions(ctx)
	if err != nil {
		return err
	}
	schema.Functions = functions
	if !readscope.IsAuthored(ctx) {
		schema.UnmodeledObjects = append(schema.UnmodeledObjects, unmodeled...)
	}
	return nil
}

// carriedOnColumns reports whether a key is left to the flags of its columns
// rather than read as a constraint: a PRIMARY KEY or UNIQUE Oracle named
// itself. A UNIQUE over several columns is kept as a constraint after all,
// once its columns are read (see readConstraints). A primary key that defers its check is kept whatever its name,
// because a column flag has no deferral, and the comparison pairs a primary
// key by its table rather than its name (stokaro/ptah#3824).
func carriedOnColumns(generated, kind, deferrable string) bool {
	if generated != "GENERATED NAME" {
		return false
	}
	return kind == "U" || kind == "P" && deferrable != "DEFERRABLE"
}

// keepKeyOrder records the column order of each primary key Oracle named itself
// on its columns, where the flags markKeyColumns set read as another order. The
// key's index begins with the key's first column, so a rollback or a
// description that adds the key in the table's order serves other queries.
func keepKeyOrder(schema *catalog.Database, generated map[string]bool) {
	orders := make(map[string][]string)
	for _, constraint := range schema.Constraints {
		if constraint.Type == "PRIMARY KEY" && generated[constraint.Name] {
			orders[constraint.TableName] = constraint.ColumnNames
		}
	}
	for i := range schema.Tables {
		table := &schema.Tables[i]
		order, generated := orders[table.Name]
		if !generated || slices.Equal(order, table.FlaggedPrimaryKey()) {
			continue
		}
		for j := range table.Columns {
			table.Columns[j].PrimaryKeyPosition = slices.Index(order, table.Columns[j].Name) + 1
		}
	}
}

// withoutGeneratedKeys drops the PRIMARY KEY and UNIQUE constraints Oracle named
// itself, after markKeyColumns has taken the fact off them.
//
// A key declared on the column is not a named constraint in the declaration, and
// Oracle gives it one anyway: `id INTEGER PRIMARY KEY` becomes SYS_C008644. Read
// back as a named constraint it has no counterpart to compare against, so a plan
// drops it, the next apply recreates the key inline, Oracle invents a fresh
// number, and the plan is non-empty again with a different name every time.
//
// The order matters. markKeyColumns runs first and copies IsPrimaryKey and
// IsUnique onto the columns, which is the shape the declared side uses, and
// keepKeyOrder records the one fact the flags cannot say, so nothing is lost
// by removing the row afterwards. A constraint the user named
// arrives with generated = 'USER NAME' and is kept, because that one does have a
// counterpart (stokaro/ptah#1890).
func withoutGeneratedKeys(constraints []catalog.Constraint, desired map[string]bool) []catalog.Constraint {
	if len(desired) == 0 {
		return constraints
	}
	kept := make([]catalog.Constraint, 0, len(constraints))
	for _, constraint := range constraints {
		if desired[constraint.Name] {
			continue
		}
		kept = append(kept, constraint)
	}
	return kept
}

// isLockTable reports whether table, as the catalog spells it, is the table
// the migration lock keeps. The lock creates it unquoted, so the catalog holds
// its name in upper case, and only that spelling, which the lock service
// names, is the lock's. A quoted "ptah_locks" or "Ptah_Locks" beside it is a
// different table, the user's.
func isLockTable(table string) bool {
	return slices.Contains(lockbuiltin.Tables(platform.Oracle), table)
}

const tableQuery = `
SELECT t.table_name, NVL(c.comments, ' '), t.temporary,
       CASE WHEN ` + builtindialects.OracleKeptTable + ` THEN 'Y' ELSE 'N' END
FROM all_tables t
LEFT JOIN all_tab_comments c
       ON c.owner = t.owner AND c.table_name = t.table_name
WHERE t.owner = :1
  AND NOT ` + builtindialects.OracleViewContainer + `
  AND t.dropped = 'NO'
ORDER BY t.table_name`

// tableKinds names the tables of ALL_TABLES the read does not describe.
type tableKinds struct {
	// temporary are the global temporary tables, which ALL_TABLES lists with
	// TEMPORARY 'Y'; see [globalTemporaryReason].
	temporary []string
	// kept are the tables Oracle keeps for another object of the schema
	// ([builtindialects.OracleKeptTable]). They come and go with that object, so the read
	// leaves them out with their indexes and constraints.
	kept []string
}

// readTables reads the schema's tables with their columns, and names the ones
// among them that the read does not describe. A table Oracle keeps for another
// object is only named.
func (r *Reader) readTables(ctx context.Context) ([]catalog.Table, tableKinds, error) {
	rows, err := r.db.QueryContext(ctx, tableQuery, r.schema)
	if err != nil {
		return nil, tableKinds{}, err
	}
	defer rows.Close()

	var tables []catalog.Table
	var kinds tableKinds
	for rows.Next() {
		var table catalog.Table
		var comment, isTemporary, isKept string
		if err := rows.Scan(&table.Name, &comment, &isTemporary, &isKept); err != nil {
			return nil, tableKinds{}, err
		}
		if isKept == "Y" {
			kinds.kept = append(kinds.kept, table.Name)
			continue
		}
		table.Type = "TABLE"
		table.Comment = strings.TrimSpace(comment)
		tables = append(tables, table)
		if isTemporary == "Y" {
			kinds.temporary = append(kinds.temporary, table.Name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, tableKinds{}, err
	}

	columns, err := r.readColumns(ctx)
	if err != nil {
		return nil, tableKinds{}, err
	}
	if err := r.readIdentityOptions(ctx, columns); err != nil {
		return nil, tableKinds{}, err
	}
	for i := range tables {
		tables[i].Columns = columns[tables[i].Name]
	}
	return tables, kinds, nil
}

// globalTemporaryReason is what a report prints after the name of a global
// temporary table the read leaves out.
//
// Measured on Oracle 23.26.4: ALL_TABLES lists a table CREATE GLOBAL
// TEMPORARY TABLE created with TEMPORARY 'Y' and DURATION SYS$SESSION or
// SYS$TRANSACTION. Ptah renders no such table and a schema file cannot
// declare one. Described as a table, `ptah db read` prints it as a plain
// CREATE TABLE, which creates a permanent table, and a declared permanent
// table of its name compares equal to it.
const globalTemporaryReason = "a global temporary table, whose definition Oracle keeps in the schema and whose " +
	"rows belong to each session; Ptah does not model such a table"

// keptTableReason is what a report prints after the name of a table the
// read leaves out as one of [builtindialects.OracleKeptTable].
const keptTableReason = "a table Oracle keeps for another object, such as a materialized view log, a nested table column " +
	"or an index; no statement of its own creates it, so a schema does not declare it"

// withoutTables records the tables named names as tables the read found and
// does not describe, each as record with its identity, and leaves them out of
// schema with their indexes and constraints. A plan then leaves each alone. A
// declaration at its name is refused with the reason before a statement runs,
// or left out with a warning where the table is kept.
//
// Each identity is bound to account, the schema the read describes, as the
// connection binds a name that names no schema. A comparison checks an unread
// table against that binding, so an identity without the account matches no
// declaration and is refused as invalid.
func withoutTables(schema *catalog.Database, account string, names []string, record catalog.UnreadTable) *catalog.Database {
	if len(names) == 0 {
		return schema
	}
	semantics := identifier.ForDialect(platform.Oracle)
	semantics.DefaultSchema = account
	builder := objectidentity.NewBuilder(semantics)
	for _, name := range names {
		record.Identity = builder.TablePartsVerbatim("", name)
		schema.UnreadTables = append(schema.UnreadTables, record)
	}
	return revisiontable.WithoutTables(schema, func(table string) bool {
		return slices.Contains(names, table)
	})
}

// markUndescribedGrants marks a grant on one of tables, which the read leaves
// out, as a grant on an object the read does not describe. Unmarked, a grant
// on such a table that the declaration leaves out is planned as a REVOKE,
// although the declaration cannot name the table at all: one on a global
// temporary table, or on the log a remote materialized view refreshes from.
func markUndescribedGrants(schema *catalog.Database, tables []string) {
	for i := range schema.Grants {
		grant := &schema.Grants[i]
		// Oracle uses one namespace for types and tables. A grant on
		// either is spelled ON name, so neither can be removed based on
		// a missing definition.
		ref := oratype.Ref(oratype.ObjectTypeKind, "", grant.ObjectName)
		unknownType := schema.FeatureCoverage.Lookup(oratype.ObjectTypeKind, ref).State == schemaext.Unrepresentable
		if grant.ObjectType == "TABLE" && (slices.Contains(tables, grant.ObjectName) || unknownType) {
			grant.UndescribedObject = true
		}
	}
}

// A trigger on an unread table has no described parent. Leave it with the
// table so a schema comparison cannot remove it independently.
func keepDescribedOracleTriggers(schema *catalog.Database) {
	unread := make(map[string]bool, len(schema.UnreadTables))
	for _, table := range schema.UnreadTables {
		unread[table.Identity.Name.Source] = true
	}
	schema.Triggers = slices.DeleteFunc(schema.Triggers, func(trigger catalog.Trigger) bool {
		return unread[trigger.Table]
	})
}

// columnQuery reads every column of the schema in one statement.
//
// It reads ALL_TAB_COLS rather than ALL_TAB_COLUMNS, and the difference is one
// column that decides three fields. ALL_TAB_COLS has VIRTUAL_COLUMN -- measured
// present on 23.26 and 21.3 alike, and absent from ALL_TAB_COLUMNS on both --
// which is the only thing separating a generated column from an ordinary one
// with a default. HIDDEN_COLUMN comes with it and has to be filtered, because
// that view also lists the internal columns Oracle keeps for itself.
//
// COLLATION is the collation of a character column: USING_NLS_COMP where the
// column names none, NULL on every other type, and the name upper-cased as
// declared otherwise (measured on Oracle Free 23.26, STANDARD and EXTENDED,
// and on 21.3 XE, STANDARD). ALL_TABLES.DEFAULT_COLLATION is the table's own,
// which a column without a COLLATE of its own takes; [oraclecollation.Read]
// turns the pair into the declared and the effective collation.
//
// IDENTITY_COLUMN says whether a column is an identity and not how it is
// generated. ALL_TAB_IDENTITY_COLS.GENERATION_TYPE carries that, and it decides
// whether the column takes an explicit value: GENERATED ALWAYS refuses one with
// ORA-32795, GENERATED BY DEFAULT accepts it. The join is LEFT because most
// columns are not identities and have no row there.
//
// DATA_DEFAULT is a LONG and is selected as itself rather than through
// DATA_DEFAULT_VC, which does not exist on 21.3. CHAR_LENGTH rather than
// DATA_LENGTH is the character count a VARCHAR2 was declared with; DATA_LENGTH
// is the byte width, and reports 22 for every NUMBER. A RAW counts bytes, so its
// CHAR_LENGTH is 0 and DATA_LENGTH is what it was declared with: measured on 23.26,
// RAW(16) reports 16 there. Read from CHAR_LENGTH it comes back as a bare RAW, which
// the server refuses and which no declaration matches.
const columnQueryHead = `
SELECT c.table_name,
       c.column_name,
       c.data_type,
       `

const columnQueryTail = `,
       CASE WHEN c.data_type = 'RAW' OR c.char_used = 'B' THEN c.data_length ELSE c.char_length END,
       c.char_used,
       c.data_precision,
       c.data_scale,
       c.nullable,
       c.column_id,
       c.identity_column,
       c.virtual_column,
       c.data_default,
       cc.comments,
       ic.generation_type,
       c.collation,
       t.default_collation,
       c.data_type_owner,
       c.data_type_mod
FROM all_tab_cols c
LEFT JOIN all_tables t
       ON t.owner = c.owner
      AND t.table_name = c.table_name
LEFT JOIN all_col_comments cc
       ON cc.owner = c.owner
      AND cc.table_name = c.table_name
      AND cc.column_name = c.column_name
LEFT JOIN all_tab_identity_cols ic
       ON ic.owner = c.owner
      AND ic.table_name = c.table_name
      AND ic.column_name = c.column_name
WHERE c.owner = :1
  AND c.hidden_column = 'NO'
  AND c.table_name NOT LIKE 'BIN$%'
ORDER BY c.table_name, c.column_id`

// vectorInfoExpr renders the projection that describes a vector column.
//
// A catalog without the column is not asked for it. ALL_TAB_COLS has no
// VECTOR_INFO on Oracle 21.3 -- measured, the column is absent -- and an absent
// column fails the whole column read rather than the one projection, so the
// constant is the safe answer where the real one could only ever be NULL.
func (r *Reader) vectorInfoExpr() string {
	if !r.caps.Has(capability.CatalogVectorInfo) {
		return "CAST(NULL AS VARCHAR2(4000)) AS vector_info"
	}
	return "c.vector_info"
}

func (r *Reader) readColumns(ctx context.Context) (map[string][]catalog.Column, error) {
	query := columnQueryHead + r.vectorInfoExpr() + columnQueryTail
	rows, err := r.db.QueryContext(ctx, query, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns := make(map[string][]catalog.Column)
	for rows.Next() {
		var (
			table        string
			column       catalog.Column
			charLength   sql.NullInt64
			charUsed     sql.NullString
			precision    sql.NullInt64
			scale        sql.NullInt64
			nullable     string
			position     sql.NullInt64
			identity     string
			virtual      string
			def          sql.NullString
			comment      sql.NullString
			vectorInfo   sql.NullString
			generation   sql.NullString
			collation    sql.NullString
			tableDefault sql.NullString
			owner, mod   sql.NullString
		)
		if err := rows.Scan(&table, &column.Name, &column.DataType, &vectorInfo, &charLength, &charUsed,
			&precision, &scale, &nullable, &position, &identity, &virtual, &def,
			&comment, &generation, &collation, &tableDefault, &owner, &mod); err != nil {
			return nil, err
		}
		column.Collate, column.EffectiveCollate = oraclecollation.Read(collation.String, tableDefault.String)
		// Oracle has no empty string: a column with no comment and one whose
		// comment was set to '' both read as NULL, so there is no state the
		// zero value could be mistaken for.
		column.Comment = comment.String
		// UDTName is deliberately left empty: it names a user-defined type,
		// and the raw catalog spelling is not one. Filling it with DATA_TYPE
		// made the comparison read `number` where the composed type says
		// `NUMBER(10)`, so a live schema did not match itself.
		if owner.Valid {
			column.DataType = r.objectTypeName(column.DataType, owner.String, mod.String)
		} else {
			column.DataType = formatColumnType(column.DataType, vectorInfo, charLength, precision, scale, charUsed.String)
		}
		column.IsNullable = nullableWord(nullable)
		column.OrdinalPosition = int(position.Int64)
		column.IsAutoIncrement = identity == "YES"
		column.IdentityGeneration = identityGeneration(generation)
		column.CharacterMaxLength = intPointer(charLength)
		column.NumericPrecision = intPointer(precision)
		column.NumericScale = intPointer(scale)
		def.String = r.localExpression(def.String)
		assignDefault(&column, identity == "YES", virtual == "YES", def)
		columns[table] = append(columns[table], column)
	}
	return columns, rows.Err()
}

// columnNotNullCondition is the canonical condition Oracle stores for a
// column NOT NULL constraint whether the server or the declaration names it.
// Other CHECK conditions stay in the constraint inventory.
const columnNotNullCondition = `NVL(c.search_condition_vc, ' ') = '"' || col.column_name || '" IS NOT NULL'
  AND EXISTS (
    SELECT 1
    FROM all_tab_cols tcol
    WHERE tcol.owner = c.owner AND tcol.table_name = c.table_name
      AND tcol.column_name = col.column_name AND tcol.nullable = 'N'
  )`

// constraintQuery reads the four constraint kinds Ptah renders. The column
// already carries its NOT NULL, so including the catalog's duplicate CHECK
// representation would let the comparison drop the column's constraint.
//
// SEARCH_CONDITION is a LONG, so it is selected bare, and the filter reads
// SEARCH_CONDITION_VC: that column holds the first 4000 bytes of a condition
// (measured on 23.26), which a NOT NULL never reaches.
const constraintQuery = `
SELECT c.constraint_name,
       c.constraint_type,
       c.generated,
       c.table_name,
       c.search_condition,
       NVL(c.r_owner, ' '),
       NVL(c.r_constraint_name, ' '),
       NVL(c.delete_rule, ' '),
       c.deferrable,
       c.deferred,
       c.status,
       c.validated,
       col.column_name,
       col.position
FROM all_constraints c
JOIN all_cons_columns col
     ON col.owner = c.owner AND col.constraint_name = c.constraint_name
WHERE c.owner = :1
  AND c.table_name NOT LIKE 'BIN$%'
  AND c.constraint_type IN ('P', 'U', 'R', 'C')
  AND NOT (c.constraint_type = 'C' AND (` + columnNotNullCondition + `))
ORDER BY c.table_name, c.constraint_name, col.position`

// statedNotNullQuery reads the columns that hold a NOT NULL constraint of their
// own, by any name: the generated one Oracle gives `NOT NULL` and a name the
// declaration chose. constraintQuery leaves those rows out, so this is
// the only place the catalog says a key column's NOT NULL is more than its
// key's.
const statedNotNullQuery = `
SELECT c.table_name, col.column_name
FROM all_constraints c
JOIN all_cons_columns col
     ON col.owner = c.owner AND col.constraint_name = c.constraint_name
WHERE c.owner = :1
  AND c.table_name NOT LIKE 'BIN$%'
  AND c.constraint_type = 'C'
  AND ` + columnNotNullCondition

// readStatedNotNull answers, per table, the columns that hold a NOT NULL
// constraint of their own.
func (r *Reader) readStatedNotNull(ctx context.Context) (map[string]map[string]bool, error) {
	rows, err := r.db.QueryContext(ctx, statedNotNullQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	stated := make(map[string]map[string]bool)
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			return nil, err
		}
		if stated[table] == nil {
			stated[table] = make(map[string]bool)
		}
		stated[table][column] = true
	}
	return stated, rows.Err()
}

func (r *Reader) readConstraints(ctx context.Context) ([]catalog.Constraint, map[string]bool, error) {
	// The referenced keys are read BEFORE the constraint rows are opened, and
	// the order is load-bearing rather than tidy.
	//
	// go-ora v3 refuses a second query on the same *sql.DB while an earlier
	// result set still has rows to read, answering EOF. Measured, and the
	// distinction is undrained rather than open:
	//
	//	first drained, not closed, then second   ok
	//	first undrained, then second             EOF
	//
	// That is why readIndexes needs no such change: its loop drains before it
	// calls readIndexColumns. This read opened its second query first, with the
	// constraint rows untouched.
	//
	// v2 served the pair from a second pooled connection, so the old order
	// worked by accident of the driver rather than by design.
	referenced, err := r.readReferencedKeys(ctx)
	if err != nil {
		return nil, nil, err
	}

	rows, err := r.db.QueryContext(ctx, constraintQuery, r.schema)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var (
		constraints []catalog.Constraint
		index       = make(map[string]int)
	)
	generatedKeys := make(map[string]bool)
	for rows.Next() {
		var (
			name       string
			kind       string
			desired    string
			table      string
			condition  sql.NullString
			refOwner   string
			refName    string
			deleteRule string
			deferrable string
			deferred   string
			status     string
			validated  string
			columnName sql.NullString
			position   sql.NullInt64
		)
		if err := rows.Scan(&name, &kind, &desired, &table, &condition, &refOwner, &refName,
			&deleteRule, &deferrable, &deferred, &status, &validated, &columnName, &position); err != nil {
			return nil, nil, err
		}
		if kind == "C" && strings.TrimSpace(condition.String) == "" {
			return nil, nil, fmt.Errorf("CHECK %q on table %q has no readable condition", name, table)
		}
		if carriedOnColumns(desired, kind, deferrable) {
			generatedKeys[name] = true
		}

		at, seen := index[name]
		if !seen {
			constraints = append(constraints, r.newConstraint(constraintRow{
				name:       name,
				generated:  desired,
				kind:       kind,
				table:      table,
				condition:  condition.String,
				refOwner:   refOwner,
				refName:    refName,
				deleteRule: deleteRule,
				deferrable: deferrable,
				deferred:   deferred,
				status:     status,
				validated:  validated,
			}, referenced))
			at = len(constraints) - 1
			index[name] = at
		}
		if columnName.Valid {
			constraints[at].ColumnNames = append(constraints[at].ColumnNames, columnName.String)
			if constraints[at].ColumnName == "" {
				constraints[at].ColumnName = columnName.String
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	// A UNIQUE over several columns has no column flag to carry it, so it is
	// kept as a constraint whatever its name. Dropped here, nothing would say
	// the table has it: the plan would add it again, and Oracle answers
	// ORA-02261, such unique or primary key already exists.
	for _, constraint := range constraints {
		if constraint.Type == "UNIQUE" && len(constraint.ColumnNames) > 1 {
			delete(generatedKeys, constraint.Name)
		}
	}
	return constraints, generatedKeys, nil
}

// constraintRow is one ALL_CONSTRAINTS row, before its columns are joined on.
type constraintRow struct {
	name       string
	generated  string
	kind       string
	table      string
	condition  string
	refOwner   string
	refName    string
	deleteRule string
	deferrable string
	deferred   string
	status     string
	validated  string
}

// newConstraint builds the constraint a row describes.
//
// The check clause and the foreign-key target are filled per kind, and the
// foreign-key half needs the second catalog read: Oracle records the target as
// the NAME of the unique or primary-key constraint it references rather than as
// a table and a column list.
func (r *Reader) newConstraint(row constraintRow, referenced map[keyName]referencedKey) catalog.Constraint {
	constraint := catalog.Constraint{
		Name:          row.name,
		TableName:     row.table,
		Type:          constraintTypeWord(row.kind),
		Deferrable:    row.deferrable == "DEFERRABLE",
		Disabled:      row.status == "DISABLED",
		GeneratedName: row.generated == "GENERATED NAME",
	}
	// A CHECK or foreign key enabled NOVALIDATE enforces itself on new rows
	// and has not checked the rows the table held, as PostgreSQL's NOT VALID
	// has not. A disabled one is NOT VALIDATED too.
	if row.kind == "C" || row.kind == "R" {
		constraint.NotValid = row.validated == "NOT VALIDATED"
	}
	// Oracle reports DEFERRED as IMMEDIATE for a constraint that is NOT
	// DEFERRABLE, and the model leaves Initially empty there. Copied across,
	// the timing turns into DEFERRABLE INITIALLY IMMEDIATE wherever the read
	// is written out, as schema inspect writes it, and the file then differs
	// from the account it was read from by a key it cannot defer.
	if constraint.Deferrable {
		constraint.Initially = initiallyWord(row.deferred)
	}
	switch row.kind {
	case "C":
		clause := strings.TrimSpace(row.condition)
		constraint.CheckClause = &clause
	case "R":
		owner := strings.TrimSpace(row.refOwner)
		key := referenced[keyName{owner: owner, name: strings.TrimSpace(row.refName)}]
		target := key.table
		constraint.ForeignTable = &target
		constraint.ForeignSchema = r.local(owner)
		constraint.ForeignColumns = key.columns
		if len(key.columns) > 0 {
			first := key.columns[0]
			constraint.ForeignColumn = &first
		}
		if rule := strings.TrimSpace(row.deleteRule); rule != "" {
			constraint.DeleteRule = &rule
		}
	}
	return constraint
}

// local is owner as a name of the read spells it: empty for the account the
// read describes, and owner itself for another account.
func (r *Reader) local(owner string) string {
	if owner == r.schema {
		return ""
	}
	return owner
}

// localExpression is expression, a column default, a virtual column or an
// index key the catalog stores, without the account that was read on the
// objects it names ([sqlqualifier.Expression]). Oracle qualifies a sequence
// or function of the account in what it stores, whether or not the
// statement did: `DEFAULT seq.NEXTVAL` reads "APP"."SEQ"."NEXTVAL" and
// `AS (dbl(n))` reads "APP"."DBL"("N"). Without this call a migration
// generated from a read of APP names APP's sequence and function, so applied
// as another account its table draws from APP's sequence, or its rollback
// fails with ORA-00942 where that account may not read it. A sequence or
// function of another account keeps the account.
func (r *Reader) localExpression(expression string) string {
	return sqlqualifier.Expression(expression, platform.Oracle, r.schema)
}

// keyName names one unique or primary-key constraint: the account that owns
// it and its name, which is unique only within that account.
type keyName struct {
	owner string
	name  string
}

// referencedKey is the table and column list a foreign key points at.
//
// Oracle records the TARGET of a foreign key as the NAME of the unique or
// primary-key constraint it references, not as a table and a column list, so
// the target has to be resolved through a second read of the same catalog.
type referencedKey struct {
	table   string
	columns []string
}

// referencedKeyQuery reads the unique and primary-key constraints a foreign
// key of the account may reference: the account's own, and each one of
// another account that a foreign key of the account references. A key of
// another account is listed by ALL_CONSTRAINTS when the account may reference
// its table, which a foreign key to it requires.
const referencedKeyQuery = `
SELECT c.owner, c.constraint_name, c.table_name, col.column_name
FROM all_constraints c
JOIN all_cons_columns col
     ON col.owner = c.owner AND col.constraint_name = c.constraint_name
WHERE c.table_name NOT LIKE 'BIN$%'
  AND c.constraint_type IN ('P', 'U')
  AND (c.owner = :1
       OR (c.owner, c.constraint_name) IN (
            SELECT f.r_owner, f.r_constraint_name
            FROM all_constraints f
            WHERE f.owner = :2 AND f.constraint_type = 'R'))
ORDER BY c.owner, c.constraint_name, col.position`

func (r *Reader) readReferencedKeys(ctx context.Context) (map[keyName]referencedKey, error) {
	rows, err := r.db.QueryContext(ctx, referencedKeyQuery, r.schema, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	keys := make(map[keyName]referencedKey)
	for rows.Next() {
		var name keyName
		var table, column string
		if err := rows.Scan(&name.owner, &name.name, &table, &column); err != nil {
			return nil, err
		}
		key := keys[name]
		key.table = table
		key.columns = append(key.columns, column)
		keys[name] = key
	}
	return keys, rows.Err()
}

// indexQuery reads indexes, excluding the ones Oracle created for a constraint.
//
// CONSTRAINT_INDEX exists on both measured lines and names exactly those: a
// PRIMARY KEY or UNIQUE constraint gets a backing index with the constraint's
// own name, and reading it back as a declared index would make the comparison
// see an index the declaration never wrote beside the constraint it did.
//
// Oracle also creates the unique index I_SNAP$_<view> over the grouping columns
// of a materialized view that aggregates, to refresh it by, and marks it as
// nothing of its own: GENERATED is N and CONSTRAINT_INDEX is NO. Read as a
// declared index, it is one the schema does not declare, and the plan after the
// creation drops it. So the unique index of that name on the storage table of
// the view is left out, and no other: I_SNAP$_MINE on the same table is an index
// somebody declared. Measured on 23.26, <view> is at most the first 116 bytes of
// the view's name, in whole characters, and a number follows where another index
// of the schema has the name already.
const indexQuery = `
SELECT i.index_name, i.table_name, i.uniqueness, i.index_type
FROM all_indexes i
WHERE i.owner = :1
  AND i.table_name NOT LIKE 'BIN$%'
  AND i.index_name NOT LIKE 'BIN$%'
  AND i.constraint_index = 'NO'
  AND i.index_type <> 'LOB'
  AND NOT (i.uniqueness = 'UNIQUE' AND EXISTS (
        SELECT 1 FROM (
          SELECT owner, container_name, 'I_SNAP$_' || RTRIM(SUBSTRB(mview_name, 1, 116)) AS refresh_index
          FROM all_mviews) mv
        WHERE mv.owner = i.table_owner AND mv.container_name = i.table_name
          AND INSTR(i.index_name, mv.refresh_index) = 1
          AND RTRIM(SUBSTR(i.index_name, LENGTH(mv.refresh_index) + 1), '0123456789') IS NULL))
ORDER BY i.table_name, i.index_name`

// indexColumnQuery reads the key parts of every index, with the expression
// ALL_IND_EXPRESSIONS keeps for a part that is not a plain column.
// COLUMN_EXPRESSION is a LONG, so it is selected as itself and never filtered
// or compared in SQL.
const indexColumnQuery = `
SELECT ic.index_name, ic.table_name, ic.column_name, ic.descend, ic.column_position, ie.column_expression
FROM all_ind_columns ic
LEFT JOIN all_ind_expressions ie
       ON ie.index_owner = ic.index_owner
      AND ie.index_name = ic.index_name
      AND ie.column_position = ic.column_position
WHERE ic.index_owner = :1
ORDER BY ic.index_name, ic.column_position`

func (r *Reader) readIndexes(ctx context.Context, tables []catalog.Table) ([]catalog.Index, error) {
	rows, err := r.db.QueryContext(ctx, indexQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var indexes []catalog.Index
	for rows.Next() {
		var index catalog.Index
		var uniqueness, indexType string
		if err := rows.Scan(&index.Name, &index.TableName, &uniqueness, &indexType); err != nil {
			return nil, err
		}
		index.IsUnique = uniqueness == "UNIQUE"
		indexes = append(indexes, index)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	columns, err := r.readIndexColumns(ctx, keyColumnsOf(tables))
	if err != nil {
		return nil, err
	}
	for i := range indexes {
		parts := columns[indexes[i].Name]
		indexes[i].Parts = parts
		names := make([]string, 0, len(parts))
		for _, part := range parts {
			names = append(names, cmp.Or(part.Name, part.Expr))
		}
		indexes[i].Columns = names
	}
	return indexes, nil
}

// keyColumn is what decides how the catalog spells an index key over a column:
// the collation the column compares with, and whether its type has a time zone.
type keyColumn struct {
	collation string
	timeZone  bool
}

// keyColumnsOf maps each table to its visible columns, the lookup that tells a
// key over a column from a key a user wrote.
func keyColumnsOf(tables []catalog.Table) map[string]map[string]keyColumn {
	held := make(map[string]map[string]keyColumn, len(tables))
	for _, table := range tables {
		columns := make(map[string]keyColumn, len(table.Columns))
		for _, column := range table.Columns {
			columns[column.Name] = keyColumn{collation: column.EffectiveCollate, timeZone: strings.HasSuffix(column.DataType, "WITH TIME ZONE")}
		}
		held[table.Name] = columns
	}
	return held
}

// readIndexColumns reads the key parts of every index. columns are the visible
// columns of each table ([keyColumnsOf]).
func (r *Reader) readIndexColumns(ctx context.Context, columns map[string]map[string]keyColumn) (map[string][]catalog.IndexPart, error) {
	rows, err := r.db.QueryContext(ctx, indexColumnQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	parts := make(map[string][]catalog.IndexPart)
	for rows.Next() {
		var index, table, column, descend string
		var position sql.NullInt64
		var expression sql.NullString
		if err := rows.Scan(&index, &table, &column, &descend, &position, &expression); err != nil {
			return nil, err
		}
		part := r.indexPart(column, strings.TrimSpace(expression.String), columns[table])
		part.Desc = descend == "DESC"
		if name, whole := columnOf(part.Expr); whole && part.Desc {
			part.Name, part.Expr = name, ""
		}
		parts[index] = append(parts[index], part)
	}
	return parts, rows.Err()
}

// indexPart is the key the catalog lists under the column listed, with
// expression where it keeps one.
//
// Oracle lists a function-based key under a column it adds to the table for it,
// SYS_NC00004$, and the expression is what the key is. It lists one by the name
// of a virtual column where the table has one of the same expression, and by
// that of an extended statistic, SYS_STU..., where one exists, measured on
// 23.26.4. Some keys over a column are such expressions too: one over a column
// with a collation, which sorts by it (see [oraclecollation.SortKeyColumn]), and
// one over a TIMESTAMP WITH TIME ZONE column, which is SYS_EXTRACT_UTC of it. The
// key is then the column's own, so a declaration that names the column finds
// it, and StoredExpr keeps the expression for one that states it. A user's
// NLSSORT over a column that holds another collation is a function-based index
// like any other.
func (r *Reader) indexPart(listed, expression string, columns map[string]keyColumn) catalog.IndexPart {
	if expression == "" {
		return catalog.IndexPart{Name: listed}
	}
	stored := r.localExpression(expression)
	if _, visible := columns[listed]; visible || !strings.HasPrefix(listed, "SYS_") {
		return catalog.IndexPart{Name: listed, StoredExpr: stored}
	}
	if base, sort, sorted := oraclecollation.SortKeyColumn(listed, expression); sorted && strings.EqualFold(columns[base].collation, sort) {
		return catalog.IndexPart{Name: base, StoredExpr: stored}
	}
	if argument, ok := strings.CutPrefix(expression, "SYS_EXTRACT_UTC("); ok {
		if base, whole := columnOf(strings.TrimSuffix(argument, ")")); whole && columns[base].timeZone {
			return catalog.IndexPart{Name: base, StoredExpr: stored}
		}
	}
	return catalog.IndexPart{Expr: stored}
}

// columnOf names the column an expression is, where it is one column and
// nothing else. A descending key is listed under a hidden column whose
// expression is the column's name in quotes, as in "A", and the key is the
// column's own. An ascending key over a column is listed under the column, so
// an ascending one with such an expression was declared as another one: Oracle
// stores `CASE WHEN 1 = 1 THEN a END` as "A".
func columnOf(expression string) (name string, ok bool) {
	quoted := strings.TrimSpace(expression)
	if len(quoted) < 3 || quoted[0] != '"' || strings.IndexByte(quoted[1:], '"') != len(quoted)-2 {
		return "", false
	}
	return quoted[1 : len(quoted)-1], true
}

// sequenceQuery lists the sequences a declaration could have written.
//
// The NOT EXISTS is load-bearing. An identity column is backed by a sequence
// Oracle creates and owns -- ISEQ$$_73294 and friends -- and ALL_SEQUENCES
// lists it beside the declared ones with no column marking it generated.
// Reading those back made `schema inspect` report two sequences nobody wrote
// for a schema Ptah had just applied from a file that declares none, and the
// comparison would plan a DROP for each on every run.
//
// ALL_TAB_IDENTITY_COLS.SEQUENCE_NAME names exactly those, which is a fact
// about ownership rather than the ISEQ$$_ prefix, which is a naming convention.
const sequenceQuery = `
SELECT s.sequence_name, s.min_value, s.max_value, s.increment_by, s.cycle_flag, s.cache_size,
	       -- Oracle keeps no START WITH. last_number is the next value the
	       -- sequence will issue, rounded UP to the end of the cached block, so
	       -- for an unused sequence it IS the declared start and for a used one
	       -- it is at or beyond where the source stands. Describing it never
	       -- re-issues a value the source already handed out, which is the safe
	       -- direction (stokaro/ptah#2207).
	       s.last_number
FROM all_sequences s
WHERE s.sequence_owner = :1
  AND NOT EXISTS (
        SELECT 1 FROM all_tab_identity_cols i
        WHERE i.owner = s.sequence_owner AND i.sequence_name = s.sequence_name)
ORDER BY s.sequence_name`

func (r *Reader) readSequences(ctx context.Context) ([]catalog.Sequence, error) {
	rows, err := r.db.QueryContext(ctx, sequenceQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sequences []catalog.Sequence
	for rows.Next() {
		var (
			sequence   catalog.Sequence
			minValue   sql.NullString
			maxValue   sql.NullString
			increment  sql.NullString
			cycle      string
			cache      sql.NullString
			lastNumber sql.NullString
		)
		if err := rows.Scan(&sequence.Name, &minValue, &maxValue, &increment, &cycle, &cache, &lastNumber); err != nil {
			return nil, err
		}
		sequence.MinValue = numberPointer(minValue)
		sequence.MaxValue = numberPointer(maxValue)
		sequence.Increment = numberPointer(increment)
		sequence.Cache = numberPointer(cache)
		sequence.Start = numberPointer(lastNumber)
		sequence.Cycle = cycle == "Y"
		sequences = append(sequences, sequence)
	}
	return sequences, rows.Err()
}

// viewQuery reads the views the schema owns. TEXT is a LONG and holds the whole
// query. TEXT_VC beside it holds the first 4000 bytes, measured on 23.26: a
// body read from it differs from its declaration on every run, and a rollback
// written from it creates no view.
const viewQuery = `
SELECT v.view_name, v.text
FROM all_views v
WHERE v.owner = :1
ORDER BY v.view_name`

// namedCheckOptionQuery reads the names an author gave the check option of a
// view, WITH CHECK OPTION CONSTRAINT name. ALL_VIEWS keeps the option in the
// text and leaves the name out.
const namedCheckOptionQuery = `
SELECT v.table_name, v.constraint_name
FROM all_constraints v
WHERE v.owner = :1 AND v.constraint_type = 'V' AND v.generated = 'USER NAME'`

// readNamedCheckOptions maps each view whose check option has a name of the
// author's to that name.
func (r *Reader) readNamedCheckOptions(ctx context.Context) (map[string]string, error) {
	rows, err := r.db.QueryContext(ctx, namedCheckOptionQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := make(map[string]string)
	for rows.Next() {
		var view, name string
		if err := rows.Scan(&view, &name); err != nil {
			return nil, err
		}
		names[view] = name
	}
	return names, rows.Err()
}

// readViews reads the views the connected schema owns, each named without the
// schema, as [Reader.ReadSchemaContext] names every object of the account. The
// body is the text the author wrote, and a relation it qualifies keeps its
// schema.
//
// The text keeps the check option, which the model holds apart from the query.
// Left in the body, a view declared with the option differs from the one it
// created on every run. An option with a name of its own stays in the body,
// name included, as the SQL parser leaves it there: the model has no place for
// the name.
func (r *Reader) readViews(ctx context.Context) ([]catalog.View, []catalog.UnreadView, error) {
	named, err := r.readNamedCheckOptions(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows, err := r.db.QueryContext(ctx, viewQuery, r.schema)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var views []catalog.View
	var unread []catalog.UnreadView
	for rows.Next() {
		var view catalog.View
		var body sql.NullString
		if err := rows.Scan(&view.Name, &body); err != nil {
			return nil, nil, err
		}
		view.Body = strings.TrimSpace(body.String)
		if view.Body == "" {
			unread = append(unread, catalog.UnreadView{Schema: r.schema, Name: view.Name, Reason: "Oracle returned no view text"})
			continue
		}
		query, withCheck, _ := viewcheck.Split(view.Body, platform.Oracle)
		switch name := named[view.Name]; {
		case withCheck && name != "":
			view.Body += " CONSTRAINT " + sqlident.ModelIdent(platform.Oracle, sqlident.CatalogName(platform.Oracle, name))
		case withCheck:
			view.Body, view.CheckOption = query, "CASCADED"
		}
		views = append(views, view)
	}
	return views, unread, rows.Err()
}

// matViewQuery reads the materialized views the schema owns.
//
// QUERY is a LONG, so it is selected bare: NVL over it answers ORA-00932,
// expression is of data type CHAR, which is incompatible with expected data
// type LONG. That is the same shape DATA_DEFAULT has in columnQuery above.
const matViewQuery = `
SELECT m.mview_name, m.query
FROM all_mviews m
WHERE m.owner = :1
ORDER BY m.mview_name`

func (r *Reader) readMaterializedViews(ctx context.Context) ([]catalog.MaterializedView, error) {
	rows, err := r.db.QueryContext(ctx, matViewQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var views []catalog.MaterializedView
	for rows.Next() {
		var view catalog.MaterializedView
		var body sql.NullString
		if err := rows.Scan(&view.Name, &body); err != nil {
			return nil, err
		}
		view.Body = strings.TrimSpace(body.String)
		views = append(views, view)
	}
	return views, rows.Err()
}

// formatColumnType composes the spelling a declaration would have written.
//
// The catalog splits a type across four columns, and DATA_TYPE alone is not the
// type: a VARCHAR2(200) and a VARCHAR2(4000) both report VARCHAR2, and a
// NUMBER(10) and a bare NUMBER both report NUMBER. Reading only DATA_TYPE made
// `schema inspect` answer `type = NUMBER` for every integer column, which
// compares unequal to the NUMBER(10) the renderer writes -- so a schema Ptah
// had just applied read back as one needing a change to every column.
//
// A type Oracle spells with its own argument is answered by the default arm
// below rather than by a guard above the switch. Measured: a column declared
// TIMESTAMP reports DATA_TYPE `TIMESTAMP(6)` and one declared INTERVAL DAY TO
// SECOND reports `INTERVAL DAY(2) TO SECOND(6)`, and neither name appears in
// the arms that append anything, so both come back whole. A guard was written
// here first and removed: reverting it changed no answer, which is the
// definition of dead code.
func formatColumnType(dataType string, vectorInfo sql.NullString, charLength, precision, scale sql.NullInt64, charUsed string) string {
	switch dataType {
	case "VECTOR":
		// The catalog completes what a declaration left out and reports the
		// whole form here, so the declared side folds to the same spelling in
		// internal/oracletype. Without this the column reads back as a bare
		// VECTOR and never equals the declaration that built it.
		if vectorInfo.Valid && vectorInfo.String != "" {
			return vectorInfo.String
		}
		return dataType
	case "NUMBER", "FLOAT", "DECIMAL":
		if !precision.Valid {
			// A scale with no precision is NUMBER(*,s), which INTEGER is built as: it
			// holds no fraction, where a NUMBER that reports neither holds any.
			if dataType == "NUMBER" && scale.Valid {
				return fmt.Sprintf("NUMBER(*,%d)", scale.Int64)
			}
			return dataType
		}
		if scale.Valid && scale.Int64 != 0 {
			return fmt.Sprintf("%s(%d,%d)", dataType, precision.Int64, scale.Int64)
		}
		return fmt.Sprintf("%s(%d)", dataType, precision.Int64)
	case "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "RAW":
		if !charLength.Valid || charLength.Int64 == 0 {
			return dataType
		}
		if (dataType == "VARCHAR2" || dataType == "CHAR") && charUsed == "C" {
			return fmt.Sprintf("%s(%d CHAR)", dataType, charLength.Int64)
		}
		return fmt.Sprintf("%s(%d)", dataType, charLength.Int64)
	default:
		return dataType
	}
}

// markKeyColumns copies the constraint facts onto the columns they describe.
//
// IsPrimaryKey and IsUnique are derived fields on Column, and every reader
// here fills them from its constraint read rather than from a column flag,
// because no catalog carries them on the column.
//
// A primary key column is NOT NULL on Oracle whether or not the column says
// so, and the catalog reports both as NULLABLE = 'N'. They differ when the key
// goes: `id NUMBER(10) PRIMARY KEY` becomes nullable, while `id NUMBER(10) NOT
// NULL PRIMARY KEY` keeps the CHECK "ID" IS NOT NULL it holds beside the key.
// stated lists the columns that hold such a constraint, and a key column
// outside it is marked [catalog.Column.NotNullFromKey].
func markKeyColumns(schema *catalog.Database, stated map[string]map[string]bool) {
	primary := make(map[string]map[string]bool)
	unique := make(map[string]map[string]bool)
	for _, constraint := range schema.Constraints {
		target := unique
		switch constraint.Type {
		case "PRIMARY KEY":
			target = primary
		case "UNIQUE":
			// A column is unique when a key holds it alone, as the declared
			// side says it and the PostgreSQL and MySQL readers read it. A
			// column of a composite key is not unique by itself.
			if len(constraint.ColumnNames) != 1 {
				continue
			}
		default:
			continue
		}
		if target[constraint.TableName] == nil {
			target[constraint.TableName] = make(map[string]bool)
		}
		for _, column := range constraint.ColumnNames {
			target[constraint.TableName][column] = true
		}
	}
	for i := range schema.Tables {
		table := &schema.Tables[i]
		for j := range table.Columns {
			column := &table.Columns[j]
			column.IsPrimaryKey = primary[table.Name][column.Name]
			column.IsUnique = unique[table.Name][column.Name]
			column.NotNullFromKey = column.IsPrimaryKey && column.IsNullable == "NO" && !stated[table.Name][column.Name]
		}
	}
}

// assignDefault decides which of three fields DATA_DEFAULT belongs in.
//
// Oracle stores more than user defaults there, and reading it as one made a
// schema Ptah had just applied read back wrong in two ways at once:
//
//   - a virtual column reported `default = sql("\"size\"*2")` and nothing
//     saying it was generated, so a comparison would drop the generated-ness
//     and write the expression as an ordinary default;
//   - an identity column reported
//     `default = sql("\"PTAH\".\"ISEQ$$_73294\".nextval")`, naming the
//     sequence Oracle created for it -- a default nobody declared, whose name
//     is different in every database, so no two catalogs would ever compare
//     equal.
//
// VIRTUAL_COLUMN and IDENTITY_COLUMN separate the three cases, and in both of
// those two the value is Oracle's own bookkeeping rather than a declaration.
func assignDefault(column *catalog.Column, identity, virtual bool, def sql.NullString) {
	value := defaultPointer(def)
	switch {
	case virtual:
		column.GeneratedExpression = value
		column.GeneratedKind = "VIRTUAL"
	case identity:
		// IsAutoIncrement and IdentityGeneration already carry this fact.
	default:
		column.ColumnDefault = value
	}
}

// identityGeneration spells ALL_TAB_IDENTITY_COLS.GENERATION_TYPE the way the
// catalog records it: "ALWAYS", "BY_DEFAULT", or "" for a column that is not an
// identity. Oracle writes the second one with a space.
//
// GENERATED BY DEFAULT ON NULL reports BY DEFAULT here, measured on 23.26, and
// it accepts an explicit value like BY DEFAULT does, so the ON NULL half does
// not change the answer.
//
// A value this function does not know is left empty rather than guessed. An
// empty generation on an identity column reads as "not known", which no caller
// takes for "rejects explicit inserts".
func identityGeneration(value sql.NullString) string {
	switch strings.ToUpper(strings.TrimSpace(value.String)) {
	case "ALWAYS":
		return "ALWAYS"
	case "BY DEFAULT":
		return "BY_DEFAULT"
	default:
		return ""
	}
}

func constraintTypeWord(kind string) string {
	switch kind {
	case "P":
		return "PRIMARY KEY"
	case "U":
		return "UNIQUE"
	case "R":
		return "FOREIGN KEY"
	case "C":
		return "CHECK"
	default:
		return kind
	}
}

// nullableWord translates Oracle's Y/N into the YES/NO every other reader here
// records.
func nullableWord(nullable string) string {
	if nullable == "Y" {
		return "YES"
	}
	return "NO"
}

// initiallyWord translates DEFERRED/IMMEDIATE into the lower-case spelling the
// AST carries.
func initiallyWord(deferred string) string {
	switch deferred {
	case "DEFERRED":
		return "deferred"
	case "IMMEDIATE":
		return "immediate"
	default:
		return ""
	}
}

// numberPointer converts an Oracle NUMBER that this model stores as an int64,
// and answers nil for one that does not fit.
//
// The bounds are not hypothetical. A sequence created with no MAXVALUE gets
// Oracle's default of 10^28 - 1, and ALL_SEQUENCES reports it in full:
// 9999999999999999999999999999. Scanning that straight into an int64 fails --
// `converting driver.Value type string to a int64: value out of range` -- which
// is how the first live read of a schema Ptah had just applied ended.
//
// Answering nil says "this model does not carry a bound here", which is true,
// rather than a clamped number, which would be a bound nobody declared and
// which a comparison would then plan an ALTER to reach.
func numberPointer(value sql.NullString) *int64 {
	if !value.Valid {
		return nil
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(value.String), 10, 64)
	if err != nil {
		return nil
	}
	return &parsed
}

func intPointer(value sql.NullInt64) *int {
	if !value.Valid {
		return nil
	}
	converted := int(value.Int64)
	return &converted
}

// defaultPointer trims what Oracle stores behind a column default: a newline,
// and the NUL bytes of a default copied from a domain.
//
// DATA_DEFAULT is a LONG holding the text exactly as it was parsed, which for
// `DEFAULT 0` is "0" and for a default written on its own line carries the
// newline with it. A trailing newline is not part of the expression and would
// make every comparison against a declared default report a difference.
//
// Measured on 23.26.4: a column typed by a domain that an earlier session
// created holds the domain's default in four times its length, `5` as the 5 and
// three NUL bytes. Where the session that created the domain creates the table,
// it holds the text alone.
func defaultPointer(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	trimmed := strings.TrimSpace(strings.TrimRight(value.String, "\x00"))
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

// Columns and attributes use the same schema and quoting rules as
// routine signatures. XMLTYPE has a built-in public synonym.
func (r *Reader) objectTypeName(name, owner, modifier string) string {
	var typ string
	if name == "XMLTYPE" && owner == "SYS" {
		typ = "XMLTYPE"
	} else {
		typ = oracleroutine.TypeName("", owner, name, "", r.schema)
	}
	if strings.TrimSpace(modifier) == "REF" {
		return "REF " + typ
	}
	return typ
}
