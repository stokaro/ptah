package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dbschema/mysql/catalogtext"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/mysqlenum"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/mysqlsystemdb"
	"ptah.run/internal/normalize"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/sqlrunner"
	"ptah.run/internal/viewcolumns"
)

// Reader reads schema information from MySQL/MariaDB databases
type Reader struct {
	db sqlrunner.Runner
	// caps is the target's capability set, or nil where the caller has none.
	// Nil is not "no capabilities": it means the reader asks the catalog and
	// reads the shape off the answer, which is what every caller did before
	// stokaro/ptah#916 gave this reader a set.
	caps capability.Capabilities
	// databases are the databases a whole-server read covers, as
	// [Reader.SetSchemas] named them; nil is every user database.
	databases []string
	// folding is how the server compares names, as [Reader.SetNameFolding]
	// gave it.
	folding catalog.NameFolding
}

// SetSchemas names the databases a whole-server read covers, from a
// connection that selected no database. A nil or empty list is every user
// database; see [mysqlsystemdb.IsMySQLSystemDatabase].
//
// A connection that selected a database reads that database and nothing else,
// whatever the list says. The pinned community binary v1.3.0 does the same:
// measured on MySQL 8.4.11, `schema inspect -u mysql://host/r1 --schema r3`
// describes r1.
func (r *Reader) SetSchemas(names []string) {
	r.databases = slices.Clone(names)
}

type checkConstraintClauses struct {
	byTableName map[constraintKey]string
	byName      map[string]string
	columnLevel map[constraintKey]bool
}

// expressionForm is how the server writes an expression in
// information_schema.CHECK_CONSTRAINTS.CHECK_CLAUSE and in
// information_schema.COLUMNS.GENERATION_EXPRESSION.
type expressionForm uint8

const (
	// expressionsEscaped is MySQL's: the expression is escaped and encoded
	// once more than SQL, as [catalogtext.SQL] says. Measured on MySQL
	// 8.4.13 and 26.10, `CHECK (c <> 'it''s')` reports
	// `(`c` <> _utf8mb4\'it\\\'s\')`, where SHOW CREATE TABLE prints
	// `(`c` <> _utf8mb4'it\'s')`. A session under NO_BACKSLASH_ESCAPES reads
	// the same clause.
	expressionsEscaped expressionForm = iota
	// expressionsAsSQL is MariaDB's: the expression is SQL. Measured on MariaDB
	// 11.8.9, the same CHECK reports `` `c` <> 'it\'s' ``, and on MariaDB 12.3
	// `GENERATED ALWAYS AS (concat(c, 'it''s', 'é'))` reports
	// ``concat(`c`,'it\'s','é')``. TiDB 8.5.8 reports SQL as well, here and in
	// STATISTICS.EXPRESSION.
	expressionsAsSQL
)

// expressions answers how the server the account is on writes CHECK_CLAUSE
// and GENERATION_EXPRESSION.
func (a sessionAccount) expressions() expressionForm {
	if a.mariaDB || a.tidb {
		return expressionsAsSQL
	}
	return expressionsEscaped
}

// sql answers an expression the catalog reported in form as SQL.
func (form expressionForm) sql(expression string) string {
	if form == expressionsEscaped {
		return catalogtext.SQL(expression)
	}
	return expression
}

// constraintKey identifies one constraint within a read.
//
// The TYPE is part of the identity because MySQL and MariaDB let two
// constraints on one table share a name -- `CONSTRAINT same UNIQUE (a)` beside
// `CONSTRAINT same FOREIGN KEY (a)` is accepted by both, and their catalogs
// report two rows. Keyed by table and name alone the second one landed on the
// first, so a live schema came back with the foreign key gone
// (stokaro/ptah#2774).
type constraintKey struct {
	table          string
	name           string
	constraintType string
}

type tableColumnKey struct {
	table  string
	column string
}

// indexKey groups the information_schema.STATISTICS rows that belong to one
// key. MySQL scopes an index name to its table, so the table is part of the
// identity.
type indexKey struct {
	table string
	index string
}

// NewMySQLReader creates a MySQL schema reader. It reads the database the
// session has selected, which each read asks the server for.
func NewMySQLReader(db sqlrunner.Runner) *Reader {
	return NewMySQLReaderWithCapabilities(db, capability.Capabilities{})
}

// NewMySQLReaderWithCapabilities creates a MySQL schema reader that knows the
// shape of the target's catalog. Pass nil to keep the sniffing behavior: the
// set only decides which spelling of a catalog read is attempted first, and
// every fallback stays in place either way (stokaro/ptah#916).
func NewMySQLReaderWithCapabilities(db sqlrunner.Runner, caps capability.Capabilities) *Reader {
	return &Reader{db: db, caps: caps}
}

// ReadSchema is [Reader.ReadSchemaContext] under context.Background(), the
// context-free half of the pair [catalog.SchemaReader] declares. Prefer the
// Context form: only it can be told to stop.
func (r *Reader) ReadSchema() (*catalog.Database, error) {
	return r.ReadSchemaContext(context.Background())
}

// ReadSchemaContext reads the complete schema from MySQL/MariaDB.
//
// A connection that selected a database describes that database, and its
// objects carry no schema: the connection's database is the one an unqualified
// name means. A connection that selected none describes the whole server, every
// user database or the ones [Reader.SetSchemas] named, and every object carries
// the database it is in (stokaro/ptah#3789).
//
// A read marked [readscope.Snapshot] that could not read the roles, their
// grants and their memberships refuses rather than describing the database
// without them ([readscope.SnapshotIncomplete]).
func (r *Reader) ReadSchemaContext(ctx context.Context) (*catalog.Database, error) {
	schema, account, err := r.readSchema(ctx)
	if err != nil || !readscope.IsSnapshot(ctx) {
		return schema, err
	}
	if err := snapshotRefusal(account.dialect(), schema); err != nil {
		return nil, err
	}
	return schema, nil
}

// snapshotRefusal refuses a read whose roles, grants and memberships the
// server would not show the account. The account needs SELECT on the mysql
// database, which the privilege views check before they list another
// grantee ([Reader.readRolesInto]). engine is the server the connection
// reached, mysql or mariadb, which the error names.
func snapshotRefusal(engine string, schema *catalog.Database) error {
	record, ok := schema.NotDescribed.Limit(coverage.Role)
	if !ok || record.Reason != coverage.NotInspected {
		return nil
	}
	return readscope.SnapshotIncomplete(engine, []readscope.UnreadPart{{
		Part: "the roles, their grants and their memberships", Reason: "the account may not read the mysql database",
		Grant: "SELECT on mysql.*",
	}})
}

// readSchema is [Reader.ReadSchemaContext] without the snapshot refusal. It
// returns the account the session runs as beside the schema, since the
// refusal names the server that account is on.
func (r *Reader) readSchema(ctx context.Context) (*catalog.Database, sessionAccount, error) {
	var selected sql.NullString
	if err := r.db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&selected); err != nil {
		return nil, sessionAccount{}, fmt.Errorf("failed to get database name: %w", err)
	}
	account, err := r.readSessionAccount(ctx)
	if err != nil {
		return nil, sessionAccount{}, err
	}
	schema, err := r.readSchemaAs(ctx, account, selected)
	return schema, account, err
}

// readSchemaAs is [Reader.readSchema] for the session's account and the
// database it selected, if any.
func (r *Reader) readSchemaAs(ctx context.Context, account sessionAccount, selected sql.NullString) (*catalog.Database, error) {
	defaults, aliases, err := r.ReadCharsetFacts(ctx)
	if err != nil {
		return nil, err
	}
	if !selected.Valid {
		server, err := r.readServer(ctx, account)
		if err != nil {
			return nil, err
		}
		server.CharsetDefaultCollations, server.CharsetAliases = defaults, aliases
		if err := r.refuseNamesakes(ctx, account.dialect(), server); err != nil {
			return nil, err
		}
		return server, nil
	}
	schema, err := r.readDatabase(ctx, account, selected.String, selected.String, referencedOutside(selected.String))
	if err != nil {
		return nil, err
	}
	schema.CharsetDefaultCollations, schema.CharsetAliases = defaults, aliases
	schema.CurrentDatabase = selected.String
	// The server sets both variables whenever the session's database changes,
	// so they describe the selected database without a lookup by its name.
	if err := r.db.QueryRowContext(ctx, "SELECT @@character_set_database, @@collation_database").
		Scan(&schema.CurrentCharset, &schema.CurrentCollate); err != nil {
		return nil, fmt.Errorf("failed to read the database's character set: %w", err)
	}
	if err := r.refuseNamesakes(ctx, account.dialect(), schema); err != nil {
		return nil, err
	}
	// Roles and their grants are read only where the preset claims them, the
	// same gate the ClickHouse reader uses. mysql.user and mysql.tables_priv
	// need a privilege reading a table does not, so an account without it must
	// not lose the whole description over an object kind the schema may not
	// even declare.
	if r.caps.Has(capability.RoleManagement) {
		if err := r.readRolesInto(ctx, account, schema, []string{selected.String}); err != nil {
			return nil, err
		}
	}
	// The privileges on routines are read whatever the preset says about
	// roles: the DROP that replaces a routine takes a user's as well.
	if err := r.readRoutinePrivilegesInto(ctx, account, schema, []string{selected.String}); err != nil {
		return nil, err
	}
	return schema, nil
}

// ReadCharsetFacts reads the collation the server gives each character set
// named without a collation, keyed by the character set in lower case, and
// the character set utf8 names in this session; see
// [catalog.Database.CharsetDefaultCollations] and
// [catalog.Database.CharsetAliases]. The alias is asked of the server rather
// than read from a setting, so it holds whatever decides it: MariaDB's
// old_mode, or the alias MySQL fixes. It needs no selected database, and a
// read of the schema reports the same facts; a caller that predicts a table
// for this server without reading a schema, such as a diff of two schema
// files against a dev database, asks for them alone.
func (r *Reader) ReadCharsetFacts(ctx context.Context) (defaults, aliases map[string]string, err error) {
	rows, err := r.db.QueryContext(ctx, "SELECT CHARACTER_SET_NAME, DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS")
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read character sets: %w", err)
	}
	defer rows.Close()
	defaults = make(map[string]string)
	for rows.Next() {
		var charset, collation string
		if err := rows.Scan(&charset, &collation); err != nil {
			return nil, nil, fmt.Errorf("failed to read character sets: %w", err)
		}
		defaults[strings.ToLower(charset)] = collation
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to read character sets: %w", err)
	}
	if err := r.readUTF8MB4Default(ctx, defaults); err != nil {
		return nil, nil, err
	}
	var utf8 string
	if err := r.db.QueryRowContext(ctx, "SELECT CHARSET(CONVERT('' USING utf8))").Scan(&utf8); err != nil {
		return nil, nil, fmt.Errorf("failed to read the character set utf8 names: %w", err)
	}
	return defaults, map[string]string{"utf8": strings.ToLower(utf8)}, nil
}

// readUTF8MB4Default replaces the default collation of utf8mb4 in defaults
// with MySQL's default_collation_for_utf8mb4 where the session has the
// variable. A table or a column that names utf8mb4 and no collation takes that
// variable's value, while information_schema.CHARACTER_SETS keeps reporting
// utf8mb4_0900_ai_ci. MariaDB has no such variable, and its CHARACTER_SETS
// reports what its character_set_collations selects, so the query answers no
// row there and defaults stays as read.
func (r *Reader) readUTF8MB4Default(ctx context.Context, defaults map[string]string) error {
	rows, err := r.db.QueryContext(ctx, "SHOW SESSION VARIABLES LIKE 'default_collation_for_utf8mb4'")
	if err != nil {
		return fmt.Errorf("failed to read the default collation of utf8mb4: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, collation string
		if err := rows.Scan(&name, &collation); err != nil {
			return fmt.Errorf("failed to read the default collation of utf8mb4: %w", err)
		}
		if collation != "" {
			defaults["utf8mb4"] = collation
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read the default collation of utf8mb4: %w", err)
	}
	return nil
}

// readServer describes the databases a whole-server read covers, each under
// its own name, and the server's roles once.
func (r *Reader) readServer(ctx context.Context, account sessionAccount) (*catalog.Database, error) {
	databases, err := r.serverDatabases(ctx)
	if err != nil {
		return nil, err
	}
	server := &catalog.Database{Schemas: databases}
	names := make([]string, 0, len(databases))
	for _, database := range databases {
		part, err := r.readDatabase(ctx, account, database.Name, "", referencedDatabase)
		if err != nil {
			return nil, fmt.Errorf("database %s: %w", database.Name, err)
		}
		inDatabase(part, database.Name)
		if err := mergeDatabaseCoverage(server, part, database.Name, account.dialect()); err != nil {
			return nil, fmt.Errorf("database %s: feature coverage: %w", database.Name, err)
		}
		server.Tables = append(server.Tables, part.Tables...)
		server.Enums = append(server.Enums, part.Enums...)
		server.Indexes = append(server.Indexes, part.Indexes...)
		server.Constraints = append(server.Constraints, part.Constraints...)
		server.Views = append(server.Views, part.Views...)
		server.Triggers = append(server.Triggers, part.Triggers...)
		server.Functions = append(server.Functions, part.Functions...)
		server.CurrentAccount = cmp.Or(server.CurrentAccount, part.CurrentAccount)
		server.Sequences = append(server.Sequences, part.Sequences...)
		server.UnmodeledObjects = append(server.UnmodeledObjects, part.UnmodeledObjects...)
		names = append(names, database.Name)
	}
	if r.caps.Has(capability.RoleManagement) {
		if err := r.readRolesInto(ctx, account, server, names); err != nil {
			return nil, err
		}
	}
	if err := r.readRoutinePrivilegesInto(ctx, account, server, names); err != nil {
		return nil, err
	}
	return server, nil
}

// serverDatabases lists the user databases a whole-server read covers, by
// name, with the character set and collation each was created with. A name
// [Reader.SetSchemas] gave that the server does not hold is left out, as the
// pinned community binary leaves it out: `--schema nope` describes
// nothing and succeeds.
//
// The names are matched here, as the server compares database names
// ([mysqlname.Names]): byte for byte where lower_case_table_names is 0, and
// lower-cased where it is 1 or 2. A name condition in the query does not
// follow that rule on MariaDB, whose answer depends on the case and the order
// of the values. Measured on MariaDB 11.8.9 and 12.3.3: with
// lower_case_table_names=0 and the database sales, `SCHEMA_NAME IN ('Sales',
// 'sales')` and `= 'Sales'` find no row, while `IN ('sales', 'Sales')` finds
// sales and `IN ('Sales', 'app')` finds app and sales. With the condition in
// the query, a document declaring Sales leaves sales out of the read, so the
// plan does not drop it and `--exclude sales.t` matches nothing.
func (r *Reader) serverDatabases(ctx context.Context) ([]catalog.Schema, error) {
	query := `
		SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME
		FROM information_schema.SCHEMATA
		WHERE ` + mysqlsystemdb.MySQLUserDatabasesPredicate("SCHEMA_NAME") + `
		ORDER BY SCHEMA_NAME`
	covered, err := r.coveredDatabases(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to list databases: %w", err)
	}
	defer rows.Close()
	var databases []catalog.Schema
	for rows.Next() {
		var database catalog.Schema
		if err := rows.Scan(&database.Name, &database.Charset, &database.Collate); err != nil {
			return nil, fmt.Errorf("failed to list databases: %w", err)
		}
		if covered(database.Name) {
			databases = append(databases, database)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to list databases: %w", err)
	}
	return databases, nil
}

// coveredDatabases answers whether a whole-server read covers the database
// the server holds as name: every user database where [Reader.SetSchemas]
// named none, and otherwise one a name it gave names as the server compares
// database names.
func (r *Reader) coveredDatabases(ctx context.Context) (func(name string) bool, error) {
	if len(r.databases) == 0 {
		return func(string) bool { return true }, nil
	}
	var folds bool
	if err := r.db.QueryRowContext(ctx, mysqlname.FoldsNamesQuery).Scan(&folds); err != nil {
		return nil, fmt.Errorf("failed to read how the server compares database names: %w", err)
	}
	names := mysqlname.NamesOf(folds)
	return func(name string) bool {
		return slices.ContainsFunc(r.databases, func(requested string) bool { return names.Same(requested, name) })
	}, nil
}

// inDatabase names database as the schema of every object part holds that
// does not name one, and as the referenced schema of every foreign key that
// references a table of the same database.
func inDatabase(part *catalog.Database, database string) {
	for i := range part.Tables {
		part.Tables[i].Schema = cmp.Or(part.Tables[i].Schema, database)
	}
	for i := range part.Enums {
		part.Enums[i].Schema = cmp.Or(part.Enums[i].Schema, database)
	}
	for i := range part.Indexes {
		part.Indexes[i].Schema = cmp.Or(part.Indexes[i].Schema, database)
	}
	for i := range part.Constraints {
		constraint := &part.Constraints[i]
		constraint.Schema = cmp.Or(constraint.Schema, database)
		if constraint.ForeignTable != nil {
			constraint.ForeignSchema = cmp.Or(constraint.ForeignSchema, database)
		}
	}
	for i := range part.Views {
		part.Views[i].Schema = cmp.Or(part.Views[i].Schema, database)
	}
	for i := range part.Triggers {
		part.Triggers[i].Schema = cmp.Or(part.Triggers[i].Schema, database)
	}
	for i := range part.Functions {
		part.Functions[i].Schema = cmp.Or(part.Functions[i].Schema, database)
	}
	for i := range part.Sequences {
		part.Sequences[i].Schema = cmp.Or(part.Sequences[i].Schema, database)
	}
	for i := range part.UnmodeledObjects {
		part.UnmodeledObjects[i].Schema = cmp.Or(part.UnmodeledObjects[i].Schema, database)
	}
}

// foreignSchemaRule answers the schema a foreign key records for the database
// its referenced table is in.
type foreignSchemaRule func(referenced string) string

// referencedDatabase is the rule of a whole-server read, which needs the
// database to tell `r1.u` from `r2.u`.
func referencedDatabase(referenced string) string { return referenced }

// referencedOutside is the rule of a read of one database, database. A table
// of that database is one of the description's own and carries no schema, as
// every object the read describes carries none. A table of another database
// keeps that database's name.
//
// Reading every referenced table as one of its own would turn a key into
// `crm`.`customers` into a key into a `customers` the description does not
// hold, which the renderer refuses as a reference to an unknown table
// (stokaro/ptah#3891). The names are compared exactly, as the catalog reports
// both: REFERENCED_TABLE_SCHEMA and DATABASE() spell one database alike.
func referencedOutside(database string) foreignSchemaRule {
	return func(referenced string) string {
		if referenced == database {
			return ""
		}
		return referenced
	}
}

// readDatabase describes one database, dbName, recording referenced schemas
// by foreignSchema, and refuses a description the account could not see all of.
// current is dbName where the connection selected it, so its objects carry no
// schema, and "" where the read describes the server and names each object's
// database.
func (r *Reader) readDatabase(
	ctx context.Context,
	account sessionAccount,
	dbName, current string,
	foreignSchema foreignSchemaRule,
) (*catalog.Database, error) {
	schema := &catalog.Database{}

	// Before the first catalog query: an account that holds a grant on one table
	// is refused some of what follows outright, with an answer that names no
	// privilege.
	if !account.listsEveryTable(dbName) && needsListing(ctx) {
		if err := r.refuseUnseenObjects(ctx, account, dbName, schema, nil); err != nil {
			return nil, err
		}
	}

	// Read tables
	tableCatalog, err := r.readTables(ctx, dbName, current, account)
	if err != nil {
		return nil, fmt.Errorf("failed to read tables: %w", err)
	}
	versioned, err := settleSystemVersionedTables(ctx, account.dialect(), dbName, current, tableCatalog.tables)
	if err != nil {
		return nil, err
	}
	schema.Tables = localColumnDefaults(tableCatalog.tables, account.dialect(), current)

	// MySQL stores enums as column types.
	schema.Enums = columnEnums(schema.Tables)

	// Read indexes
	indexes, err := r.readIndexes(ctx, dbName, account.expressions())
	if err != nil {
		return nil, fmt.Errorf("failed to read indexes: %w", err)
	}
	schema.Indexes = account.keyExpressionsGrouped(indexes)
	definitions := tableDefinitions{database: dbName, current: current, dialect: account.dialect(), ddl: make(map[string]string)}
	primaryBlockSizes, err := r.readIndexBlockSizes(ctx, definitions, schema)
	if err != nil {
		return nil, fmt.Errorf("failed to read index block sizes: %w", err)
	}

	// Read constraints
	constraints, err := r.readConstraints(ctx, account, dbName, foreignSchema)
	if err != nil {
		return nil, fmt.Errorf("failed to read constraints: %w", err)
	}
	constraints, err = r.withHiddenForeignKeys(ctx, account, dbName, foreignSchema, constraints)
	if err != nil {
		return nil, fmt.Errorf("failed to read constraints: %w", err)
	}
	schema.Constraints = constraints

	views, err := r.readViews(ctx, account, dbName, tableCatalog.columns)
	if err != nil {
		return nil, fmt.Errorf("failed to read views: %w", err)
	}
	schema.Views = localViewBodies(views.views, account.dialect(), current)

	triggers, err := r.readTriggers(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("failed to read triggers: %w", err)
	}
	schema.Triggers = triggers

	routines, err := r.readFunctions(ctx, account.dialect(), dbName)
	if err != nil {
		return nil, fmt.Errorf("failed to read functions: %w", err)
	}
	schema.Functions = routines.functions
	// An empty database still needs the account to check an explicit
	// DEFINER on the first trigger, routine or view.
	schema.CurrentAccount = cmp.Or(routines.currentAccount, views.currentAccount, account.name)

	// Read only where the preset claims the object. MySQL answers a sequence
	// question with a syntax error rather than an empty result, so asking
	// unconditionally would fail the whole description on the engine that has
	// none (stokaro/ptah#1759).
	sequences, err := r.readSequences(ctx, dbName)
	if err != nil {
		return nil, err
	}
	schema.Sequences = sequences

	if err := r.refuseUnseenObjects(ctx, account, dbName, schema, routines.hidden); err != nil {
		return nil, err
	}
	if err := r.readStoredBodies(ctx, account, dbName, current, schema); err != nil {
		return nil, err
	}

	events, err := r.readEvents(ctx, account, dbName)
	if err != nil {
		return nil, err
	}
	schema.UnmodeledObjects = slices.Concat(versioned, events, views.unnamed)
	if err := r.readTableDefinitions(ctx, account, definitions, schema); err != nil {
		return nil, err
	}
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, tableCatalog.storageNotes...)

	// Reconcile per-column flags after all catalog metadata is loaded.
	// information_schema.STATISTICS carries primary-key membership even when
	// MariaDB hides TABLE_CONSTRAINTS from a SELECT-only account. Its NON_UNIQUE
	// value is also authoritative for unique indexes. Deriving these flags after
	// the catalog read avoids lossy per-column metadata. This pass keys by table
	// name alone, so it runs over one database at a time.
	enhanceTablesWithPrimaryKeys(schema.Tables, schema.Constraints, schema.Indexes)
	reconcileColumnUniqueness(schema)
	carryPrimaryKeyMethod(schema)
	if err := carryPrimaryKeyOptions(schema, primaryBlockSizes); err != nil {
		return nil, err
	}

	return schema, nil
}

// readTableDefinitions completes schema with what the server states in the
// definition of a table and in no catalog: its partitioning, the clauses of a
// secondary engine on MySQL 8.0.16, and what TiDB adds.
func (r *Reader) readTableDefinitions(
	ctx context.Context, account sessionAccount, definitions tableDefinitions, schema *catalog.Database,
) error {
	partitioned, err := r.readPartitions(ctx, definitions, schema)
	if err != nil {
		return err
	}
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, partitioned...)
	if err := r.recordSecondaryClauses(ctx, account, definitions, schema); err != nil {
		return err
	}
	return r.readTiDBTables(ctx, account, definitions, schema)
}

// carryPrimaryKeyMethod puts the access method the server reports for each
// table's PRIMARY index on the table's PRIMARY KEY constraint, which is where
// a comparison reads a key. Only HASH is carried, as for any other index; see
// [mysqlindex.Method]. MariaDB 11.8.9 reports INDEX_TYPE HASH for `PRIMARY KEY
// (id) USING HASH` and prints the clause back, and MySQL 8.4.11 reports BTREE
// on InnoDB (stokaro/ptah#3853).
func carryPrimaryKeyMethod(schema *catalog.Database) {
	methods := make(map[string]string)
	for _, index := range schema.Indexes {
		if method := mysqlindex.Method(index.Method); index.IsPrimary && method != "" {
			methods[index.TableName] = method
		}
	}
	for i := range schema.Constraints {
		constraint := &schema.Constraints[i]
		if method, ok := methods[constraint.TableName]; ok && constraint.Type == "PRIMARY KEY" {
			constraint.UsingMethod = &method
		}
	}
}

type tableRead struct {
	tables       []catalog.Table
	columns      map[string][]catalog.Column
	storageNotes []catalog.UnmodeledObject
}

// readTables reads all tables and their columns using bulk information_schema
// queries.
func (r *Reader) readTables(
	ctx context.Context,
	dbName, current string,
	account sessionAccount,
) (tableRead, error) {
	columnsByTable, err := r.readColumnsByTable(ctx, dbName, current, account)
	if err != nil {
		return tableRead{}, fmt.Errorf("failed to read columns: %w", err)
	}

	query := `
		SELECT TABLE_NAME, TABLE_TYPE, COALESCE(TABLE_COMMENT, ''), COALESCE(TABLE_COLLATION, ''), COALESCE(ROW_FORMAT, ''),
		       COALESCE(ENGINE, ''), @@default_storage_engine,
		       COALESCE(CREATE_OPTIONS, '')
		FROM information_schema.TABLES
		WHERE ` + mysqlname.SameDatabase("TABLE_SCHEMA", "?") + `
		AND TABLE_TYPE IN ('BASE TABLE', '` + systemVersionedTableType + `')
		AND TABLE_NAME NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY TABLE_NAME`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return tableRead{}, err
	}
	defer rows.Close()

	result := tableRead{columns: columnsByTable}
	for rows.Next() {
		var table catalog.Table
		var engine, fallback, options string
		if err := rows.Scan(&table.Name, &table.Type, &table.Comment, &table.Collate, &table.RowFormat, &engine, &fallback, &options); err != nil {
			return tableRead{}, err
		}
		table.Charset = charsetOfCollation(table.Collate)
		if table.Facets, err = mysqlschema.ObserveStorage(table.Facets, table.Charset, engine, fallback); err != nil {
			return tableRead{}, fmt.Errorf("table %s: %w", table.Name, err)
		}
		notes, err := noteTableStorage(&table, options)
		if err != nil {
			return tableRead{}, err
		}
		result.storageNotes = append(result.storageNotes, notes...)
		table.Columns = inheritTableCollation(columnsByTable[table.Name], table.Collate)
		result.tables = append(result.tables, table)
	}
	if err := rows.Err(); err != nil {
		return tableRead{}, err
	}

	return result, nil
}

// inheritTableCollation leaves a column's Collate empty where it is the
// table's default collation. A character column the author gave no COLLATE
// takes that default, and so does one that restated it: COLUMNS reports the
// table's collation for both, and nothing in information_schema tells them
// apart. EffectiveCollate keeps the name either way.
//
// The comparison runs here rather than in a join of COLUMNS with TABLES,
// because information_schema compares table names case-insensitively on
// MariaDB: `users` and `Users` in one database would each take both tables'
// columns.
func inheritTableCollation(columns []catalog.Column, tableCollation string) []catalog.Column {
	for i := range columns {
		if strings.EqualFold(columns[i].Collate, tableCollation) {
			columns[i].Collate = ""
		}
	}
	return columns
}

// charsetOfCollation names the character set a collation belongs to.
// information_schema.TABLES carries only TABLE_COLLATION, and every
// collation on both engines is spelled `<charset>_<rest>` except the one
// named `binary`, whose character set is also `binary`.
func charsetOfCollation(collation string) string {
	charset, _, _ := strings.Cut(collation, "_")
	return charset
}

func (r *Reader) readColumnsByTable(
	ctx context.Context,
	dbName, current string,
	account sessionAccount,
) (map[string][]catalog.Column, error) {
	srs := "NULL"
	if !account.mariaDB && !account.tidb && mysqlgrants.HasRoles(account.version) {
		srs = "SRS_ID"
	}
	query := `
		SELECT
			TABLE_NAME,
			COLUMN_NAME,
			DATA_TYPE,
			COLUMN_TYPE,
			IS_NULLABLE,
			COLUMN_DEFAULT,
			CHARACTER_MAXIMUM_LENGTH,
			NUMERIC_PRECISION,
			NUMERIC_SCALE,
			ORDINAL_POSITION,
			CHARACTER_SET_NAME,
			COLLATION_NAME,
			EXTRA,
			GENERATION_EXPRESSION,
			COLUMN_COMMENT,
			` + srs + `
		FROM information_schema.COLUMNS
		WHERE ` + mysqlname.SameDatabase("TABLE_SCHEMA", "?") + `
		AND TABLE_NAME NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY TABLE_NAME, ORDINAL_POSITION`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columnsByTable := make(map[string][]catalog.Column)
	var unread []columnAttribute
	for rows.Next() {
		var col catalog.Column
		var tableName string
		var defaultValue sql.NullString
		var characterMaxLength, numericPrecision, numericScale sql.NullInt64
		var charset, collate, extra, generatedExpression sql.NullString
		var comment sql.NullString
		var srsID sql.NullInt64

		err := rows.Scan(
			&tableName,
			&col.Name,
			&col.DataType,
			&col.ColumnType,
			&col.IsNullable,
			&defaultValue,
			&characterMaxLength,
			&numericPrecision,
			&numericScale,
			&col.OrdinalPosition,
			&charset,
			&collate,
			&extra,
			&generatedExpression,
			&comment,
			&srsID,
		)
		if err != nil {
			return nil, err
		}
		unread = append(unread, protectedColumnAttributes(tableName, col.Name, extra.String, srsID)...)
		if col.ColumnType != "" {
			col.DataType = col.ColumnType
		}
		// MySQL and MariaDB report a column with no comment as the empty
		// string rather than NULL, so there is nothing to distinguish "no
		// comment" from "a comment somebody set to nothing" -- and the second
		// is not a state the engines keep. Assigning unconditionally is
		// therefore the same thing, and reads as though it were not.
		col.Comment = comment.String

		if err := applyMySQLColumnMetadata(
			&col,
			account.defaultLiterals(),
			account.expressions(),
			defaultValue,
			characterMaxLength,
			numericPrecision,
			numericScale,
			charset,
			collate,
			extra,
			generatedExpression,
		); err != nil {
			return nil, fmt.Errorf("column %s.%s: %w", tableName, col.Name, err)
		}
		columnsByTable[tableName] = append(columnsByTable[tableName], col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if err := refuseProtectedColumnAttributes(ctx, account.dialect(), dbName, current, unread); err != nil {
		return nil, err
	}
	return columnsByTable, nil
}

func applyMySQLColumnMetadata(
	col *catalog.Column,
	literals defaultLiterals,
	expressions expressionForm,
	defaultValue sql.NullString,
	characterMaxLength,
	numericPrecision,
	numericScale sql.NullInt64,
	charset,
	collate,
	extra,
	generatedExpression sql.NullString,
) error {
	if defaultValue.Valid && !isAbsentColumnDefault(defaultValue.String, literals) {
		defaultSQL := normalizeMySQLColumnDefault(col, defaultValue.String, extra.String, literals)
		col.ColumnDefault = &defaultSQL
	}
	if characterMaxLength.Valid {
		length := int(characterMaxLength.Int64)
		col.CharacterMaxLength = &length
	}
	if numericPrecision.Valid {
		precision := int(numericPrecision.Int64)
		col.NumericPrecision = &precision
	}
	if numericScale.Valid {
		scale := int(numericScale.Int64)
		col.NumericScale = &scale
	}
	// An ENUM or SET column holds text, so it always has a character set, and
	// MySQL reports none only for the binary one: measured on MySQL 8.4, an
	// ENUM or SET column of the binary character set, named on the column or
	// taken from the table, reports NULL for both, where MariaDB 11.8 reports
	// binary and SHOW CREATE TABLE prints CHARACTER SET binary COLLATE binary.
	// It is the character set that keeps the trailing spaces of the values,
	// so a description without it would build a column that removes them.
	if !charset.Valid && !collate.Valid && defaultlit.MySQLList(col.ColumnType) {
		charset = sql.NullString{String: "binary", Valid: true}
		collate = charset
	}
	// The character set and the ON UPDATE clause are the MySQL owner's
	// settings, recorded as its observation. The server reports a character
	// set for every text column, inherited ones included.
	var settings mysqlschema.ColumnSettings
	if charset.Valid {
		settings.Charset = strings.TrimSpace(charset.String)
	}
	if collate.Valid {
		col.Collate, col.EffectiveCollate = collate.String, collate.String
	}
	if extra.Valid {
		extraValue := strings.ToLower(extra.String)
		col.IsAutoIncrement = strings.Contains(extraValue, "auto_increment")
		switch {
		case strings.Contains(extraValue, "stored generated"):
			col.GeneratedKind = "STORED"
		case strings.Contains(extraValue, "virtual generated"):
			col.GeneratedKind = "VIRTUAL"
		}
		settings.OnUpdate = mysqlUpdateExpression(extra.String)
		if strings.Contains(extraValue, "not secondary") {
			facets, err := mysqlsecondary.WithObservedExclusion(col.Facets)
			if err != nil {
				return err
			}
			col.Facets = facets
		}
	}
	if generatedExpression.Valid && generatedExpression.String != "" {
		expression := expressions.sql(generatedExpression.String)
		col.GeneratedExpression = &expression
	}
	var err error
	col.Facets, err = mysqlschema.WithObservedColumnSettings(col.Facets, settings)
	return err
}

// mysqlUpdateExpression reads the `ON UPDATE` clause out of a column's EXTRA.
//
// EXTRA is a list of facts about the column, and this is one of them: measured
// on MySQL 8.4, `DATETIME ON UPDATE CURRENT_TIMESTAMP` reports `on update
// CURRENT_TIMESTAMP`, and `TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE
// CURRENT_TIMESTAMP(3)` reports `DEFAULT_GENERATED on update
// CURRENT_TIMESTAMP(3)`. The expression is what follows the two words, taken as
// the server spelled it -- the engine writes the parameterized form back, and
// rewriting it here would be Ptah deciding what the column says.
//
// Matched case-insensitively on the keyword and returned verbatim, because the
// keyword's case is the server's convention and the expression's is the
// author's.
func mysqlUpdateExpression(extra string) string {
	const keyword = "on update "
	index := strings.Index(strings.ToLower(extra), keyword)
	if index < 0 {
		return ""
	}
	value := strings.TrimSpace(extra[index+len(keyword):])
	for _, attribute := range []string{" INVISIBLE", " NOT SECONDARY", " DEFAULT_GENERATED", " STORED GENERATED", " VIRTUAL GENERATED"} {
		if until := strings.Index(strings.ToUpper(value), attribute); until >= 0 {
			value = value[:until]
		}
	}
	return value
}

// isAbsentColumnDefault reports whether the catalog's answer means "no default"
// rather than a default of something.
//
// The two engines answer differently for a column that has none, and the
// difference is not visible until a description is replayed. Measured on
// MariaDB 12.3 and MySQL 26.7, the same table:
//
//	-- MariaDB                            -- MySQL
//	 COLUMN_NAME | COLUMN_DEFAULT          COLUMN_NAME | COLUMN_DEFAULT
//	 bio         | [NULL]  <- the TEXT     bio         | <SQL NULL>
//	 full_name   | [NULL]  <- the TEXT     full_name   | <SQL NULL>
//
// A default recorded from MariaDB's answer is rendered as `DEFAULT NULL`, which
// an ordinary column tolerates and a GENERATED column does not: the server
// refuses the pair with `Error 1064 ... near 'DEFAULT NULL'`, so no MariaDB
// database holding a generated column could be replayed at all. --dry-run
// against the source said `Schema is synced` throughout, because both sides of
// that comparison read through here (stokaro/ptah#2128).
//
// The bare form is what is folded, and only where the server quotes a literal,
// which is what makes that safe: MariaDB stores a default of the STRING "NULL"
// as `'NULL'`, and it stays a default. For a nullable column `DEFAULT NULL` and
// no default are the same thing, and MariaDB does not store a NULL default for
// a NOT NULL column, so nothing else can reach this. It is also the compatible
// answer -- the pinned binary writes no default for either column above.
//
// MySQL writes a literal without quotes, so there the text NULL is the string.
// Measured on MySQL 8.4 and 26.10, `DEFAULT 'NULL'` on a varchar or on an
// `enum('NULL','b')` reports the text NULL, and `DEFAULT NULL` reports SQL
// NULL. Folded, the string reads as no default: every apply of a declaration
// that holds it writes it again, and one that drops it plans nothing.
func isAbsentColumnDefault(value string, literals defaultLiterals) bool {
	return literals == literalsQuoted && strings.EqualFold(strings.TrimSpace(value), "NULL")
}

// defaultLiterals says how a server writes a literal default in
// information_schema.COLUMNS.COLUMN_DEFAULT, which decides whether a value
// written there without quotes is a literal or an expression.
type defaultLiterals uint8

const (
	// literalsUnquoted is MySQL's: a literal is written without quotes, and
	// EXTRA says DEFAULT_GENERATED for an expression default. The literal is
	// the stored value under every sql_mode, so a backslash in it is written
	// back escaped, as Ptah reads one.
	literalsUnquoted defaultLiterals = iota
	// literalsQuoted is MariaDB's: a literal is written in quotes, so a value
	// without them is an expression, a number or a keyword.
	literalsQuoted
)

// defaultLiterals answers how the server the account is on writes a literal
// default.
func (a sessionAccount) defaultLiterals() defaultLiterals {
	if a.mariaDB {
		return literalsQuoted
	}
	return literalsUnquoted
}

// normalizeMySQLColumnDefault returns the default the catalog reports for col
// as SQL: a literal MySQL writes without quotes gains them, and an expression
// stays an expression. Measured on MySQL 26.10, `DEFAULT (now() + INTERVAL 1
// DAY)` on a datetime column reports `(now() + interval 1 day)` with EXTRA
// `DEFAULT_GENERATED`, and `DEFAULT 'abc'` on a varchar column reports `abc`
// with an empty EXTRA. MariaDB 12.3 reports `(current_timestamp() + interval
// 1 day)` and `'abc'`, with an empty EXTRA for both. Quoted, the expression
// would read as a string, so the column would plan again on every apply and a
// read would write the string back.
//
// MySQL writes a literal as the string it stores, so one that starts and ends
// with a quote holds the quotes: measured on MySQL 26.10, a default declared
// as the three characters quote, x, quote reports `'x'`, and the read writes it
// back with each of those quotes doubled.
//
// The catalog's answer does not depend on the session's sql_mode: measured on
// MySQL 26.10 and MariaDB 12.3, a session under NO_BACKSLASH_ESCAPES reads
// the same COLUMN_DEFAULT as one under the default mode, so the read writes
// the same description in both.
func normalizeMySQLColumnDefault(col *catalog.Column, defaultValue, extra string, literals defaultLiterals) string {
	value := strings.TrimSpace(defaultValue)
	switch {
	case literals == literalsQuoted && !isQuotedMySQLDefault(value):
		return normalize.FunctionAliases(defaultValue, mariaDBFunctionAliases(), true)
	case literals == literalsQuoted:
		return defaultValue
	case value != "" && hasGeneratedDefault(extra):
		return generatedDefault(col, value)
	case value != "" && !mysqlDefaultNeedsLiteralQuotes(col, value):
		// An empty answer is the empty string on every column: MySQL 26.10
		// reports `DEFAULT ''` on a varbinary as an empty value too, and no
		// default as SQL NULL.
		return defaultValue
	}
	return quoteMySQLDefaultLiteral(defaultValue)
}

// mariaDBFunctionAliases are the function names MariaDB prints in place of
// the ones a definition wrote, as its descriptor states them: measured on
// MariaDB 12.3, `DEFAULT (upper('abc'))` reports `ucase('abc')`. Read back
// with the name the definition wrote, a description replays the call it
// declared.
func mariaDBFunctionAliases() map[string]string {
	described, _ := platform.Lookup(platform.MariaDB)
	return described.Columns.FunctionAliases
}

// generatedDefault returns an expression default as MySQL's catalog reports
// it, as SQL. The catalog escapes the expression the way it escapes the body
// of a string: measured on MySQL 26.10, `DEFAULT (concat('a\'b', 'c\\d'))`
// reports `concat(_utf8mb4\'a\\\'b\',_utf8mb4\'c\\\\d\')`, which is
// `concat(_utf8mb4'a\'b',_utf8mb4'c\\d')` once a backslash before a quote or
// a backslash is undone. The catalog also drops the parentheses around a call,
// `curdate()` for `DEFAULT (CURRENT_DATE)`, and the server takes an
// expression default only in parentheses, so they are put back. Only a
// current-time function on a DATETIME or TIMESTAMP column keeps the bare
// spelling the catalog reports: measured on MySQL 8.4 and 26.10, `DEFAULT
// uuid()` answers ERROR 1064 and `DEFAULT now()` on a varchar ERROR 1067.
func generatedDefault(col *catalog.Column, value string) string {
	expression := catalogtext.SQL(value)
	if (storesMySQLTime(col) && isMySQLCurrentTime(expression)) || normalize.Expression(expression) != expression {
		return expression
	}
	return "(" + expression + ")"
}

// hasGeneratedDefault reports whether a column's EXTRA marks its default as an
// expression.
func hasGeneratedDefault(extra string) bool {
	return slices.Contains(strings.Fields(strings.ToUpper(extra)), "DEFAULT_GENERATED")
}

func isQuotedMySQLDefault(value string) bool {
	return len(value) >= 2 &&
		((strings.HasPrefix(value, "'") && strings.HasSuffix(value, "'")) ||
			(strings.HasPrefix(value, `"`) && strings.HasSuffix(value, `"`)))
}

// mysqlDefaultNeedsLiteralQuotes reports whether a default MySQL reports
// without DEFAULT_GENERATED is a literal to quote. On a string column every
// such value is: measured on MySQL 8.4 and 26.10, `DEFAULT 'now()'` on a
// varchar reports `now()` with an empty EXTRA, where `DEFAULT (now())` reports
// it with DEFAULT_GENERATED.
//
// MySQL 8 reports the default of a BINARY or VARBINARY column as 0x6162, which
// is a literal already. MySQL 5.7 and TiDB report its text.
func mysqlDefaultNeedsLiteralQuotes(col *catalog.Column, value string) bool {
	typeName := mysqlColumnType(col)
	switch {
	case defaultlit.MySQLTemporal(typeName):
		return !isMySQLCurrentTime(value)
	case defaultlit.MySQLList(typeName):
		return true
	case strings.Contains(typeName, "char"), strings.Contains(typeName, "text"):
		return true
	case strings.Contains(typeName, "binary"):
		return !strings.HasPrefix(value, "0x")
	default:
		return false
	}
}

// mysqlColumnType returns the column's type in lower case, with its
// arguments where the catalog reports them.
func mysqlColumnType(col *catalog.Column) string {
	if col.ColumnType != "" {
		return strings.ToLower(col.ColumnType)
	}
	return strings.ToLower(col.DataType)
}

// storesMySQLTime reports whether the column is a DATETIME or a TIMESTAMP,
// the types that take a current-time default without parentheses.
func storesMySQLTime(col *catalog.Column) bool {
	typeName := mysqlColumnType(col)
	return strings.HasPrefix(typeName, "datetime") || strings.HasPrefix(typeName, "timestamp")
}

// isMySQLCurrentTime reports whether value calls a current-time function.
func isMySQLCurrentTime(value string) bool {
	normalized := strings.TrimSpace(strings.ToUpper(value))
	normalized = strings.TrimSuffix(normalized, "()")
	switch normalized {
	case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIME", "LOCALTIMESTAMP", "NOW":
		return true
	default:
		return strings.HasPrefix(normalized, "CURRENT_TIMESTAMP(") ||
			strings.HasPrefix(normalized, "CURRENT_TIME(") ||
			strings.HasPrefix(normalized, "LOCALTIME(") ||
			strings.HasPrefix(normalized, "LOCALTIMESTAMP(") ||
			strings.HasPrefix(normalized, "NOW(")
	}
}

// quoteMySQLDefaultLiteral writes the stored value of a literal default as a
// string literal under MySQL's default sql_mode. Measured on MySQL 26.10,
// `DEFAULT 'a\\b'` reports `a\b`; written back without the backslash
// doubled, `'a\b'` stores a and a backspace, and `'a\'b\\c'` stores a'bc. A
// control character is reported as the byte itself, so `DEFAULT 'a\nb'`
// reports a, a line feed and b; it is written back with the escape MySQL
// reads for it, so a description holds no raw line break inside a string.
func quoteMySQLDefaultLiteral(value string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for i := range len(value) {
		switch ch := value[i]; ch {
		case '\\':
			b.WriteString(`\\`)
		case '\'':
			b.WriteString("''")
		case 0:
			b.WriteString(`\0`)
		case '\b':
			b.WriteString(`\b`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case 0x1a:
			b.WriteString(`\Z`)
		default:
			b.WriteByte(ch)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// reconcileColumnUniqueness recomputes each column's IsUnique flag from the
// authoritative index metadata (information_schema.STATISTICS, captured in
// schema.Indexes with a correct NON_UNIQUE bit). A column is unique only when a
// non-primary, single-column unique index covers exactly that column. This
// overrides the DDL-parser heuristic, which cannot tell a plain non-unique
// KEY/INDEX from a UNIQUE one and would over-report uniqueness for FK-backing
// and other non-unique indexes.
func reconcileColumnUniqueness(schema *catalog.Database) {
	// Set of table.column covered by a single-column unique (non-primary) index.
	uniqueColumns := make(map[tableColumnKey]struct{})
	for _, idx := range schema.Indexes {
		if idx.IsPrimary || !idx.IsUnique || idx.KeyPartsIncomplete || len(idx.Columns) != 1 {
			continue
		}
		if len(idx.Parts) > 0 && (len(idx.Parts) != 1 || idx.Parts[0].Expr != "" || idx.Parts[0].Prefix != "") {
			continue
		}
		uniqueColumns[tableColumnKey{table: idx.TableName, column: idx.Columns[0]}] = struct{}{}
	}

	for ti := range schema.Tables {
		table := &schema.Tables[ti]
		for ci := range table.Columns {
			col := &table.Columns[ci]
			_, unique := uniqueColumns[tableColumnKey{table: table.Name, column: col.Name}]
			col.IsUnique = unique
		}
	}
}

func enhanceTablesWithPrimaryKeys(tables []catalog.Table, constraints []catalog.Constraint, indexes []catalog.Index) {
	primaryKeys := make(map[string]map[string]struct{})
	for _, index := range indexes {
		if !index.IsPrimary {
			continue
		}
		if primaryKeys[index.TableName] == nil {
			primaryKeys[index.TableName] = make(map[string]struct{})
		}
		for _, column := range index.Columns {
			primaryKeys[index.TableName][column] = struct{}{}
		}
	}
	for _, constraint := range constraints {
		if constraint.Type != "PRIMARY KEY" {
			continue
		}
		if primaryKeys[constraint.TableName] == nil {
			primaryKeys[constraint.TableName] = make(map[string]struct{})
		}
		for _, column := range constraint.ColumnNamesOrDefault() {
			primaryKeys[constraint.TableName][column] = struct{}{}
		}
	}

	for ti := range tables {
		table := &tables[ti]
		tablePrimaryKeys := primaryKeys[table.Name]
		if len(tablePrimaryKeys) == 0 {
			continue
		}
		for ci := range table.Columns {
			col := &table.Columns[ci]
			_, primary := tablePrimaryKeys[col.Name]
			col.IsPrimaryKey = primary
		}
	}
}

// viewRead is what [Reader.readViews] finds.
type viewRead struct {
	views []catalog.View
	// unnamed notes each view whose column names the read cannot write.
	unnamed []catalog.UnmodeledObject
	// currentAccount is the account the connection runs as, CURRENT_USER(),
	// which the same query reports beside each view's DEFINER, as
	// [Reader.readFunctions] does beside each routine's. It is empty when the
	// database holds no view.
	currentAccount string
}

// readViews reads the views of dbName, with the account each one runs as under
// SQL SECURITY DEFINER. A CREATE OR REPLACE VIEW that names no DEFINER makes
// the account that runs it the definer, so the planner compares the two to
// refuse a replacement that hands a view to another account.
//
// TiDB reports CASCADED for a view that declares no CHECK OPTION, prints none
// in SHOW CREATE VIEW and refuses every write to a view, so its CASCADED is
// read as none.
func (r *Reader) readViews(ctx context.Context, account sessionAccount, dbName string, columns map[string][]catalog.Column) (viewRead, error) {
	query := `
		SELECT TABLE_NAME, VIEW_DEFINITION, CHECK_OPTION, SECURITY_TYPE, DEFINER, CURRENT_USER()
		FROM information_schema.VIEWS
		WHERE ` + mysqlname.SameDatabase("TABLE_SCHEMA", "?") + `
		AND TABLE_NAME NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY TABLE_NAME`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return viewRead{}, err
	}
	defer rows.Close()

	var read viewRead
	for rows.Next() {
		var view catalog.View
		err := rows.Scan(&view.Name, &view.Body, &view.CheckOption, &view.Security, &view.Definer, &read.currentAccount)
		if err != nil {
			return viewRead{}, err
		}
		if account.tidb && view.CheckOption == "CASCADED" {
			view.CheckOption = "NONE"
		}
		if strings.TrimSpace(view.Body) == "" {
			// The catalog also returns empty definitions where the account
			// cannot inspect a view. The privilege check reports those names.
			read.views = append(read.views, view)
			continue
		}
		if view.Body, err = namedViewQuery(view.Body, account.dialect(), columns[view.Name]); err != nil {
			read.unnamed = append(read.unnamed, viewcolumns.Unnamed("", view.Name, err))
		}
		read.views = append(read.views, view)
	}
	if err := rows.Err(); err != nil {
		return viewRead{}, err
	}
	return read, nil
}

// namedViewQuery is query, the one the server stores for a view, with the names
// of the view's columns in it. MySQL keeps the names of a column list beside
// the query. MariaDB 11.8.9 writes them into it, `(select id AS n from t) union
// ...` for a view v (n), and ignores the list where the query takes no name. An
// error says why a name cannot be written, and query then comes back as stored.
func namedViewQuery(query, dialect string, columns []catalog.Column) (string, error) {
	if dialect == platform.MariaDB {
		return query, nil
	}
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.Name
	}
	named, err := viewcolumns.WithCatalogNames(query, dialect, names)
	if err != nil {
		return query, err
	}
	return named, nil
}

// routineRead is what [Reader.readFunctions] finds.
type routineRead struct {
	functions []catalog.Function
	// currentAccount is the account the connection runs as, CURRENT_USER(), which
	// the same query reports beside each routine's DEFINER. It is empty when the
	// database holds no routine.
	currentAccount string
	// hidden names the routines listed with no body.
	hidden []string
}

// readFunctions reads stored functions back from the live catalog.
//
// The parameter list is rebuilt from information_schema.PARAMETERS rather than
// taken from ROUTINES, because ROUTINES carries no argument list at all. In
// PARAMETERS, ordinal 0 is the RETURN type of a function and carries a NULL
// name, so only ordinals 1 and above are real arguments -- measured on MySQL
// 26.7.0, where `f_full(a INT, b VARCHAR(10)) RETURNS varchar(20)` reports
// three rows: (0, NULL, varchar(20)), (1, a, int), (2, b, varchar(10)).
//
// Volatility is derived from the two catalog columns the renderer encodes it
// into, IS_DETERMINISTIC and SQL_DATA_ACCESS. The mapping and the measurements
// that force it live in [mysqlroutine.VolatilityFromCatalog], next to the
// [mysqlroutine.Characteristic] it inverts, because the two halves drifting
// apart is exactly the defect this replaces: reading only IS_DETERMINISTIC
// reconstructed every non-deterministic routine as VOLATILE, so a declared
// STABLE function reported `volatility: VOLATILE -> STABLE` and planned the
// same destructive drop and create on every apply, forever. Measured on MySQL
// 26.7.0 and MariaDB 12.3.2, the diff was still there after a second apply.
//
// information_schema.ROUTINES reports ROUTINE_DEFINITION as NULL, rather than
// omitting the row, when the account may see that a routine exists but lacks the
// privilege to inspect another definer's body. Measured on MySQL 26.7.0 and
// MariaDB 12.3.2 with an account holding only SELECT and EXECUTE on the database,
// every function it could name came back with a NULL body. Coalescing that to the
// empty string turns "I am not allowed to know" into "the author wrote nothing":
// the schema comparison then reports body drift against every desired
// function, and the planner answers it with the destructive DROP-then-CREATE
// pair. So the names come back too, and [Reader.refuseUnseenObjects] refuses the
// read unless the run leaves routines out.
func (r *Reader) readFunctions(ctx context.Context, dialect, dbName string) (routineRead, error) {
	charsets := &routineCharsets{reader: r, dbName: dbName}
	parameters, err := r.readRoutineParameters(ctx, dbName, charsets)
	if err != nil {
		return routineRead{}, err
	}

	query := `
		SELECT
			ROUTINE_NAME,
			DTD_IDENTIFIER,
			IS_DETERMINISTIC,
			SQL_DATA_ACCESS,
			SECURITY_TYPE,
			DEFINER,
			CURRENT_USER(),
			ROUTINE_DEFINITION,
			COALESCE(ROUTINE_COMMENT, ''),
			ROUTINE_TYPE,
			SQL_MODE,
			@@SESSION.sql_mode,
			COALESCE(EXTERNAL_LANGUAGE, ''),
			COALESCE(CHARACTER_SET_NAME, ''),
			COALESCE(COLLATION_NAME, '')
		FROM information_schema.ROUTINES
		WHERE ` + mysqlname.SameDatabase("ROUTINE_SCHEMA", "?") + `
		-- Both routine kinds. A procedure used to be filtered out here with
		-- nothing saying so, so a comparison against a schema holding one
		-- reported no difference and no diagnostic (stokaro/ptah#1722).
		AND ROUTINE_TYPE IN ('FUNCTION', 'PROCEDURE')
		ORDER BY ROUTINE_TYPE, ROUTINE_NAME`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return routineRead{}, err
	}
	defer rows.Close()

	var read routineRead
	var results []mysqlroutine.Collation
	for rows.Next() {
		var (
			result          mysqlroutine.Collation
			fn              catalog.Function
			isDeterministic string
			sqlDataAccess   string
			body            sql.NullString
			returns         sql.NullString
			routineType     string
			storedMode      string
			sessionMode     string
			language        string
		)
		if err := rows.Scan(
			&fn.Name, &returns, &isDeterministic, &sqlDataAccess,
			&fn.Security, &fn.Definer, &read.currentAccount, &body, &fn.Comment, &routineType,
			&storedMode, &sessionMode, &language, &result.Charset, &result.Collation,
		); err != nil {
			return routineRead{}, err
		}
		if !body.Valid {
			read.hidden = append(read.hidden, fn.Name)
		}
		// DTD_IDENTIFIER is NULL for a procedure and carries the type for a
		// function, which is the catalog saying the same thing the grammar
		// does: a procedure has no return type. Measured on MySQL 26.7.
		fn.Kind = routineKind(routineType)
		if readscope.Needs(ctx, readscope.Routines) {
			if err := refuseStoredProgramMode(fn.Kind, dbName, fn.Name, storedMode, sessionMode); err != nil {
				return routineRead{}, err
			}
		}
		// The language comes from the catalog. Read as SQL, a routine in
		// JavaScript was written again as an SQL routine whose body is
		// JavaScript, which the server refuses, and a language this target
		// is not described to run is refused by name for the same reason.
		routineLanguage, languageErr := mysqlroutine.LanguageFromCatalog(language, externalLanguages.Get(dialect))
		if languageErr != nil && readscope.Needs(ctx, readscope.Routines) {
			return routineRead{}, fmt.Errorf("cannot read %s %q: %w; manage this routine in migration SQL, "+
				"or leave routines out of the run", fn.Kind, dbName+"."+fn.Name, languageErr)
		}
		fn.Language = routineLanguage
		fn.Body = body.String
		fn.Returns = mysqlroutine.NormalizeType(returns.String)
		fn.Parameters = parameters[routineParameterKey(routineType, fn.Name)]
		fn.Volatility = mysqlroutine.VolatilityFromCatalog(isDeterministic, sqlDataAccess)
		fn.DataAccess = mysqlroutine.KeptDataAccess(fn.Volatility, sqlDataAccess)
		// The server runs the body under the mode it was created with, so a
		// routine created again under another mode is another program.
		fn.SQLMode = heldSQLMode(ctx, storedMode, sessionMode)
		read.functions = append(read.functions, fn)
		results = append(results, result)
	}
	if err := rows.Err(); err != nil {
		return routineRead{}, err
	}
	if err := rows.Close(); err != nil {
		return routineRead{}, err
	}
	// After the rows are closed: the clause may ask the server for the
	// database's character set, and a reader on one session cannot ask while
	// a result is open.
	for index := range read.functions {
		fn := &read.functions[index]
		if fn.Returns == "" {
			continue
		}
		clause, err := charsets.clause(ctx, results[index])
		if err != nil {
			return routineRead{}, err
		}
		fn.Returns = mysqlroutine.NormalizeType(fn.Returns + clause)
	}
	return read, nil
}

// routineCharsets writes the character set clause of a string type a routine
// of dbName declares ([mysqlroutine.CharacterSetClause]). It asks the server
// for the database's character set and collation, and for each character
// set's default collation, the first time a type has a character set, and
// reuses the answers.
type routineCharsets struct {
	reader   *Reader
	dbName   string
	loaded   bool
	database mysqlroutine.Collation
	defaults map[string]string
}

// clause returns the clause stored needs after its type.
func (c *routineCharsets) clause(ctx context.Context, stored mysqlroutine.Collation) (string, error) {
	if stored.Charset == "" {
		return "", nil
	}
	if !c.loaded {
		query := "SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE " +
			mysqlname.SameDatabase("SCHEMA_NAME", "?")
		if err := c.reader.db.QueryRowContext(ctx, query, mysqlname.BindList(c.dbName, 1)...).
			Scan(&c.database.Charset, &c.database.Collation); err != nil {
			return "", fmt.Errorf("failed to read the character set of database %s: %w", c.dbName, err)
		}
		defaults, _, err := c.reader.ReadCharsetFacts(ctx)
		if err != nil {
			return "", err
		}
		c.defaults, c.loaded = defaults, true
	}
	return mysqlroutine.CharacterSetClause(stored, c.database, c.defaults[strings.ToLower(stored.Charset)]), nil
}

// externalLanguages is each dialect's routine languages other than SQL, the
// ExternalLanguages of its [descriptor.RoutineGrammar]; the renderer reads the
// same field, so a language read here is one it writes back.
var externalLanguages = descriptortable.New(func(described descriptor.Dialect) []string {
	return described.Grammar.Routines.ExternalLanguages
})

// readRoutineParameters returns the rendered argument list of every FUNCTION in
// dbName, keyed by function name. See readFunctions for why ordinal 0 is
// skipped.
//
// The ROUTINE_TYPE filter is what restricts the rows to functions, and it is
// load-bearing rather than tidiness. MySQL and MariaDB let one schema hold a
// procedure and a function of the same name -- they are different routine
// types -- and information_schema.PARAMETERS keys both by SPECIFIC_NAME. A
// query filtered only by schema and ordinal therefore returned both sets under
// one key and appended them into the function's signature. Measured on MySQL
// 26.7.0 with `dual_name(a INT) RETURNS int` beside
// `dual_name(IN p_x VARCHAR(50), IN p_y DECIMAL(10,2))`, the old query returned
// three rows for that name, and the function's reconstructed parameters became
// `a int, p_x varchar(50), p_y decimal(10,2)` -- a signature it never had, and
// therefore parameter drift that no apply could ever resolve.
//
// The filter is PARAMETERS' own ROUTINE_TYPE column rather than a join onto
// ROUTINES, because a join cannot separate them: SPECIFIC_NAME is the SAME
// string for the procedure and the function, so joining on (schema,
// SPECIFIC_NAME) matches the procedure's parameter rows against the function's
// ROUTINES row and lets every one of them through. Measured: the joined form
// still produced `a int, p_x varchar(50), p_y decimal(10,2)` on both engines.
func (r *Reader) readRoutineParameters(ctx context.Context, dbName string, charsets *routineCharsets) (map[string]string, error) {
	query := `
		SELECT ROUTINE_TYPE, SPECIFIC_NAME, PARAMETER_MODE, PARAMETER_NAME, DTD_IDENTIFIER,
			COALESCE(CHARACTER_SET_NAME, ''), COALESCE(COLLATION_NAME, '')
		FROM information_schema.PARAMETERS
		WHERE ` + mysqlname.SameDatabase("SPECIFIC_SCHEMA", "?") + `
		AND ROUTINE_TYPE IN ('FUNCTION', 'PROCEDURE')
		AND ORDINAL_POSITION > 0
		ORDER BY ROUTINE_TYPE, SPECIFIC_NAME, ORDINAL_POSITION`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type parameterRow struct {
		routineType, routine, mode, name, dataType string
		stored                                     mysqlroutine.Collation
	}
	var read []parameterRow
	for rows.Next() {
		var row parameterRow
		var mode sql.NullString
		if err := rows.Scan(&row.routineType, &row.routine, &mode, &row.name, &row.dataType,
			&row.stored.Charset, &row.stored.Collation); err != nil {
			return nil, err
		}
		row.mode = mode.String
		read = append(read, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	declarations := make(map[string][]string)
	for _, row := range read {
		clause, err := charsets.clause(ctx, row.stored)
		if err != nil {
			return nil, err
		}
		key := routineParameterKey(row.routineType, row.routine)
		declarations[key] = append(declarations[key],
			parameterDeclaration(row.routineType, row.mode, row.name, mysqlroutine.NormalizeType(row.dataType+clause)))
	}

	rendered := make(map[string]string, len(declarations))
	for routine, args := range declarations {
		rendered[routine] = strings.Join(args, ", ")
	}
	return rendered, nil
}

// routineParameterKey identifies a routine's parameter rows by kind and name.
//
// The kind is not decoration. MySQL and MariaDB let one schema hold a procedure
// and a function of the same name, and information_schema.PARAMETERS keys both
// by SPECIFIC_NAME, so a map keyed by name alone returns one routine's
// parameters for the other. That was safe only while the read filtered to
// functions; reading both kinds makes the collision reachable
// (stokaro/ptah#1722).
func routineParameterKey(routineType, name string) string {
	return strings.ToUpper(strings.TrimSpace(routineType)) + "\x00" + name
}

// routineKind maps a catalog ROUTINE_TYPE onto the kind the schema model uses.
func routineKind(routineType string) string {
	if strings.EqualFold(strings.TrimSpace(routineType), "PROCEDURE") {
		return "procedure"
	}
	return "function"
}

// readTriggers reads the triggers of dbName. Each trigger names the one it
// follows: triggers of one table, timing and event run in the order
// ACTION_ORDER reports, and a trigger created again without FOLLOWS runs
// after all of them, so the order is part of what a plan creates again.
func (r *Reader) readTriggers(ctx context.Context, dbName string) ([]catalog.Trigger, error) {
	query := `
		SELECT
			TRIGGER_NAME,
			EVENT_OBJECT_TABLE,
			ACTION_TIMING,
			EVENT_MANIPULATION,
			ACTION_ORIENTATION,
			ACTION_STATEMENT,
			SQL_MODE,
			@@SESSION.sql_mode,
			ACTION_ORDER, COALESCE(DEFINER, '')
		FROM information_schema.TRIGGERS
		WHERE ` + mysqlname.SameDatabase("TRIGGER_SCHEMA", "?") + `
		ORDER BY EVENT_OBJECT_TABLE, TRIGGER_NAME`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var triggers []catalog.Trigger
	var orders []int64
	for rows.Next() {
		var trigger catalog.Trigger
		var body sql.NullString
		var storedMode, sessionMode string
		var order int64
		err := rows.Scan(
			&trigger.Name,
			&trigger.Table,
			&trigger.Timing,
			&trigger.Event,
			&trigger.ForEach,
			&body,
			&storedMode,
			&sessionMode,
			&order, &trigger.Definer,
		)
		if err != nil {
			return nil, err
		}
		if revisiontable.IsNative(trigger.Table) {
			continue
		}
		if readscope.Needs(ctx, readscope.Triggers) {
			if err := refuseStoredProgramMode("trigger", dbName, trigger.Name, storedMode, sessionMode); err != nil {
				return nil, err
			}
		}
		trigger.Body = body.String
		trigger.SQLMode = heldSQLMode(ctx, storedMode, sessionMode)
		triggers = append(triggers, trigger)
		orders = append(orders, order)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	followTriggers(triggers, orders)
	return triggers, nil
}

// followTriggers sets each trigger's Follows to the trigger of its table,
// timing and event whose position, in orders, comes just before its own.
func followTriggers(triggers []catalog.Trigger, orders []int64) {
	type group struct{ table, timing, event string }
	previous := make(map[group]int)
	positions := make([]int, len(triggers))
	for index := range positions {
		positions[index] = index
	}
	slices.SortStableFunc(positions, func(a, b int) int { return cmp.Compare(orders[a], orders[b]) })
	for _, index := range positions {
		trigger := &triggers[index]
		key := group{trigger.Table, strings.ToUpper(trigger.Timing), strings.ToUpper(trigger.Event)}
		if before, ok := previous[key]; ok {
			trigger.Follows = triggers[before].Name
		}
		previous[key] = index
	}
}

// columnEnums describes the enums of tables, which is to say their enum-typed
// COLUMNS: this engine has no enum type in its catalog, only a column whose
// type carries a value list.
//
// Each one is named after the column that holds it. Naming it after its VALUES
// -- `enum_active_inactive` -- makes the identity a function of the thing most
// likely to change: adding one value to a live column renames the declaration
// `ptah schema inspect` prints, and renames the Go type and every constant
// `ptah introspect` generates, so EnumActiveInactive becomes
// EnumActiveInactiveArchived and EnumActiveInactiveActive becomes
// EnumActiveInactiveArchivedActive. A schema author who has committed those
// models gets a rename across their code for adding a value
// (stokaro/ptah#1716).
//
// Two columns holding the same value list are therefore two enums here, not
// one. That is what the engine has: there is no shared type for them to be,
// and collapsing them under one synthesized name asserts a relationship the
// database does not record. The comparison is unaffected either way -- the
// MySQL family folds a declared enum into its column's type before comparing,
// so this list is what INSPECTION reports, not what convergence rests on.
//
// A view column that selects an enum column has the type too, and no enum of
// its own: only the columns of tables count. The enums are in the order of
// tables, and by column name within one.
func columnEnums(tables []catalog.Table) []catalog.Enum {
	var enums []catalog.Enum
	for _, table := range tables {
		columns := slices.SortedFunc(slices.Values(table.Columns), func(a, b catalog.Column) int {
			return strings.Compare(a.Name, b.Name)
		})
		for _, column := range columns {
			// The values of a column type like "enum('value1','value2')".
			values := mysqlenum.Values(column.ColumnType)
			if len(values) == 0 {
				continue
			}
			enums = append(enums, catalog.Enum{Name: table.Name + "_" + column.Name, Values: values})
		}
	}
	return enums
}

// indexKeyPartsQuery reads information_schema.STATISTICS one key part at a
// time, in key order, so the key can be assembled in Go.
//
// The projection this replaced was
// `GROUP_CONCAT(s.COLUMN_NAME ORDER BY s.SEQ_IN_INDEX)` split on a comma, and
// it cannot carry a key faithfully in two ways that a schema is free to hit:
//
//   - A comma is a legal character in a MySQL identifier. `KEY idx (`a,b`)`
//     came back as the two columns `a` and `b`.
//   - GROUP_CONCAT truncates at group_concat_max_len, 1024 bytes by default on
//     MySQL 9.7. A 16-part key of 64-character names is 1039 bytes, so the last
//     name arrived cut in half. MariaDB 11.8 defaults to 1048576 and does not
//     reach this one.
//
// Either way the reader reported column names the table does not have, and a
// comparison that trusts them plans a rebuild for a key that never changed.
// Measured on MySQL 9.7.1 and MariaDB 11.8.8, replaying a database's own
// `schema inspect` output ended in
// `Error 1072 (42000): Key column 'a' doesn't exist in table` where the pinned
// community binary v1.3.0 reported "Schema is synced" (issue #1245).
//
// It also reads the index's COMMENT and whether the optimizer uses it, and
// the expression of a functional key part; see [Reader.statisticsProjections].
func indexKeyPartsQuery() string {
	return `
		SELECT
			s.INDEX_NAME,
			s.TABLE_NAME,
			s.COLUMN_NAME,
			s.NON_UNIQUE,
			s.INDEX_TYPE,
			-- The number of leading characters this key indexes, NULL for a
			-- whole-column key. MySQL requires one for a BLOB or TEXT column,
			-- so a key that loses it produces a description the server refuses:
			-- used in key specification without a key length
			-- (stokaro/ptah#2112).
			s.SUB_PART,
			-- 'A' for an ascending key part, 'D' for a descending one, and NULL
			-- where the key has no order to report: a FULLTEXT or HASH key.
			-- KEY (a DESC) and KEY (a) are different indexes on both engines,
			-- so a read that discards this cannot tell a declaration that
			-- changed direction from one that did not (stokaro/ptah#2816).
			s.COLLATION,
			COALESCE(s.INDEX_COMMENT, ''),
			%s,
			-- The expression of a functional key part, NULL for a column key
			-- part; see [Reader.indexKeyExpressionColumn].
			%s
		FROM information_schema.STATISTICS s
		WHERE ` + mysqlname.SameDatabase("s.TABLE_SCHEMA", "?") + `
		AND s.TABLE_NAME NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY s.TABLE_NAME, s.INDEX_NAME, s.SEQ_IN_INDEX`
}

// readIndexes reads all indexes, assembling each key from its parts, the server
// writing the expression of a functional key part in form.
func (r *Reader) readIndexes(ctx context.Context, dbName string, form expressionForm) ([]catalog.Index, error) {
	invisible, expression, err := r.statisticsProjections(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, fmt.Sprintf(indexKeyPartsQuery(), invisible, expression), mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var (
		indexes    []catalog.Index
		indexTypes []string
		positions  = make(map[indexKey]int)
	)
	for rows.Next() {
		var (
			name       string
			tableName  string
			columnName sql.NullString
			nonUnique  int
			indexType  string
			subPart    sql.NullInt64
			collation  sql.NullString
			comment    sql.NullString
			hidden     sql.NullInt64
			expr       sql.NullString
		)
		err := rows.Scan(
			&name, &tableName, &columnName, &nonUnique, &indexType, &subPart, &collation, &comment, &hidden, &expr,
		)
		if err != nil {
			return nil, err
		}
		key := indexKey{table: tableName, index: name}
		position, started := positions[key]
		if !started {
			position = len(indexes)
			positions[key] = position
			indexes = append(indexes, catalog.Index{
				Name:      name,
				TableName: tableName,
				IsUnique:  nonUnique == 0,
				IsPrimary: name == "PRIMARY",
				Comment:   comment.String,
				Invisible: hidden.Int64 == 1,
			})
			indexTypes = append(indexTypes, indexType)
		}
		addIndexKeyPart(&indexes[position], indexKeyPartRow{column: columnName, subPart: subPart, collation: collation, expression: expr}, indexType, form)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range indexes {
		dropUninformativeParts(&indexes[i])
	}
	for position := range indexes {
		index := &indexes[position]
		// The access method as the server spells it, in the structured field a
		// comparison can read. Carried only inside Definition below, a desired
		// SPATIAL index and a BTREE index of the same name over the same column
		// compared equal, and reconciliation reported InSync for a table that
		// did not have the requested method (stokaro/ptah#2721).
		index.Method = indexTypes[position]
		index.Definition = fmt.Sprintf(
			"%s INDEX %s ON %s (%s)",
			indexTypes[position],
			index.Name,
			index.TableName,
			strings.Join(index.Columns, ","),
		)
	}

	return indexes, nil
}

// statisticsProjections are the projections of STATISTICS columns a server
// may lack, read only where it has them: a projection naming a column the
// server lacks refuses the whole read, so the catalog is asked which it has
// rather than the dialect.
//
// invisible reads whether the optimizer uses an index, 1 for one it does not.
// MySQL 8.4.11 reports it in STATISTICS.IS_VISIBLE, NO for an INVISIBLE index,
// and MariaDB 11.8.9 in STATISTICS.IGNORED, YES for an IGNORED one. MySQL 5.7
// and MariaDB before 10.6 have neither column.
//
// expression reads the expression of a functional key part, which MySQL
// 8.0.13 and later keep in STATISTICS.EXPRESSION in the server's spelling,
// such as lower(`a`). MariaDB has no functional key part and no such column.
func (r *Reader) statisticsProjections(ctx context.Context) (invisible, expression string, err error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'STATISTICS'
		AND COLUMN_NAME IN ('IS_VISIBLE', 'IGNORED', 'EXPRESSION')`)
	if err != nil {
		return "", "", fmt.Errorf("failed to ask which index statistics columns the server has: %w", err)
	}
	defer rows.Close()
	invisible, expression = "0", "NULL"
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return "", "", err
		}
		switch strings.ToUpper(column) {
		case "IS_VISIBLE":
			invisible = "CASE WHEN s.IS_VISIBLE = 'NO' THEN 1 ELSE 0 END"
		case "IGNORED":
			invisible = "CASE WHEN s.IGNORED = 'YES' THEN 1 ELSE 0 END"
		case "EXPRESSION":
			expression = "s.EXPRESSION"
		}
	}
	if err := rows.Err(); err != nil {
		return "", "", err
	}
	return invisible, expression, nil
}

// indexKeyPartRow is what one STATISTICS row says about a key part.
type indexKeyPartRow struct {
	column     sql.NullString
	subPart    sql.NullInt64
	collation  sql.NullString
	expression sql.NullString
}

// addIndexKeyPart records one key part of an index.
//
// A NULL COLUMN_NAME is a functional key part -- `KEY idx ((b + 1))` on MySQL
// 8.0.13 and later. TiDB reports the text NULL there, so a stated expression
// decides. Its expression is recorded, as SQL, where the server
// reports it in STATISTICS.EXPRESSION. A server that does not is recorded as
// having a part missing from Columns rather than dropping it silently: a
// comparison that read Columns as the whole key would plan a rebuild of a key
// that never changed. See [catalog.Index.KeyPartsIncomplete].
func addIndexKeyPart(index *catalog.Index, row indexKeyPartRow, indexType string, form expressionForm) {
	desc := indexKeyIsDescending(row.collation)
	stated := row.expression.Valid && strings.TrimSpace(row.expression.String) != ""
	if !row.column.Valid && !stated {
		index.KeyPartsIncomplete = true
		return
	}
	if stated {
		index.Parts = append(index.Parts, catalog.IndexPart{Expr: form.sql(row.expression.String), Desc: desc})
		return
	}
	index.Columns = append(index.Columns, row.column.String)
	index.Parts = append(index.Parts, catalog.IndexPart{
		Name:   row.column.String,
		Prefix: indexKeyPrefix(row.subPart, indexType),
		Desc:   desc,
	})
}

// keyExpressionsGrouped is indexes with the expression of each functional key
// part in parentheses, as MySQL reports it. TiDB reports `n` + 1 for the key
// part ((n + 1)), which is not a key part when it is written back in one pair
// of parentheses. The indexes of another server are returned as they are.
func (a sessionAccount) keyExpressionsGrouped(indexes []catalog.Index) []catalog.Index {
	if !a.tidb {
		return indexes
	}
	for _, index := range indexes {
		for position := range index.Parts {
			if part := &index.Parts[position]; part.Expr != "" {
				part.Expr = "(" + part.Expr + ")"
			}
		}
	}
	return indexes
}

// indexKeyIsDescending reads STATISTICS.COLLATION, which both engines fill with
// 'A' or 'D' for an ordered key part and leave NULL for one with no order --
// a FULLTEXT or HASH key. Anything but 'D' is ascending, so an unknown spelling
// reads as the common case rather than inventing a direction.
func indexKeyIsDescending(collation sql.NullString) bool {
	return collation.Valid && strings.EqualFold(collation.String, "D")
}

// dropUninformativeParts clears Parts for a key whose parts say nothing Columns
// does not.
//
// Parts is assembled for every key because a prefix cannot be known until the
// last row of that key has been read, and a list missing its later parts would
// be worse than none: the renderer reads Parts when it has any, so a key whose
// second part was dropped would render as a key over the first column alone.
// Once the key is complete, a Parts list carrying nothing but the column names
// is dropped, which leaves every ordinary index reported exactly as it was. A
// descending part is kept for the same reason a prefix is: it is a fact about
// the index that Columns cannot carry.
func dropUninformativeParts(index *catalog.Index) {
	for _, part := range index.Parts {
		if part.Prefix != "" || part.Desc || part.Expr != "" {
			return
		}
	}
	index.Parts = nil
}

// indexKeyPrefix spells SUB_PART the way the schema does, and answers empty for
// a key that covers the whole column.
//
// Parts is filled for every key rather than only the prefixed ones, because a
// partial list would be worse than none: the renderer reads Parts when it has
// any, and a key whose second part was dropped would render as a key over the
// first column alone.
func indexKeyPrefix(subPart sql.NullInt64, indexType string) string {
	// SPATIAL reports its 32-byte bounding box as SUB_PART on MySQL 26.7
	// and MariaDB 12.3. It is not a declared column prefix.
	if strings.EqualFold(indexType, "SPATIAL") {
		return ""
	}
	if !subPart.Valid || subPart.Int64 <= 0 {
		return ""
	}
	return strconv.FormatInt(subPart.Int64, 10)
}

// readConstraints reads all constraints, a foreign key recording the schema
// foreignSchema answers for the database of the table it references.
func (r *Reader) readConstraints(
	ctx context.Context,
	account sessionAccount,
	dbName string,
	foreignSchema foreignSchemaRule,
) ([]catalog.Constraint, error) {
	checkClauses, err := r.readCheckConstraintClauses(ctx, dbName, account.expressions())
	if err != nil {
		return nil, fmt.Errorf("read check constraint clauses: %w", err)
	}
	query := `
		SELECT
			tc.CONSTRAINT_NAME,
			tc.TABLE_NAME,
			tc.CONSTRAINT_TYPE,
			COALESCE(kcu.COLUMN_NAME, '') as COLUMN_NAME,
			COALESCE(kcu.REFERENCED_TABLE_SCHEMA, '') as REFERENCED_TABLE_SCHEMA,
			COALESCE(kcu.REFERENCED_TABLE_NAME, '') as REFERENCED_TABLE_NAME,
			COALESCE(kcu.REFERENCED_COLUMN_NAME, '') as REFERENCED_COLUMN_NAME,
			COALESCE(rc.DELETE_RULE, '') as DELETE_RULE,
			COALESCE(rc.UPDATE_RULE, '') as UPDATE_RULE,
			COALESCE(rc.MATCH_OPTION, '') as MATCH_OPTION,
			` + r.enforcedExpr(account) + ` as ENFORCED
		FROM information_schema.TABLE_CONSTRAINTS tc
		LEFT JOIN information_schema.KEY_COLUMN_USAGE kcu ON
			tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME AND
			` + mysqlname.SameDatabase("tc.TABLE_SCHEMA", "kcu.TABLE_SCHEMA") + ` AND
			tc.TABLE_NAME = kcu.TABLE_NAME AND
			-- KEY_COLUMN_USAGE carries no constraint type, so the referenced
			-- table stands in for one: a foreign key's rows name it and every
			-- other kind's leave it null. Without this the join is a cross
			-- product wherever two constraints on one table share a name, which
			-- both engines allow: a UNIQUE over one column came back over four
			-- (stokaro/ptah#2774).
			((tc.CONSTRAINT_TYPE = 'FOREIGN KEY' AND kcu.REFERENCED_TABLE_NAME IS NOT NULL)
				OR (tc.CONSTRAINT_TYPE <> 'FOREIGN KEY' AND kcu.REFERENCED_TABLE_NAME IS NULL))
		LEFT JOIN information_schema.REFERENTIAL_CONSTRAINTS rc ON
			tc.CONSTRAINT_NAME = rc.CONSTRAINT_NAME AND
			` + mysqlname.SameDatabase("tc.TABLE_SCHEMA", "rc.CONSTRAINT_SCHEMA") + ` AND
			-- REFERENTIAL_CONSTRAINTS holds foreign keys alone, so a same-named
			-- UNIQUE would otherwise borrow the foreign key's referential
			-- actions. The table name is required for the same reason the type
			-- is: the name is unique per table, not per schema.
			tc.TABLE_NAME = rc.TABLE_NAME AND
			tc.CONSTRAINT_TYPE = 'FOREIGN KEY'
		WHERE ` + mysqlname.SameDatabase("tc.TABLE_SCHEMA", "?") + `
		AND tc.TABLE_NAME NOT IN (` + revisiontable.NativeSQLNames + `)
		ORDER BY tc.TABLE_NAME, tc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`

	rows, err := r.db.QueryContext(ctx, query, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Use a map to group constraints by their unique identifier
	constraintMap := make(map[constraintKey]*catalog.Constraint)
	// The order the rows arrive in, which the query's ORDER BY already fixed.
	// Ranging constraintMap to build the result discarded it: Go randomizes map
	// iteration, so two reads of one unchanged database returned the same
	// constraints in different orders (stokaro/ptah#2709). That is observable
	// rather than cosmetic -- catalog.Database.Constraints serializes as a JSON
	// slice, and schema fingerprints and a plan artifact's
	// current_schema_digest hash that serialization, so `schema apply` could
	// re-read an untouched database and report its own saved fingerprint stale.
	var constraintOrder []constraintKey

	for rows.Next() {
		var constraintName, tableName, constraintType, columnName string
		var referencedSchema, referencedTable, referencedColumn, deleteRule, updateRule, matchOption, enforced string
		err := rows.Scan(
			&constraintName,
			&tableName,
			&constraintType,
			&columnName,
			&referencedSchema,
			&referencedTable,
			&referencedColumn,
			&deleteRule,
			&updateRule,
			&matchOption,
			&enforced,
		)
		if err != nil {
			return nil, err
		}

		key := constraintKey{table: tableName, name: constraintName, constraintType: constraintType}

		// Get or create the constraint
		constraint, exists := constraintMap[key]
		if !exists {
			constraint = newConstraint(
				constraintName,
				tableName,
				constraintType,
				constraintRefs{
					referencedTable:  referencedTable,
					referencedColumn: referencedColumn,
					deleteRule:       deleteRule,
					updateRule:       updateRule,
					matchOption:      matchOption,
					enforced:         enforced,
				},
				checkClauses,
			)
			if checkClauses.columnLevel[checkClauseKey(tableName, constraintName)] && constraintType == checkConstraintType {
				// MariaDB identifies a column CHECK by its column name. Its
				// KEY_COLUMN_USAGE row has no column, so retain this catalog fact.
				constraint.ColumnName = constraintName
				constraint.ColumnLevelCheck = true
			}
			if constraint.ForeignTable != nil {
				constraint.ForeignSchema = foreignSchema(referencedSchema)
			}
			constraintMap[key] = constraint
			constraintOrder = append(constraintOrder, key)
		}

		// For multi-column constraints, we only store the first column name
		// in the legacy scalar field. ColumnNames / ForeignColumns retain the
		// full ordered list for composite keys.
		if constraint.ColumnName == "" && columnName != "" {
			constraint.ColumnName = columnName
		}
		if columnName != "" {
			constraint.ColumnNames = append(constraint.ColumnNames, columnName)
		}
		if referencedColumn != "" {
			constraint.ForeignColumns = append(constraint.ForeignColumns, referencedColumn)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Convert map to slice, in the order the rows arrived.
	//
	// Declared nil rather than made with length zero on purpose:
	// catalog.Database.Constraints carries no `omitempty`, so a nil slice
	// serializes as `null` and an empty one as `[]`. Those are different bytes,
	// and the fingerprints this fix exists to stabilize hash exactly those
	// bytes -- building an empty slice here would change the digest of every
	// schema that has no constraints at all.
	var constraints []catalog.Constraint
	for _, key := range constraintOrder {
		constraints = append(constraints, *constraintMap[key])
	}

	return constraints, nil
}

type constraintRefs struct {
	referencedTable  string
	referencedColumn string
	deleteRule       string
	updateRule       string
	// matchOption is REFERENTIAL_CONSTRAINTS.MATCH_OPTION: FULL, PARTIAL, or
	// NONE for MATCH SIMPLE, which MySQL 8.4.11 and 9.7.2 keep although SHOW
	// CREATE TABLE prints no MATCH clause.
	matchOption string
	// enforced is TABLE_CONSTRAINTS.ENFORCED, NO for a CHECK declared NOT
	// ENFORCED; see [Reader.enforcedExpr].
	enforced string
}

func newConstraint(name, tableName, constraintType string, refs constraintRefs, checkClauses checkConstraintClauses) *catalog.Constraint {
	constraint := &catalog.Constraint{
		Name:      name,
		TableName: tableName,
		Type:      constraintType,
	}
	if refs.referencedTable != "" {
		constraint.ForeignTable = &refs.referencedTable
	}
	if refs.referencedColumn != "" {
		constraint.ForeignColumn = &refs.referencedColumn
	}
	if refs.deleteRule != "" {
		constraint.DeleteRule = &refs.deleteRule
	}
	if refs.updateRule != "" {
		constraint.UpdateRule = &refs.updateRule
	}
	if checkClause := checkClauses.forConstraint(tableName, name, constraintType); checkClause != "" {
		constraint.CheckClause = &checkClause
	}
	if matchOption := strings.ToUpper(refs.matchOption); matchOption == "FULL" || matchOption == "PARTIAL" {
		constraint.Match = matchOption
	}
	constraint.NotEnforced = strings.EqualFold(refs.enforced, "NO")
	return constraint
}

// enforcedExpr projects whether a constraint is enforced. MySQL 8.0.16 and
// later report it in TABLE_CONSTRAINTS.ENFORCED, NO for a CHECK declared NOT
// ENFORCED; MariaDB 11.8.9 has no such column and answers ERROR 1054, and no
// server there keeps a constraint it does not check, so the projection is a
// constant where [capability.NotEnforcedChecks] is false (stokaro/ptah#3853).
// TiDB has no such column either, and states it in the definition of the table
// ([Reader.readTiDBTables]).
func (r *Reader) enforcedExpr(account sessionAccount) string {
	if r.caps.Has(capability.NotEnforcedChecks) && !account.tidb {
		return "COALESCE(tc.ENFORCED, 'YES')"
	}
	return "'YES'"
}

// forConstraint answers the CHECK clause a constraint carries, and the empty
// string for every other kind.
//
// The type is asked because a clause is looked up for every constraint the read
// produced, and MySQL lets a CHECK share a name with a UNIQUE on one table --
// measured on 8.4, accepted; MariaDB answers ERROR 1826 and so never reaches
// this. Without the check the unique constraint came back carrying the other
// one's expression (stokaro/ptah#2774).
func (c checkConstraintClauses) forConstraint(tableName, constraintName, constraintType string) string {
	if !strings.EqualFold(constraintType, checkConstraintType) {
		return ""
	}
	if checkClause := c.byTableName[checkClauseKey(tableName, constraintName)]; checkClause != "" {
		return checkClause
	}
	return c.byName[constraintName]
}

// checkClauseKey is the one spelling of a CHECK clause's key, so the read that
// fills the map and the read that queries it cannot drift apart.
func checkClauseKey(tableName, constraintName string) constraintKey {
	return constraintKey{
		table:          tableName,
		name:           constraintName,
		constraintType: checkConstraintType,
	}
}

// checkConstraintType is the catalog's spelling for a CHECK in
// TABLE_CONSTRAINTS.CONSTRAINT_TYPE.
const checkConstraintType = "CHECK"

// readCheckConstraintClauses reads every CHECK condition of dbName as SQL, the
// server writing CHECK_CLAUSE in form.
func (r *Reader) readCheckConstraintClauses(ctx context.Context, dbName string, form expressionForm) (checkConstraintClauses, error) {
	clauses := checkConstraintClauses{
		byTableName: make(map[constraintKey]string),
		byName:      make(map[string]string),
		columnLevel: make(map[constraintKey]bool),
	}
	if !r.catalogNamesCheckConstraintTables() {
		// The target's set says TABLE_NAME is not there, so asking for it would
		// spend a round trip to be told error 1054. The error handling below is
		// still the authority -- a set that is wrong about a live server must
		// not cost the read -- so a missing view is absorbed here too.
		err := r.readNameOnlyCheckConstraintClauses(ctx, dbName, form, clauses.byName)
		if err == nil || isMissingCheckConstraintsTable(err) {
			return clauses, nil
		}
		return clauses, err
	}

	err := r.readTableAwareCheckConstraintClauses(ctx, dbName, form, &clauses)
	if err == nil {
		return clauses, nil
	}
	if isMissingCheckConstraintsTable(err) {
		return clauses, nil
	}
	if !isMissingCheckConstraintTableNameColumn(err) {
		return clauses, err
	}

	err = r.readNameOnlyCheckConstraintClauses(ctx, dbName, form, clauses.byName)
	if err == nil {
		return clauses, nil
	}
	if isMissingCheckConstraintsTable(err) {
		return clauses, nil
	}
	return clauses, err
}

// catalogNamesCheckConstraintTables answers which spelling of the
// CHECK_CONSTRAINTS read is attempted first.
//
// A reader built without a set answers true, which is the pre-capability
// behavior: ask the richer spelling and read the shape off the failure. That
// costs MySQL a failed round trip on every schema read -- the column is a
// MariaDB extension, not a newer MySQL -- which is what the set removes.
func (r *Reader) catalogNamesCheckConstraintTables() bool {
	if r.caps.Len() == 0 {
		return true
	}
	return r.caps.Has(capability.CatalogCheckConstraintTableName)
}

func isMissingCheckConstraintTableNameColumn(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	return mysqlErr.Number == 1054 && strings.Contains(strings.ToUpper(mysqlErr.Message), "TABLE_NAME")
}

func isMissingCheckConstraintsTable(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	if mysqlErr.Number != 1109 && mysqlErr.Number != 1146 {
		return false
	}
	return strings.Contains(strings.ToUpper(mysqlErr.Message), "CHECK_CONSTRAINTS")
}

func (r *Reader) readTableAwareCheckConstraintClauses(ctx context.Context, dbName string, form expressionForm, clauses *checkConstraintClauses) error {
	rows, err := r.db.QueryContext(ctx, `
		SELECT CONSTRAINT_NAME, TABLE_NAME, CHECK_CLAUSE, LEVEL
		FROM information_schema.CHECK_CONSTRAINTS
		WHERE `+mysqlname.SameDatabase("CONSTRAINT_SCHEMA", "?"), mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var constraintName, tableName, checkClause, level string
		if err := rows.Scan(&constraintName, &tableName, &checkClause, &level); err != nil {
			return err
		}
		key := checkClauseKey(tableName, constraintName)
		clauses.byTableName[key] = form.sql(checkClause)
		clauses.columnLevel[key] = strings.EqualFold(level, "Column")
	}
	return rows.Err()
}

func (r *Reader) readNameOnlyCheckConstraintClauses(ctx context.Context, dbName string, form expressionForm, clauses map[string]string) error {
	rows, err := r.db.QueryContext(ctx, `
		SELECT CONSTRAINT_NAME, CHECK_CLAUSE
		FROM information_schema.CHECK_CONSTRAINTS
		WHERE `+mysqlname.SameDatabase("CONSTRAINT_SCHEMA", "?"), mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var constraintName, checkClause string
		if err := rows.Scan(&constraintName, &checkClause); err != nil {
			return err
		}
		clauses[constraintName] = form.sql(checkClause)
	}
	return rows.Err()
}

// parameterDeclaration spells one routine parameter the way CREATE accepts it.
//
// A procedure's parameter carries its mode, and losing one is not cosmetic: a
// parameter with no mode is IN, so a replayed procedure assigns to a local copy
// that is discarded at return. The procedure still exists, still accepts the
// same call, still succeeds, and no longer returns its result
// (stokaro/ptah#2208).
//
// A function's parameter carries none. MySQL reports IN for them in
// information_schema.PARAMETERS all the same, and writing that back is a syntax
// error -- measured on MySQL 9.7: `CREATE FUNCTION f(IN a INT)` answers
// ERROR 1064. So the mode is emitted for procedures only, and the catalog's
// answer for a function is deliberately discarded rather than trusted.
//
// IN is omitted even on a procedure. It is the default, the catalog reports it
// for every parameter that was written without one, and emitting it would
// rewrite a declaration somebody made into a longer one that means the same.
//
// The name is written as a CREATE statement takes it ([mysqlroutine.ParameterName]):
// the catalog reports its value, and a name such as select or p`q, written
// back bare, makes a statement no server parses.
func parameterDeclaration(routineType, mode, name, dataType string) string {
	declaration := mysqlroutine.ParameterName(name) + " " + dataType
	if !strings.EqualFold(routineType, "PROCEDURE") {
		return declaration
	}
	switch strings.ToUpper(strings.TrimSpace(mode)) {
	case "OUT", "INOUT":
		return strings.ToUpper(mode) + " " + declaration
	}
	return declaration
}

// mergeDatabaseCoverage qualifies per-table exceptions before merging.
// A subpartition in one database says nothing about a namesake in another.
func mergeDatabaseCoverage(server, part *catalog.Database, name, dialect string) error {
	claims := part.FeatureCoverage
	if claims.IsZero() {
		return nil
	}
	subjects := claims.SubjectRecords()
	schema := objectidentity.NewBuilder(identifier.ForDialect(dialect)).TableParts(name, "").Schema
	for i := range subjects {
		if subjects[i].Subject.Schema.Empty() {
			subjects[i].Subject.Schema = schema
		}
	}
	qualified, err := schemaext.NewCoverage(claims.Representation(), claims.KindRecords(), subjects)
	if err != nil {
		return err
	}
	if server.FeatureCoverage.IsZero() {
		server.FeatureCoverage = qualified
		return nil
	}
	server.FeatureCoverage, err = server.FeatureCoverage.Merge(qualified)
	return err
}
