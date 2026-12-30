// Package descriptor declares what a database engine states about itself as
// data: its names, its protocol family, how it compares identifiers and how a
// query marks a bound parameter. Shared packages read a [Dialect] instead of
// switching on a dialect's name, so an engine can be added by describing it
// rather than by editing every package that branches on the name.
//
// A [Dialect] holds data only. It has no functions, interfaces or channels, so
// it can cross a process boundary, and a [Registry] can be built from
// descriptors another process sent. What an engine does differently, rather
// than states differently, belongs to its provider's services, not here.
//
// A [Registry] is an immutable, validated set of descriptors. The registry
// every package-level function of core/platform reads is the process
// registry: core/platform seeds it with the built-in engines and extends it
// through platform.Register. Code that needs a set of its own, such as a test
// of an engine Ptah does not ship, builds one with [NewRegistry].
//
// This package checks the parts of a descriptor every reader shares: names,
// aliases, family, the placeholder style, the enumerated schema and role
// values of [Schemas] and [Roles], the names a dialect claims in a URL
// through [URLs] and [Atlas], and the values of [Grammar]. A package that
// interprets a field checks that field's values when it reads them; see
// core/platform/identifier.FromDescriptor.
package descriptor

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// ErrInvalidDescriptor identifies a descriptor whose content is malformed:
// an empty or badly spelled name, an alias that repeats a spelling, a family
// that names no family head, or an undeclared value of an enumerated field.
var ErrInvalidDescriptor = errors.New("invalid dialect descriptor")

// ErrConflict identifies a descriptor that claims a spelling, a file scheme,
// or a docker image or driver another, different descriptor of the same
// registry already owns.
var ErrConflict = errors.New("conflicting dialect descriptor")

// Dialect is the description one database engine gives of itself. The zero
// value is not a valid descriptor: Name and Placeholder are required.
//
// Every field is data. A field added here is added to the built-in
// descriptors and read by the package it is for; a field that would hold
// behavior is a provider service instead.
type Dialect struct {
	// Name is the canonical name every other spelling folds onto, such as
	// "postgres". It uses lowercase ASCII letters, digits, '-', '_' and '+',
	// and begins with a letter.
	Name string `json:"name"`
	// Aliases are the other spellings that select this dialect, in the same
	// alphabet as Name: a driver's name, a URL scheme, a transport spelling
	// such as "mysql+unix". A spelling belongs to one dialect of a registry.
	Aliases []string `json:"aliases,omitempty"`
	// Family names the dialect whose wire protocol and catalog this one
	// speaks, such as "postgres" for CockroachDB. The head of a family names
	// itself; a dialect that shares its protocol with no other leaves it
	// empty. Membership answers which reader and renderer serve a dialect. It
	// says nothing about features: CockroachDB is in the PostgreSQL family and
	// refuses constructs PostgreSQL accepts.
	Family string `json:"family,omitempty"`
	// DefaultSchema is the schema an unqualified name resolves to offline,
	// such as "public". Empty means the connection decides, or the engine has
	// no schemas.
	DefaultSchema string `json:"default_schema,omitempty"`
	// TemporarySchema is the schema whose objects the server makes temporary,
	// such as "temp" on SQLite and "pg_temp" on PostgreSQL. A table, a view or
	// a sequence created in it, and an index or a trigger on one of its
	// tables, belongs to the session that creates it and leaves with the
	// session. On ClickHouse it is the database _temporary_and_external_tables,
	// which the server keeps for temporary and external tables: a table
	// created in it is hidden from every read and leaves when the server
	// restarts. The name compares as the engine compares table names. Empty
	// means no schema name makes an object temporary.
	TemporarySchema string `json:"temporary_schema,omitempty"`
	// TemporarySchemaPrefix begins the name of the schema the server gives
	// one session for its temporary objects, such as "pg_temp_" on
	// PostgreSQL, whose session keeps them in pg_temp_8. An object in a
	// schema whose name begins with it is temporary, as one in
	// TemporarySchema is, or the server refuses it as another session's. The
	// prefix compares as the engine compares table names. Empty means no
	// such schema.
	TemporarySchemaPrefix string `json:"temporary_schema_prefix,omitempty"`
	// TemporaryDatabase is the database the server keeps temporary objects
	// in and creates again, empty, each time it starts, such as tempdb on SQL
	// Server. An object a name places in it, as tempdb.dbo.t or tempdb..t
	// does, is not the schema's and leaves when the server restarts. The name
	// compares without regard to case. Empty means no database name makes an
	// object temporary.
	TemporaryDatabase string `json:"temporary_database,omitempty"`
	// TemporaryTablePrefix begins the name of a table the server makes
	// temporary, such as "#" on SQL Server, which keeps #t and ##t in
	// tempdb. Such a table, and an index or a trigger on it, belongs to the
	// session that creates it. Empty means no table name makes a table
	// temporary.
	TemporaryTablePrefix string `json:"temporary_table_prefix,omitempty"`
	// Identifiers states how the engine compares the names of indexes,
	// tables and columns.
	Identifiers Identifiers `json:"identifiers"`
	// Placeholder is how a statement marks a bound parameter.
	Placeholder Placeholder `json:"placeholder"`

	// Capabilities states how a capability preset is chosen for the dialect,
	// offline and from a server's version string.
	Capabilities Capabilities `json:"capabilities,omitzero"`
	// VulnerabilityScan is "supported" when Ptah can match this engine's
	// server version, "not_applicable" when the engine exposes no server
	// version under the operator's patch control, and empty otherwise.
	VulnerabilityScan string `json:"vulnerability_scan,omitempty"`
	// IdentifierLimit is the longest identifier the engine accepts.
	IdentifierLimit IdentifierLimit `json:"identifier_limit,omitzero"`
	// GrantOptionPerObject reports that a WITH GRANT OPTION grant belongs to
	// the grantee at the whole object rather than to one privilege, so
	// revoking the option from one privilege revokes it from all of them.
	GrantOptionPerObject bool `json:"grant_option_per_object,omitempty"`
	// GrantOptionRevokedWithPrivilege reports that the engine has no
	// statement that takes the grant option from a privilege and leaves the
	// privilege held. A REVOKE takes the privilege and its option together,
	// and with them the privilege from everyone the grantee granted it to. A
	// declared REVOKE GRANT OPTION FOR has nothing to plan, so it is refused.
	// Only the SQL schema reader reads this field. The renderer of an engine
	// that sets it refuses a revoke node with GrantOptionFor set as well,
	// since a comparison of two databases plans one without a declaration;
	// written as a plain REVOKE, it takes the privilege the plan keeps.
	GrantOptionRevokedWithPrivilege bool `json:"grant_option_revoked_with_privilege,omitempty"`
	// TableRevokeTakesOnlyTableGrants reports that a REVOKE on a table takes
	// only a privilege granted on that table, and that the engine refuses one
	// of a privilege the grantee holds nowhere on the table. A grant on the
	// table's database or on every table, held by the grantee, by PUBLIC or by
	// a role either holds, keeps the privilege, and a REVOKE on the table
	// cannot take it away.
	TableRevokeTakesOnlyTableGrants bool `json:"table_revoke_takes_only_table_grants,omitempty"`
	// RoutineRevokeTakesOnlyRoutineGrants reports that a REVOKE on a function
	// or a procedure takes only a privilege granted on that routine, and that
	// the engine refuses one of a privilege the grantee holds nowhere on the
	// routine. A grant on the routine's database or on every routine keeps the
	// privilege, as for a table. A target whose renderer spells no grant on a
	// routine leaves it false, so a declared revoke on one reaches the
	// renderer's refusal rather than being left out of the plan.
	RoutineRevokeTakesOnlyRoutineGrants bool `json:"routine_revoke_takes_only_routine_grants,omitempty"`
	// PublicNamesARole reports that the engine has no grantee every account
	// holds: PUBLIC in a GRANT names a role of that name, and the statement
	// fails where no such role exists. A declared grant to PUBLIC is refused
	// before planning unless the schema declares a role named PUBLIC or the
	// database holds one.
	PublicNamesARole bool `json:"public_names_a_role,omitempty"`
	// ColumnPrivilegeBySpelling reports that a privilege on a column, held
	// through a role, serves only a statement that spells the column the way
	// the GRANT did, although the engine compares column names without case
	// everywhere else. A comparison of column privileges then compares the
	// column by its spelling, and a plan names it as the declaration does.
	ColumnPrivilegeBySpelling bool `json:"column_privilege_by_spelling,omitempty"`
	// NamesFoldBySetting reports that the engine compares database and table
	// names by a setting each server is started with, so one server keeps
	// names apart by case and another compares them without regard to case.
	// A connection reads the setting; a comparison without one does not know
	// it.
	NamesFoldBySetting bool `json:"names_fold_by_setting,omitempty"`
	// AllPrivileges states what the privilege keyword ALL grants on each
	// kind of object, as a catalog read reports it.
	AllPrivileges AllPrivileges `json:"all_privileges,omitzero"`

	// Driver is the database/sql driver a connection to the dialect opens,
	// such as "pgx". A connection may take another driver where the URL asks
	// for another transport: a libsql:// URL selects SQLite and reaches its
	// server through the libsql driver. Empty means Ptah does not connect to
	// the dialect. It uses the alphabet of Name.
	Driver string `json:"driver,omitempty"`
	// WireScheme is the URL scheme the driver reads in place of the dialect's
	// own, such as "postgres" for CockroachDB, whose server speaks the
	// PostgreSQL protocol to a driver that does not know its name. Empty keeps
	// the scheme the URL carries. It uses the alphabet of Name.
	WireScheme string `json:"wire_scheme,omitempty"`
	// URLs states how a database URL of the dialect is read and compared
	// before anything is connected; see urls.go.
	URLs URLs `json:"urls,omitzero"`

	// Query states how the query builder spells what engines spell
	// differently.
	Query Query `json:"query,omitzero"`
	// Scripts states how a script of several statements is cut into them.
	Scripts Scripts `json:"scripts,omitzero"`

	// ConcurrentIndexes reports that the engine's grammar builds and drops an
	// index without blocking writes, as PostgreSQL's CREATE INDEX CONCURRENTLY
	// and DROP INDEX CONCURRENTLY do. Whether a given server takes the
	// statements is a capability; an engine without the grammar has no such
	// statement whatever a capability set claims. The statements commit more
	// than one transaction, so PostgreSQL refuses them inside a transaction
	// block (SQLSTATE 25001), and a generated migration runs them outside its
	// transaction.
	ConcurrentIndexes bool `json:"concurrent_indexes,omitempty"`
	// OnlineAlter is the grammar in which the engine is asked to apply an
	// ALTER TABLE without blocking the writes running against the table:
	// [OnlineAlterAlgorithmLock] or [OnlineAlterNotValid]. Empty has none.
	OnlineAlter OnlineAlter `json:"online_alter,omitempty"`
	// TableRebuild reports that Ptah plans a change the engine has no ALTER
	// TABLE for as the table created again with its rows kept, when the
	// operator asks for it, and refuses the change otherwise. The request is
	// [ptah.run/core/planext.Options.AllowTableRebuild].
	TableRebuild bool `json:"table_rebuild,omitempty"`
	// ReplaceRoutineWithoutDrop reports that the routine CREATE statement
	// replaces a function or procedure of the same kind without dropping its
	// object privileges. The shared routine planner then emits no preceding
	// DROP and no restoration of privileges the replacement already keeps.
	// False retains the planner's separate DROP and CREATE statements.
	ReplaceRoutineWithoutDrop bool `json:"replace_routine_without_drop,omitempty"`

	// Migrations: what the migrator reads.

	// DDLTransactions is the transaction contract the migrator implements for
	// the engine's schema statements, spelled as internal/ddltx spells its
	// classes: "transactional", "implicit_commit" or "no_transaction". Empty
	// means nobody decided, which internal/ddltx reports as unclassified.
	DDLTransactions string `json:"ddl_transactions,omitempty"`
	// RevisionTable states how the migrator keeps its own tables.
	RevisionTable RevisionTable `json:"revision_table,omitzero"`

	// Schema scope, locking and URL display; see scope.go.

	// Schemas states what a schema is on the engine and how a database URL
	// selects one.
	Schemas Schemas `json:"schemas,omitzero"`
	// SystemSchemas states the schemas a PostgreSQL-family engine owns
	// beyond the ones every member of the family owns, as
	// internal/pgsystemschema reads them; see systemschemas.go.
	SystemSchemas SystemSchemas `json:"system_schemas,omitzero"`
	// Roles states which of the roles Ptah manages a schema read leaves out of
	// a description, whether that can be widened, and how a role is dropped.
	Roles Roles `json:"roles,omitzero"`
	// URLValuedParameters are the query parameters of a database URL whose
	// value is a URL of its own, such as the monitoring endpoint of a YDB
	// cluster. A display of the URL hides the credentials inside them too.
	// They are matched without regard to case.
	URLValuedParameters []string `json:"url_valued_parameters,omitempty"`
	// Literals states how a value is written into a statement as a literal.
	Literals Literals `json:"literals,omitzero"`
	// ManagedData states how managed rows are compared and changed.
	ManagedData ManagedData `json:"managed_data,omitzero"`
	// Seeds states how seed files run and are recorded.
	Seeds Seeds `json:"seeds,omitzero"`

	// Identifier spelling and key naming; see identifiers.go.

	// Quoting states how the engine writes an identifier.
	Quoting Quoting `json:"quoting,omitzero"`
	// ColumnKeys is how the server names the key a column's own UNIQUE
	// builds. Empty means the naming is not measured.
	ColumnKeys ColumnKeyNaming `json:"column_keys,omitempty"`

	// Cleanup: what internal/schemaclean reads.

	// Cleanup states what a development database cleanup destroys and how it
	// spells the statements.
	Cleanup Cleanup `json:"cleanup,omitzero"`

	// Lint: what migration lint reads.

	// Lint states how migration lint reads the dialect's migrations.
	Lint Lint `json:"lint,omitzero"`

	// The Atlas contract: what ptah-compat reads; see atlas.go.

	// Atlas states where the engine stands in the Atlas CLI contract: the
	// names an Atlas dev URL gives it and the parts of an Atlas HCL schema
	// that belong to it alone.
	Atlas Atlas `json:"atlas,omitzero"`

	// Reading a schema file; see names.go.

	// Names states how the server resolves a name a schema file writes.
	Names Names `json:"names,omitzero"`
	// IndexNaming states how the server names an index a schema file leaves
	// unnamed. The zero value means the naming is not modeled.
	IndexNaming IndexNaming `json:"index_naming,omitzero"`
	// CheckNaming is how the server names a CHECK a schema file leaves
	// unnamed. Empty keeps the name the rest of Ptah derives.
	CheckNaming CheckNaming `json:"check_naming,omitempty"`
	// CheckNames states where the server refuses a second CHECK of a name, and
	// what it answers. The zero value refuses nothing.
	CheckNames CheckNames `json:"check_names,omitzero"`
	// SecondKeyRefusal is the first line of the error the dialect's driver
	// reports when the server refuses a second primary or unique key over
	// the ordered column list another key of the table holds. Empty means
	// the server takes such a key, and nothing is refused or reordered.
	SecondKeyRefusal string `json:"second_key_refusal,omitempty"`
	// ViewColumnNames is what the server answers to a view whose query does
	// not name its columns. The zero value refuses nothing.
	ViewColumnNames ViewColumnNames `json:"view_column_names,omitzero"`
	// ConstraintNaming is how the server names a CHECK, UNIQUE or FOREIGN
	// KEY a schema file leaves unnamed, and a NOT NULL on a release that
	// names one. Empty keeps the name the rest of Ptah derives.
	ConstraintNaming ConstraintNaming `json:"constraint_naming,omitempty"`
	// Columns states how the server reads a column definition.
	Columns Columns `json:"columns,omitzero"`
	// Statements states how the server reads statements a schema file
	// writes about roles, tables and the objects a feature owner declares.
	Statements Statements `json:"statements,omitzero"`
	// TableOptions are the options the engine's grammar writes after a
	// CREATE TABLE, such as SQLite's STRICT, each with the property of the
	// dialect's own group it sets on the table.
	TableOptions []TableOption `json:"table_options,omitempty"`

	// Dev databases.

	// DevRealm states how Ptah treats a disposable database on this engine:
	// how it names one, keeps two runs from using one at once, gives a test
	// case one of its own and resets one. The zero value names none, and a
	// command that replays migrations into a dev database refuses one.
	DevRealm DevRealm `json:"dev_realm,omitzero"`
	// SchemaIsDatabase reports that a schema is a database: the namespace an
	// unqualified name resolves in is the database the connection selected,
	// read from the URL, rather than a rule of the engine. Two connections to
	// two databases of one server therefore resolve names in two places.
	SchemaIsDatabase bool `json:"schema_is_database,omitempty"`

	// Lowering: how the common model is lowered for the engine.

	// GeneratedTimeouts are the lock and statement timeouts a generated
	// migration file states when one of its statements waits for a lock on a
	// table. Empty states none.
	GeneratedTimeouts GeneratedTimeouts `json:"generated_timeouts,omitzero"`
	// GeneratedColumnDefault is the persistence a generated column is created
	// with when its declaration names none, such as "STORED", "VIRTUAL" or
	// "PERSISTED". Empty creates the column as the declaration states it.
	GeneratedColumnDefault string `json:"generated_column_default,omitempty"`
	// InlineEnum is how a column of an enum is written on an engine that
	// keeps the values on the column rather than in a type of their own.
	// Zero writes the column as declared.
	InlineEnum InlineEnum `json:"inline_enum,omitzero"`
	// ForeignKeysInCreateTable reports that a foreign key is declared inside
	// its table's CREATE TABLE and never added to an existing table, as on
	// SQLite, which has no ALTER TABLE ... ADD CONSTRAINT.
	ForeignKeysInCreateTable bool `json:"foreign_keys_in_create_table,omitempty"`
	// ForeignKeyReferencesCheckedAtCreate reports that the server holds a new
	// foreign key to the referenced-key rule of the target's capabilities when
	// it creates the key: a CREATE TABLE whose foreign key references columns
	// no unique key covers fails there, as PostgreSQL's 42830 does. A schema
	// document holding such a key then describes a state no database of the
	// engine holds. SQLite takes the table and refuses the first write to it,
	// so it is not set there.
	ForeignKeyReferencesCheckedAtCreate bool `json:"foreign_key_references_checked_at_create,omitempty"`
	// IndexesBeforeForeignKeys reports that every index a schema declares is
	// created before the schema's foreign keys are added, because the server
	// builds an index of its own for a foreign key no declared index covers, as
	// the MySQL family does.
	IndexesBeforeForeignKeys bool `json:"indexes_before_foreign_keys,omitempty"`
	// Lexical is how the engine's SQL text differs from the standard: how
	// the shared SQL lexer tokenizes it and how the scanner of routine and
	// view bodies reads it.
	Lexical Lexical `json:"lexical,omitzero"`
	// Comparison: what migration/schemadiff and its helpers read.

	// Comparison states facts about the engine that comparing a declaration
	// with a catalog depends on.
	Comparison Comparison `json:"comparison,omitzero"`
	// Rounding states how a plan reads whether a type change that rounds or
	// cuts values without an error would change a value the column holds.
	Rounding Rounding `json:"rounding,omitzero"`

	// Preparation states how a declared schema is prepared for the engine
	// before it is rendered or compared.
	Preparation Preparation `json:"preparation,omitzero"`

	// Conversion states what the readers and converters of schema documents
	// read of the engine where engines differ.
	Conversion Conversion `json:"conversion,omitzero"`

	// Reach states the calls of the engine's grammar that reach outside the
	// database a statement is sent to; see reach.go.
	Reach Reach `json:"reach,omitzero"`

	// DiffClauses lists the optional clauses accepted in generated migrations.
	DiffClauses DiffClauses `json:"diff_clauses,omitzero"`

	// Grammar states where the engine's DDL grammar differs, as the shared
	// DDL parser reads it; see grammar.go.
	Grammar Grammar `json:"grammar,omitzero"`

	// Clean checks, schema attributes and plan qualifiers: what
	// internal/migrateclean, internal/atlasschema and internal/atlasmigrate
	// read.

	// CleanCheck states how Ptah tells whether a database holds anything
	// before it adopts the database or resets it as a dev database; see
	// cleancheck.go.
	CleanCheck CleanCheck `json:"clean_check,omitzero"`
	// SchemaAttributesQuery is the catalog query that selects the default
	// character set and the default collation of one schema, binding the
	// schema's name. Empty means a schema carries neither.
	SchemaAttributesQuery string `json:"schema_attributes_query,omitempty"`
	// QualifierRefusal says why a planned migration is not rewritten to name
	// another schema on the engine, as a schema qualifier such as `migrate
	// diff --qualifier` asks. Empty means the rewrite runs.
	QualifierRefusal string `json:"qualifier_refusal,omitempty"`

	// Foreign key naming: what internal/sqlschema, the comparison and the
	// generator's backing index cleanup read; see names.go.

	// ForeignKeyNaming is how the server names a foreign key a schema file
	// leaves unnamed, and the index it builds for the key. Empty leaves the
	// key's name to ConstraintNaming.
	ForeignKeyNaming ForeignKeyNaming `json:"foreign_key_naming,omitempty"`

	// Directives, replays and generated migrations: what
	// internal/ptahdirective, internal/migrationreplay and internal/txrequire
	// read.

	// Migration states how migration files are read, replayed and generated
	// for the engine; see migration.go.
	Migration Migration `json:"migration,omitzero"`

	// Foreign key name rules: what internal/sqlschema and the comparison read
	// beside ForeignKeyNaming; see names.go.

	// ForeignKeyNameRules states where the server keeps other names for an
	// unnamed foreign key than another server of the same ForeignKeyNaming.
	// It is empty where ForeignKeyNaming is.
	ForeignKeyNameRules ForeignKeyNameRules `json:"foreign_key_name_rules,omitzero"`

	// Transactions: what migration/seeder and internal/schemaclean read.

	// Savepoint is how the engine spells a savepoint inside a transaction;
	// see savepoint.go. The zero value is an engine with no savepoint.
	Savepoint Savepoint `json:"savepoint,omitzero"`

	// ScanLock is how the engine keeps writers out of a table between the
	// last read of its rows for a [Rounding] change and the statement that
	// converts the column; see scanlock.go. internal/roundingscan reads it.
	ScanLock ScanLock `json:"scan_lock,omitzero"`
}

// DevRealm states how Ptah names the dev database a connection selected and
// serializes the runs that use it. internal/devlock reads it, and checks the
// enumerated values when it does.
type DevRealm struct {
	// Identity is where the name of the dev database comes from. "query"
	// runs Query, which selects the name of the database the session is in.
	// "file" runs Query, which selects the path of the file that holds the
	// database, and names the file by its identity on disk; an empty path is
	// an in-memory database. "writer" asks the connection's schema writer,
	// for an engine whose dev database is a realm only the writer can name.
	// Empty names none.
	Identity string `json:"identity,omitempty"`
	// Query is the statement Identity "query" and "file" run, such as
	// "SELECT current_database()". It selects one value.
	Query string `json:"query,omitempty"`
	// ServerQuery selects what names the server itself, for a connection that
	// holds a whole server rather than one database. Empty means no
	// connection to the engine holds a whole server.
	ServerQuery string `json:"server_query,omitempty"`
	// ClusterQuery selects a stable identifier shared by databases in one
	// physical cluster. A different value proves two same-name databases live
	// in distinct clusters; an unavailable value proves nothing.
	ClusterQuery string `json:"cluster_query,omitempty"`
	// FileLock is how runs are serialized where the server takes no advisory
	// lock: "local" with a lock file on this machine, and "loopback" with one
	// too, refused unless the URL names this machine, since a file lock
	// cannot serialize runs on two machines. Empty refuses the dev database.
	FileLock string `json:"file_lock,omitempty"`
	// AccountSchema reports that the connected account owns the default
	// schema. A shadow uses a different account by construction.
	AccountSchema bool `json:"account_schema,omitempty"`

	// ScratchDatabase reports that the server gives a test case a database
	// of its own: CREATE DATABASE creates one beside the database the URL
	// names, DROP DATABASE removes it, and the URL with its name in place of
	// the database's addresses it. An engine without it may still isolate a
	// case through a service of its own.
	ScratchDatabase bool `json:"scratch_database,omitempty"`
	// DropSchema is the statement that drops a schema and everything in it
	// when a disposable database is reset, with %s standing for the schema
	// name in double quotes. Empty means a reset leaves the schemas alone,
	// and the default schema is always left.
	DropSchema string `json:"drop_schema,omitempty"`
}

// OnlineAlter is a grammar for asking the server to apply an ALTER TABLE
// without blocking writes.
type OnlineAlter string

const (
	// OnlineAlterAlgorithmLock is the MySQL family's ALGORITHM= and LOCK=
	// clauses, which the server refuses when it cannot honor them.
	OnlineAlterAlgorithmLock OnlineAlter = "algorithm-lock"
	// OnlineAlterNotValid is PostgreSQL's NOT VALID constraint, validated by a
	// second statement whose scan takes a weaker lock. The addition's lock is
	// held to commit, so the validation gains the weaker lock only when it
	// commits apart from the addition, and a generated migration keeps the
	// validation out of a transaction.
	OnlineAlterNotValid OnlineAlter = "not-valid"
)

// GeneratedTimeouts are the timeouts a generated migration file states, each a
// duration in the spelling the migration directives read, such as "3s".
type GeneratedTimeouts struct {
	// Lock bounds how long a statement waits for a lock.
	Lock string `json:"lock,omitempty"`
	// Statement bounds how long a statement runs.
	Statement string `json:"statement,omitempty"`
}

// InlineEnum is how a column of an enum holds its values.
type InlineEnum struct {
	// Type is the column's type. [InlineEnumValues] lists the values in the
	// type, as MySQL's ENUM('a', 'b'); [InlineEnumNumbered] lists them
	// numbered, as ClickHouse's Enum8('a' = 1, 'b' = 2). Any other type, such
	// as "TEXT", holds the values under a CHECK.
	Type string `json:"type,omitempty"`
	// Check is how that CHECK names the column: [InlineEnumCheckBare] as
	// written, or [InlineEnumCheckQuoted] spelled as the engine spells an
	// identifier. Empty writes no CHECK.
	Check string `json:"check,omitempty"`
	// TrailingSpacesRemoved reports that the server removes the trailing
	// spaces of each value when it creates the column, as MySQL and MariaDB
	// do: ENUM('ok ') is stored as ENUM('ok'), and ENUM(' ') as ENUM('').
	// They do the same to each member of a SET type, in every character set
	// except binary, which keeps the spaces. A declared value that ends in a
	// space, in a column of another character set, then never matches what a
	// read of the column reports, so the validation of a declaration refuses
	// it. The render does not, because it also describes what a server holds,
	// and a binary column can hold such a value. A leading space is kept, and
	// so is any other trailing character, such as a tab.
	TrailingSpacesRemoved bool `json:"trailing_spaces_removed,omitempty"`
}

const (
	// InlineEnumValues is the [InlineEnum.Type] that lists the values in the
	// column type.
	InlineEnumValues = "values"
	// InlineEnumNumbered is the [InlineEnum.Type] that lists the values
	// numbered in the column type.
	InlineEnumNumbered = "numbered"
	// InlineEnumCheckBare is the [InlineEnum.Check] that names the column as
	// written.
	InlineEnumCheckBare = "bare"
	// InlineEnumCheckQuoted is the [InlineEnum.Check] that names the column as
	// the engine spells an identifier.
	InlineEnumCheckQuoted = "quoted"
)

// Identifiers states how an engine compares identifiers offline. The values
// are spelled as core/platform/identifier spells its IndexNamespace and
// Comparison values, and that package checks them when it reads them.
type Identifiers struct {
	// IndexNamespace is where an index name must be unique: "table" or
	// "schema".
	IndexNamespace string `json:"index_namespace"`

	// ConstraintNamesPerType permits a name to identify different kinds
	// of constraints on the same table.
	ConstraintNamesPerType bool `json:"constraint_names_per_type,omitempty"`
	// TableNamespace names the kinds of object that take their names from the
	// namespace the tables of a schema take theirs from, so the server refuses
	// an object under a name another of them holds. A SQL schema file that
	// declares two of them under one name is refused as it is read, before
	// any statement runs. The zero value states nothing, and no such file is
	// refused.
	// Where the server cuts long names ([IdentifierLimit]), the reader follows
	// every namespace the server keeps whatever this says.
	TableNamespace TableNamespace `json:"table_namespace,omitzero"`
	// Triggers states where the engine keeps trigger names and how it
	// compares them. A SQL schema file that declares a trigger under a name
	// the server refuses is refused as it is read. The zero value states
	// nothing, and no trigger name is followed: an engine without triggers,
	// or one that keeps them with the objects of other kinds, which
	// [Comparison.SharedObjectNamespace] states and a plan refuses.
	Triggers TriggerNames `json:"triggers,omitzero"`
	// IndexNames is how two index names compare, such as "exact".
	IndexNames string `json:"index_names"`
	// TableNames is how two table names compare.
	TableNames string `json:"table_names"`
	// ColumnNames is how two column names compare.
	ColumnNames string `json:"column_names"`
	// UnquotedFold is the case the engine records a name written without
	// quotes in, "upper" or "lower", on an engine that keeps a quoted name's
	// spelling exactly. Empty states no fold. Where it is set, a catalog name
	// that is a plain identifier and not in that case was created quoted, so
	// no unquoted name reaches it: it compares exactly, and a statement names
	// it quoted. Any other value is refused when the registry is built
	// ([ErrInvalidDescriptor]); [UnquotedFolds] lists the accepted ones. SQL
	// text compared offline reads the lower fold from
	// [Comparison.QuotedNamesKeepCase], which "upper" contradicts.
	UnquotedFold string `json:"unquoted_fold,omitempty"`
	// BareChars lists the characters besides ASCII letters, digits and the
	// underscore that a name written without quotes may hold after its first
	// character, such as "$#" on Oracle. A plain identifier is one made of
	// those characters, and a dialect that writes names bare writes it bare.
	// Empty means a plain identifier holds ASCII letters, digits and the
	// underscore only. Only ASCII punctuation is accepted, and never a quote
	// character or a dot.
	BareChars string `json:"bare_chars,omitempty"`
	// LetterFirst reports that a name written without quotes starts with an
	// ASCII letter. Oracle sets it, since a leading underscore answers
	// ORA-00911 there, so a name such as _a is written quoted. False lets a
	// plain identifier start with a letter or an underscore.
	LetterFirst bool `json:"letter_first,omitempty"`
}

// TableNamespace names the kinds of object that share one namespace per schema
// with tables. A kind left false keeps a namespace of its own, or does not
// exist on the server.
type TableNamespace struct {
	// Views reports that a view takes its name from the tables' namespace.
	Views bool `json:"views,omitempty"`
	// MaterializedViews reports that a materialized view takes its name from
	// the tables' namespace.
	MaterializedViews bool `json:"materialized_views,omitempty"`
	// Sequences reports that a sequence takes its name from the tables'
	// namespace.
	Sequences bool `json:"sequences,omitempty"`
	// Indexes reports that an index takes its name from the tables'
	// namespace.
	Indexes bool `json:"indexes,omitempty"`
	// ReplaceTakesOtherKinds reports that CREATE OR REPLACE VIEW replaces an
	// object of another kind that holds its name. Without it the server
	// refuses the statement over a table or a sequence, as it refuses one
	// with no OR REPLACE, and a SQL schema file that does it is refused.
	ReplaceTakesOtherKinds bool `json:"replace_takes_other_kinds,omitempty"`
	// IndexGuardsApart reports that IF NOT EXISTS skips a CREATE INDEX only
	// over an index, and a CREATE TABLE or a CREATE VIEW only over a table or
	// a view: the server keeps indexes in a namespace of their own for the
	// guard, and refuses a guarded statement over a name the other side
	// holds. Without it IF NOT EXISTS skips the statement over every kind of
	// object the tables' namespace holds.
	IndexGuardsApart bool `json:"index_guards_apart,omitempty"`
	// ViewGuardsOwnKinds reports that IF NOT EXISTS skips a CREATE VIEW or a
	// CREATE MATERIALIZED VIEW only over a view or a materialized view, and
	// that the server refuses it over a table or a sequence. Without it IF
	// NOT EXISTS skips the statement over every kind the guard skips over.
	ViewGuardsOwnKinds bool `json:"view_guards_own_kinds,omitempty"`
}

// TriggerNames states where the engine keeps the names of triggers.
type TriggerNames struct {
	// Namespace is where a trigger name must be unique: "table", or "schema"
	// where the triggers of every table of a schema share one namespace. Any
	// other value is refused when the registry is built
	// ([ErrInvalidDescriptor]).
	Namespace string `json:"namespace,omitempty"`
	// Comparison is how two trigger names compare where it differs from how
	// two table names compare, such as "ascii_folded_non_ascii_unknown".
	// Empty compares them as table names, the name folding a connection read
	// included.
	Comparison string `json:"comparison,omitempty"`
	// GuardsOwnTable reports that IF NOT EXISTS skips a CREATE TRIGGER only
	// over a trigger of its name on its own table, and that the server
	// refuses it over one on another table. Without it IF NOT EXISTS skips
	// the statement over any trigger of the name the namespace holds.
	GuardsOwnTable bool `json:"guards_own_table,omitempty"`
}

// Placeholder is how a statement marks a bound parameter.
type Placeholder string

const (
	// PlaceholderQuestion marks every parameter with "?".
	PlaceholderQuestion Placeholder = "question"
	// PlaceholderDollar numbers parameters "$1", "$2" and so on.
	PlaceholderDollar Placeholder = "dollar"
	// PlaceholderAtP numbers parameters "@p1", "@p2" and so on.
	PlaceholderAtP Placeholder = "at-p"
	// PlaceholderColon numbers parameters ":1", ":2" and so on.
	PlaceholderColon Placeholder = "colon"
	// PlaceholderDollarNamed names parameters "$p1", "$p2" and so on, as
	// declared query parameters rather than positions.
	PlaceholderDollarNamed Placeholder = "dollar-named"
)

// Placeholders returns every declared placeholder style.
func Placeholders() []Placeholder {
	return []Placeholder{PlaceholderQuestion, PlaceholderDollar, PlaceholderAtP, PlaceholderColon, PlaceholderDollarNamed}
}

// Spellings returns Name followed by Aliases, as a new slice.
func (d Dialect) Spellings() []string {
	return append([]string{d.Name}, d.Aliases...)
}

// Clone returns a deep copy of d: nothing reachable from the copy is shared
// with d.
func (d Dialect) Clone() Dialect {
	var clone Dialect
	deepCopy(reflect.ValueOf(&clone).Elem(), reflect.ValueOf(d))
	return clone
}

// Equal reports whether d and other state the same things. A nil slice or map
// and an empty one are equal.
func (d Dialect) Equal(other Dialect) bool {
	return reflect.DeepEqual(d.canonical(), other.canonical())
}

// canonical returns a copy in which every empty slice and map is nil, so
// Equal does not tell them apart.
func (d Dialect) canonical() Dialect {
	clone := d.Clone()
	emptyToNil(reflect.ValueOf(&clone).Elem())
	return clone
}

// validate checks the fields every reader shares. The family is checked by
// the registry, which knows the other descriptors.
func (d Dialect) validate() error {
	if !validSpelling(d.Name) {
		return fmt.Errorf("%w: name %q must be lowercase ASCII letters, digits, '-', '_' or '+', beginning with a letter", ErrInvalidDescriptor, d.Name)
	}
	seen := map[string]bool{d.Name: true}
	for _, alias := range d.Aliases {
		if !validSpelling(alias) {
			return fmt.Errorf("%w: dialect %q: alias %q must be lowercase ASCII letters, digits, '-', '_' or '+', beginning with a letter", ErrInvalidDescriptor, d.Name, alias)
		}
		if seen[alias] {
			return fmt.Errorf("%w: dialect %q spells %q twice", ErrInvalidDescriptor, d.Name, alias)
		}
		seen[alias] = true
	}
	if !slices.Contains(Placeholders(), d.Placeholder) {
		return fmt.Errorf("%w: dialect %q: placeholder %q is not one of %q", ErrInvalidDescriptor, d.Name, d.Placeholder, Placeholders())
	}
	// Each check reads one part of the descriptor; the first refusal stands.
	checks := []func() error{
		d.validateConnection,
		d.validateURLs,
		d.validateAtlas,
		d.validateScope,
		d.validateIdentifiers,
		d.validateNames,
		d.validateLexical,
		d.validateScripts,
		d.validateReach,
		d.validateGrammar,
		d.validateCleanCheck,
		d.validateSystemSchemas,
		d.validateMigration,
		d.validateCleanup,
		d.validateComparison,
		d.validateRevisionTable,
		d.validateAllPrivileges,
		d.validateRounding,
		d.validateScanLock,
		d.validateConversion,
	}
	for _, check := range checks {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// validSpelling reports whether value is a name or alias: lowercase ASCII
// letters, digits, '-', '_' and '+', beginning with a letter.
func validSpelling(value string) bool {
	if value == "" || value[0] < 'a' || value[0] > 'z' {
		return false
	}
	return strings.IndexFunc(value, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '+'
	}) < 0
}

// deepCopy copies src into dst, allocating every slice and map anew. A
// descriptor holds data only, which is what lets one function copy every
// field a later change adds.
//
// The value is copied whole, and then each slice and map in it is replaced by
// a copy of its own. Most of a descriptor is scalars, and setting each one
// through reflection is most of what a field-by-field copy costs.
func deepCopy(dst, src reflect.Value) {
	dst.Set(src)
	ownReferences(dst, src)
}

// ownReferences replaces every slice and map reachable from dst, a copy of
// src, with a copy of its own.
func ownReferences(dst, src reflect.Value) {
	switch src.Kind() {
	case reflect.Struct:
		for _, index := range referenceFields(src.Type()) {
			ownReferences(dst.Field(index), src.Field(index))
		}
	case reflect.Slice:
		if src.IsNil() {
			return
		}
		copied := reflect.MakeSlice(src.Type(), src.Len(), src.Len())
		reflect.Copy(copied, src)
		if holdsReferences(src.Type().Elem()) {
			for i := range src.Len() {
				ownReferences(copied.Index(i), src.Index(i))
			}
		}
		dst.Set(copied)
	case reflect.Map:
		if src.IsNil() {
			return
		}
		copied := reflect.MakeMapWithSize(src.Type(), src.Len())
		deep := holdsReferences(src.Type().Elem())
		iter := src.MapRange()
		for iter.Next() {
			value := iter.Value()
			if deep {
				owned := reflect.New(value.Type()).Elem()
				owned.Set(value)
				ownReferences(owned, value)
				value = owned
			}
			copied.SetMapIndex(iter.Key(), value)
		}
		dst.Set(copied)
	default:
	}
}

// referenceFieldIndexes holds, for each struct type [referenceFields] was
// asked about, the answer. It depends on the type alone.
var referenceFieldIndexes sync.Map

// referenceFields returns the indexes of the fields of the struct type t that
// hold a slice or a map, directly or through a struct.
func referenceFields(t reflect.Type) []int {
	if known, found := referenceFieldIndexes.Load(t); found {
		if indexes, isIndexes := known.([]int); isIndexes {
			return indexes
		}
	}
	var indexes []int
	for index := range t.NumField() {
		if holdsReferences(t.Field(index).Type) {
			indexes = append(indexes, index)
		}
	}
	referenceFieldIndexes.Store(t, indexes)
	return indexes
}

// holdsReferences reports whether a value of type t holds a slice or a map,
// which a copy of it would share.
func holdsReferences(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Slice, reflect.Map:
		return true
	case reflect.Struct:
		return len(referenceFields(t)) > 0
	default:
		return false
	}
}

// emptyToNil replaces every empty slice and map reachable from value with nil.
func emptyToNil(value reflect.Value) {
	switch value.Kind() {
	case reflect.Struct:
		for _, field := range value.Fields() {
			emptyToNil(field)
		}
	case reflect.Slice:
		if value.Len() == 0 {
			value.Set(reflect.Zero(value.Type()))
			return
		}
		for i := range value.Len() {
			emptyToNil(value.Index(i))
		}
	case reflect.Map:
		if value.Len() == 0 {
			value.Set(reflect.Zero(value.Type()))
			return
		}
		iter := value.MapRange()
		for iter.Next() {
			element := reflect.New(value.Type().Elem()).Elem()
			element.Set(iter.Value())
			emptyToNil(element)
			value.SetMapIndex(iter.Key(), element)
		}
	default:
	}
}

// ViewColumnNames states the errors of a server that creates no view with a
// column its query does not name, or names twice. A plan that creates or
// replaces such a view is refused before its first statement, with the error. It
// also states where the catalog keeps the names.
type ViewColumnNames struct {
	// Unnamed is the error a CREATE VIEW answers whose query selects an
	// expression without an alias and states no column list. A materialized
	// view is not meant: Oracle names such a column itself there. Empty means
	// the server names the column.
	Unnamed string `json:"unnamed,omitempty"`
	// Repeated is the error a view or a materialized view answers whose query
	// gives two columns one name. Empty refuses no such view.
	Repeated string `json:"repeated,omitempty"`
	// Expressions are the bare words, in upper case, that are an expression
	// and no column, such as SYSDATE.
	Expressions []string `json:"expressions,omitempty"`
	// ListedApart reports that the catalog keeps the column list of a CREATE
	// VIEW apart from the query, so a description made of the query alone
	// leaves the names out. A plan that changes only the names of a view's
	// columns is reported with both lists.
	ListedApart bool `json:"listed_apart,omitempty"`
}
