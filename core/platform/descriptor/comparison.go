package descriptor

import "fmt"

// Comparison states facts about an engine that comparing a declared schema
// with its catalog depends on. The registry validates the enumerated values.
// The zero value describes an engine with none of these properties.
type Comparison struct {
	// DeclaredRenames reports that comparison can project the target's
	// observed table and column references after an explicit rename.
	DeclaredRenames bool `json:"declared_renames,omitempty"`
	// ForeignKeysOutside reports that a foreign key may name a table outside
	// the schemas a description holds, and the engine accepts it; an
	// unqualified table is then in DefaultSchema.
	ForeignKeysOutside bool `json:"foreign_keys_outside,omitempty"`
	// VerbatimTableNames reports that a table is identified by the exact
	// bytes the catalog holds rather than by the name comparison rules.
	VerbatimTableNames bool `json:"verbatim_table_names,omitempty"`
	// UniqueIndexStandsAlone reports that a unique index backs no UNIQUE
	// constraint: the two are separate objects, or the engine has no UNIQUE
	// constraint at all.
	UniqueIndexStandsAlone bool `json:"unique_index_stands_alone,omitempty"`
	// DeclaredSchemas reports that a schema the desired state declares and the
	// read does not hold is planned for creation, whether or not anything is in
	// it. It holds where a schema is a namespace inside one database and the
	// reader reports the schemas a comparison reads. ServerDatabases is the same
	// question where a schema is a database of a server.
	DeclaredSchemas bool `json:"declared_schemas,omitempty"`
	// ForeignKeyBackingIndex reports that the server creates and reports an
	// index for every foreign key.
	ForeignKeyBackingIndex bool `json:"foreign_key_backing_index,omitempty"`
	// ForeignKeyHoldsItsKey reports that a foreign key depends on the one index
	// that enforces the key it references, whatever else covers those columns,
	// and that the server refuses to drop that index while the foreign key
	// exists. A plan that removes the key drops the foreign key first and adds
	// it back once a key is there to reference.
	ForeignKeyHoldsItsKey bool `json:"foreign_key_holds_its_key,omitempty"`
	// ForeignKeyMatchesKeyInAnyOrder reports that a foreign key may reference a
	// unique key's columns in another order than the key lists them. PostgreSQL,
	// CockroachDB and SQLite take REFERENCES parent (a, b) over PRIMARY KEY (b, a),
	// while MySQL answers with Error 6125 and MariaDB with errno 150.
	ForeignKeyMatchesKeyInAnyOrder bool `json:"foreign_key_matches_key_in_any_order,omitempty"`
	// ForeignKeyRequiresImmediateKey excludes DEFERRABLE keys from foreign key targets.
	ForeignKeyRequiresImmediateKey bool `json:"foreign_key_requires_immediate_key,omitempty"`
	// ForeignKeyRequiresConstraint excludes standalone unique indexes from foreign key targets.
	ForeignKeyRequiresConstraint bool `json:"foreign_key_requires_constraint,omitempty"`
	// ForeignKeyChecksSetNullAtWrite allows SET NULL on a required column at definition time.
	ForeignKeyChecksSetNullAtWrite bool `json:"foreign_key_checks_set_null_at_write,omitempty"`
	// ForeignKeyTypeComparison selects the target's rules for comparable column types.
	ForeignKeyTypeComparison string `json:"foreign_key_type_comparison,omitempty"`
	// ColumnPrimaryKeyIsTheTablesKey reports that a primary key a column declares
	// is compared as the table's key where the table holds another key or none:
	// the planner has a statement for a change of the key, in both directions, and
	// none that a column's primary_key flag can say on its own.
	ColumnPrimaryKeyIsTheTablesKey bool `json:"column_primary_key_is_the_tables_key,omitempty"`
	// GeneratedKeyIsColumnFlag reports that the read carries a primary key the
	// server named itself only as the primary_key flag of its columns, never as
	// a constraint. A diff that takes such a key away names no constraint, and
	// the plan drops the table's key with a statement that names none.
	GeneratedKeyIsColumnFlag bool `json:"generated_key_is_column_flag,omitempty"`
	// ConstraintChangesRebuild reports that the planner changes table constraints
	// by rebuilding the table from its declaration. The constraint definition
	// can identify the change without a name to use in DROP CONSTRAINT.
	ConstraintChangesRebuild bool `json:"constraint_changes_rebuild,omitempty"`
	// InternalIndexPrefix begins the name of an index the engine builds for
	// itself and no statement can name, such as SQLite's autoindexes.
	InternalIndexPrefix string `json:"internal_index_prefix,omitempty"`
	// OmitsIndexPredicates reports that rendering projects a partial index
	// to a full index and warns about the omitted predicate.
	OmitsIndexPredicates bool `json:"omits_index_predicates,omitempty"`
	// ExpressionProbes is the catalog the server is asked how it stores a
	// declared expression: "pg-catalog" (CHECK, column, trigger, view and
	// routine spellings, through PostgreSQL's catalog functions),
	// "sys-catalog" (CHECK and computed column expressions, through SQL
	// Server's), or empty for none.
	ExpressionProbes string `json:"expression_probes,omitempty"`
	// BatchExpressionProbes permits reusing temporary relation names after
	// rolling back to a savepoint within one probe transaction.
	BatchExpressionProbes bool `json:"batch_expression_probes,omitempty"`
	// ProbeViewsInSchema reports that an expression probe creates its view
	// in a schema rather than as a temporary view.
	ProbeViewsInSchema bool `json:"probe_views_in_schema,omitempty"`
	// TemporaryTablesSetting names the session setting that makes temporary
	// tables available, on a server that refuses them while it is off.
	// Expression probes enable it before creating their temporary table.
	// Empty where temporary tables need no setting.
	TemporaryTablesSetting string `json:"temporary_tables_setting,omitempty"`
	// RewritesGeneratedExpressions reports that the server stores a
	// generated column's expression in a form of its own, so only the server
	// can say what a declaration becomes.
	RewritesGeneratedExpressions bool `json:"rewrites_generated_expressions,omitempty"`
	// RewritesRoutineBodies reports that the server stores a routine body in
	// a form of its own, reflowed and qualified, rather than as written.
	RewritesRoutineBodies bool `json:"rewrites_routine_bodies,omitempty"`
	// StoredBodyNamesDatabase reports that the server stores a routine or
	// view body with each relation it names qualified by the body's database,
	// each relation a constant casts to REGCLASS as the relation's OID, and
	// each enum constant as the label's bytes annotated with the type's OID. A
	// read takes that qualifier off, writes each such relation OID as the name
	// of its relation and each such constant as its label cast to the type's
	// name, so two databases that hold one routine or view read the same
	// body, and a plan written from a read runs on another database.
	StoredBodyNamesDatabase bool `json:"stored_body_names_database,omitempty"`
	// ProbesSQLStandardBodies reports that a routine probe may carry a
	// declared SQL-standard body, `BEGIN ATOMIC ... END` or `RETURN
	// expression`. The server keeps such a body parsed and prints it with
	// pg_get_function_sqlbody in its own spelling, and a routine the probe
	// creates in pg_temp leaves with the probe's rollback.
	ProbesSQLStandardBodies bool `json:"probes_sql_standard_bodies,omitempty"`
	// RolePasswords reports that the catalog can say whether a role has a
	// password, which a comparison that sets one must establish first.
	RolePasswords bool `json:"role_passwords,omitempty"`
	// DoubleQuotedStrings reports that a double-quoted token is a string
	// literal, as it is under MySQL's default SQL mode, rather than a name.
	DoubleQuotedStrings bool `json:"double_quoted_strings,omitempty"`
	// QuotedNamesKeepCase reports that a double-quoted name keeps the case it
	// is written in while a name written without quotes is folded to lower
	// case, as in PostgreSQL. SQL text compared offline then keeps a quoted
	// name holding an upper-case letter apart from every bare spelling:
	// "A".src and a.src read two schemas. It states the lower fold for SQL
	// text, where [Identifiers.UnquotedFold] states a fold for catalog names,
	// and a descriptor that sets it with the upper fold is refused when the
	// registry is built ([ErrInvalidDescriptor]).
	QuotedNamesKeepCase bool `json:"quoted_names_keep_case,omitempty"`
	// RestrictIsNoAction reports that a RESTRICT referential action means
	// what NO ACTION does, as InnoDB implements both.
	RestrictIsNoAction bool `json:"restrict_is_no_action,omitempty"`
	// PrimaryKeyParts reports that a read says which columns of a primary key
	// are descending or indexed by a prefix. No plan replaces a key for a
	// difference in them alone, so the comparison refuses one by name.
	PrimaryKeyParts bool `json:"primary_key_parts,omitempty"`
	// PrimaryKeyRenames reports that a statement renames a primary key in place,
	// so a declared name over the columns the key holds is a rename, with no
	// rebuild of the key and nothing to do for a foreign key over it.
	PrimaryKeyRenames bool `json:"primary_key_renames,omitempty"`
	// CheckRenames reports that a statement renames a CHECK in place, so a
	// name the author writes over a CHECK the server named, of the same
	// condition, is a rename rather than a drop and an add.
	CheckRenames bool `json:"check_renames,omitempty"`

	// IdentityColumns reports that a read says which identity generation a
	// column holds, and that ALTER COLUMN adds, changes and drops it, so a
	// column's identity is compared with its declaration.
	IdentityColumns bool `json:"identity_columns,omitempty"`
	// IdentitySequenceOptions reports that identity columns support changes
	// to their sequence properties through ALTER COLUMN SET.
	IdentitySequenceOptions bool `json:"identity_sequence_options,omitempty"`
	// IdentityOptionsOracle reports that the option list of an identity column
	// is Oracle's, and that MODIFY changes the options it names and keeps the
	// others. A start is not compared: given to an existing identity it
	// restarts the counter over the values the column holds.
	IdentityOptionsOracle bool `json:"identity_options_oracle,omitempty"`
	// IdentityCacheFloor is the fewest values the sequence behind an identity
	// column caches: the server raises a smaller cache to it and reports the
	// raised value, so a declared smaller cache is no difference. Zero means
	// the server keeps what is declared.
	IdentityCacheFloor int64 `json:"identity_cache_floor,omitempty"`
	// FixedIdentitySeed reports that an identity column keeps the start and the
	// increment it was created with: a read says both, and no statement
	// changes either. A declaration that states others is then a difference
	// the planner refuses by name.
	FixedIdentitySeed bool `json:"fixed_identity_seed,omitempty"`
	// AutoIncrementIdentity reports that the target builds every
	// auto-increment column as an identity column and that a read says which
	// generation each holds, so a column's identity is compared with the one
	// the declaration builds: its declared generation, or BY_DEFAULT for an
	// auto-increment flag or a counter type. A serial spelling is that identity
	// rather than a sequence of the column's own, which is how it differs from
	// IdentityColumns.
	AutoIncrementIdentity bool `json:"auto_increment_identity,omitempty"`

	// SequenceStartIsNextValue reports that the start a read reports for a
	// sequence is the next value the sequence issues, rounded up to the end of
	// its cached block, rather than the START WITH it was created with, as
	// Oracle's LAST_NUMBER is. A declared start the counter has reached, at
	// or below the read start for an ascending sequence and at or above it for
	// a descending one, compares equal.
	SequenceStartIsNextValue bool `json:"sequence_start_is_next_value,omitempty"`

	// SerialOwnsSequence reports that a column of a serial type draws from a
	// sequence it owns, so a plan makes a plain column serial with a sequence of
	// its own, a default and an owner.
	SerialOwnsSequence bool `json:"serial_owns_sequence,omitempty"`
	// SerialSequenceType reports that the sequence a serial column owns has an
	// integer type of its own, which ALTER COLUMN TYPE leaves as it is, so a
	// comparison compares that type with the one the declared serial type
	// builds, and a plan changes it with ALTER SEQUENCE ... AS.
	SerialSequenceType bool `json:"serial_sequence_type,omitempty"`
	// SerialDefault is the default a column of a serial type holds where it
	// owns no sequence, so a plan makes a plain column serial with that default.
	SerialDefault string `json:"serial_default,omitempty"`
	// PrimaryKeyName is the name the server gives every primary key, such as
	// "PRIMARY". Empty means a primary key keeps the name it is declared
	// with, and one declared with none is named after its table.
	PrimaryKeyName string `json:"primary_key_name,omitempty"`
	// PrimaryKeyUnnamed reports that a primary key has no name on the
	// server: the key is a clause of the table rather than a constraint, so
	// no statement creates it under a name and no catalog keeps one. A name
	// a declaration gives the key is lost where the table is created. A
	// descriptor that sets it states no PrimaryKeyName.
	PrimaryKeyUnnamed bool `json:"primary_key_unnamed,omitempty"`
	// ConstraintComments reports that a constraint carries a comment the
	// catalog reports, so a changed comment is a changed constraint.
	ConstraintComments bool `json:"constraint_comments,omitempty"`
	// ColumnCheckDropByModify reports that a column-level CHECK cannot be
	// dropped as a constraint and is removed by restating its column instead.
	ColumnCheckDropByModify bool `json:"column_check_drop_by_modify,omitempty"`
	// RoutineNamesFold reports that the server folds the case of a routine
	// name it is given, so two spellings that fold together name one routine.
	RoutineNamesFold bool `json:"routine_names_fold,omitempty"`
	// RoutineOverloads reports that the server holds two routines of one kind
	// and one name apart by their argument types, as PostgreSQL does. Where it
	// is false a name names one routine of each kind, so a plan that creates a
	// routine and drops one of its kind spelled alike drops the routine it has
	// just written, and the planner refuses it.
	RoutineOverloads bool `json:"routine_overloads,omitempty"`
	// SharedObjectNamespace states the kinds of object that share one
	// namespace in a schema, so an object of one kind cannot take a name an
	// object of another kind holds there. SQL Server keeps tables, views,
	// routines, sequences, constraints and DML triggers in sys.objects:
	// CREATE beside an object of another kind of that name fails with error
	// 2714, and CREATE OR ALTER with error 2010. A declaration that gives two
	// of these kinds one name is refused, and so is a plan that creates an
	// object of one kind and drops an object of another the server may read
	// as the same name, since the create would run while the other object
	// exists. A constraint or a trigger is in the schema of its table, and
	// two constraints or two triggers of two tables are compared too; so is a
	// constraint the plan creates on one table and drops on another, since
	// the plan adds a constraint before it drops one. A constraint the
	// database holds and the plan keeps is compared with each object the plan
	// creates, since a declaration that leaves a constraint unnamed keeps the
	// name the server holds it under. The zero value states no such
	// namespace.
	//
	// A SQL Server synonym is in sys.objects too: CREATE SYNONYM beside the
	// view of its name fails with error 2714. A synonym is a feature owner's
	// object, which these checks do not read, so a plan that names one like a
	// table, a view, a routine or a sequence fails on the server, and nothing
	// is lost.
	SharedObjectNamespace ObjectNamespace `json:"shared_object_namespace,omitzero"`
	// RoutineTypeAliases is the alias table a routine's parameter and return
	// types are compared through: "mysqlroutine" (internal/mysqlroutine's
	// synonyms), "pg-aliases" (the type aliases PostgreSQL accepts and
	// reports back under another name) or
	// "tsqlsignature" (internal/tsqlsignature's comparison of a T-SQL
	// signature), or empty for none.
	RoutineTypeAliases string `json:"routine_type_aliases,omitempty"`
	// RoutineCommentCharacteristic reports that a routine's comment is a
	// characteristic of the statement that creates it, as MySQL's COMMENT
	// is, rather than a statement of its own. A comment that differs is then
	// a change of the routine's definition, which a plan carries out by
	// creating the routine again.
	RoutineCommentCharacteristic bool `json:"routine_comment_characteristic,omitempty"`
	// TriggerOrder reports that triggers of one table, timing and event run in
	// an order the catalog reports and a CREATE TRIGGER states with FOLLOWS or
	// PRECEDES, as on MySQL and MariaDB. A trigger whose predecessor differs is
	// then a change, and a plan that creates one trigger of such a group
	// again creates the ones after it again too, in order.
	TriggerOrder bool `json:"trigger_order,omitempty"`
	// ArgumentModeAfterName reports that a routine argument's mode follows
	// its name, as PL/SQL writes `p IN NUMBER`.
	ArgumentModeAfterName bool `json:"argument_mode_after_name,omitempty"`
	// ViewPredicatesAsIntegers reports that the server stores a view's
	// boolean predicate as an integer comparison.
	ViewPredicatesAsIntegers bool `json:"view_predicates_as_integers,omitempty"`
	// ViewJoinsParenthesized reports that the server stores a view's joins in
	// a spelling of its own: the joins a FROM clause starts with in
	// parentheses, nested from the left, each ON condition in parentheses, a
	// table alias without AS, and a join keyword without INNER, CROSS or
	// OUTER. A declared and a stored body are compared with those spellings
	// read alike.
	ViewJoinsParenthesized bool `json:"view_joins_parenthesized,omitempty"`
	// ViewExpressionsRewritten reports that the server stores the
	// expressions of a view in a spelling of its own: COUNT(*) as count(0), a
	// minus before a number or a column with the operand in parentheses, a
	// condition and a select-list expression in parentheses, SUBSTRING, MID
	// and POSITION as substr and locate, a CAST to CHAR with the character
	// set named, a named window inlined, and a derived table's columns with
	// names of their own. A declared and a stored body are compared with those
	// spellings read alike.
	ViewExpressionsRewritten bool `json:"view_expressions_rewritten,omitempty"`
	// AggregateNamesColumn reports that a select-list expression that is one
	// call of an aggregate gives its column the name of the function, so
	// count(id) and count(id) AS count are one view. A server without it names
	// the column after the text of the expression.
	AggregateNamesColumn bool `json:"aggregate_names_column,omitempty"`
	// ViewCastBinaryCollation reports that the server writes BINARY after the
	// character set it names in a view's CAST to CHAR, where the session that
	// creates the view has a binary collation, as MariaDB stores
	// `cast(s as char charset latin1 binary)` under latin1_bin. A comparison
	// reads that BINARY as part of what the session names.
	ViewCastBinaryCollation bool `json:"view_cast_binary_collation,omitempty"`
	// WindowOrderReadsSelectAliases reports that a name a window's ORDER BY
	// holds as a whole item reads a name the select list gives before a
	// column of the query's tables, as MariaDB reads k in `SELECT a AS k,
	// ROW_NUMBER() OVER (ORDER BY k) ...`. Where it is false, the column is
	// read there, as on MySQL. A view body that writes a column's table in
	// that place then asks for another order than one that leaves it out.
	WindowOrderReadsSelectAliases bool `json:"window_order_reads_select_aliases,omitempty"`
	// ViewSQLSecurity reports that a view has a SQL SECURITY mode in the
	// catalog. An omitted declaration uses the server's DEFINER default.
	ViewSQLSecurity bool `json:"view_sql_security,omitempty"`
	// QualifiedTypeNames reports that the catalog names a column of a
	// schema-qualified user type by its type schema and name.
	QualifiedTypeNames bool `json:"qualified_type_names,omitempty"`
	// QualifiedRoutineCalls reports that the catalog stores a call to a
	// user-defined routine in a column default qualified by the routine's
	// schema, `public.g()`, whichever way the declaration spelled it. A call
	// qualified by the schema that holds the column's table compares equal to
	// the same call unqualified.
	QualifiedRoutineCalls bool `json:"qualified_routine_calls,omitempty"`
	// AutoIncrementFlag reports that the catalog reports whether a column
	// auto-increments, so a declared auto-increment is compared with it.
	AutoIncrementFlag bool `json:"auto_increment_flag,omitempty"`
	// TimePrecision says how the engine reads a temporal column's fractional-seconds
	// precision. The zero value compares none.
	TimePrecision TimePrecision `json:"time_precision,omitzero"`
	// TemporalDefaultFunctions reports that GETDATE() and CURRENT_TIMESTAMP
	// are one default expression, while SYSDATETIME() keeps its higher precision.
	// Function names are compared without regard to case.
	TemporalDefaultFunctions bool `json:"temporal_default_functions,omitempty"`
	// OperatorPrecedence names the operator precedence the engine groups an
	// expression by: "mysql-operators" (internal/precedence's table, which
	// MySQL and MariaDB share), "clickhouse-operators", "postgres-operators"
	// (the PostgreSQL family's), or empty for none. A declared and a stored
	// expression default are compared as the operations that precedence
	// groups, each spelled one way, so a parenthesis it makes redundant or a
	// synonym the server writes is no difference: MySQL stores (2 * 3 + 1) as
	// ((2 * 3) + 1), ClickHouse stores 2 * 3 + 1 as (2 * 3) + 1, and
	// (1 + 2) * 3 still differs from 1 + 2 * 3. Under "postgres-operators"
	// two defaults that read alike are one, and two that do not are compared
	// as text, since the catalog adds casts the reading keeps. A CHECK
	// condition and a generated expression that read alike are one under
	// every precedence. Empty compares the text.
	OperatorPrecedence string `json:"operator_precedence,omitempty"`
	// BareTypes says what a column holds whose type declares no length, precision or
	// scale. The zero value states nothing, and such a type is compared by its name.
	BareTypes BareTypes `json:"bare_types,omitzero"`
	// PrimaryKeyNullable reports that a primary key column may hold NULL
	// unless the table's shape says otherwise, so a key does not imply NOT
	// NULL.
	PrimaryKeyNullable bool `json:"primary_key_nullable,omitempty"`
	// KeyOwnsNotNull reports that a primary key makes its columns NOT NULL
	// without a constraint of their own, and that a NOT NULL a key column
	// states is a second constraint, which dropping the key leaves in place.
	// A plan that makes a nullable column the key then leaves the NOT NULL to
	// the key, and the rollback of that plan leaves the column's nullability
	// to the key's removal. Without it a plan states the NOT NULL before the
	// key is added.
	KeyOwnsNotNull bool `json:"key_owns_not_null,omitempty"`
	// RowidTables reports that a table has a rowid, whose alias and whose
	// STRICT and WITHOUT ROWID shapes decide a key column's nullability as
	// internal/sqlitekey measures it.
	RowidTables bool `json:"rowid_tables,omitempty"`
	// TypeAffinity reports that the engine stores a declared type as written
	// and converts by its affinity, so two spellings with one affinity are
	// one type and a width is no distinction.
	TypeAffinity bool `json:"type_affinity,omitempty"`
	// MapsDeclaredTypes reports that the renderer maps most declared type
	// names to types of the engine's own, as internal/oracletype does, so a
	// declaration is compared in the renderer's spelling.
	MapsDeclaredTypes bool `json:"maps_declared_types,omitempty"`
	// MapsPortableTypes reports that the renderer writes a portable type name as a type
	// of the engine's own, as internal/sqlservertype does, and writes a type named for
	// the engine as it stands. A declaration is compared in the renderer's spelling, and
	// a portable name that also names one of the engine's own types matches that type
	// too, since the server builds it from the same word.
	MapsPortableTypes bool `json:"maps_portable_types,omitempty"`
	// BitStoresBoolean reports that BIT holds only false or true, so changing
	// an integer column to BIT can collapse distinct stored values.
	BitStoresBoolean bool `json:"bit_stores_boolean,omitempty"`
	// CodePageText reports that the engine's character types without the
	// national prefix, char, varchar and text, hold the characters of one
	// code page, where nchar, nvarchar and ntext hold any Unicode character.
	// An ALTER of a national column to one of them replaces each character
	// the code page lacks without an error, so a plan reads the rows first
	// ([Rounding.CodePage]).
	CodePageText bool `json:"code_page_text,omitempty"`
	// ConvertsTimeToNumber reports that an ALTER of a temporal or interval
	// column to a number converts each value in place, as a number of the
	// engine's own reckoning that can round or cut it, so a plan reads the
	// rows first ([Rounding.TimeAndNumber]). False reports an engine that
	// refuses such an ALTER, where the change is not one that rounds.
	ConvertsTimeToNumber bool `json:"converts_time_to_number,omitempty"`
	// ConvertsNumberToTime reports that an ALTER of a number column to a
	// temporal type converts each value in place, reading the number in the
	// engine's own reckoning and rounding or cutting what the time does not
	// keep, so a plan reads the rows first ([Rounding.TimeAndNumber]). False
	// reports an engine that refuses such an ALTER.
	ConvertsNumberToTime bool `json:"converts_number_to_time,omitempty"`
	// NumberTimeTypes names, in lower case and separated by spaces, the
	// temporal types an engine with ConvertsNumberToTime converts a number to;
	// it refuses the ALTER to any other temporal type. Empty is every temporal
	// type. SQL Server converts a number to datetime and smalldatetime only.
	// It is one string so the comparison stays a comparable value.
	NumberTimeTypes string `json:"number_time_types,omitempty"`
	// TypeAttributes are the column attributes the comparison reads apart from
	// a declared type whose text carries them, as the catalog reports them. A
	// type with any other attribute behind it is compared as its whole text.
	TypeAttributes TypeAttributes `json:"type_attributes,omitzero"`
	// LossyJSON reports that the engine's JSON type keeps a document without
	// the keys whose value is null, and that its arguments can skip or convert
	// a path of the document. An ALTER of a column of another type to JSON, or
	// of a JSON column to one with other arguments, then loses values without
	// an error, and no condition counts the rows that lose one, so a plan
	// refuses it unless the request to round was made.
	LossyJSON bool `json:"lossy_json,omitempty"`
	// SplitsNestedColumns reports that the server stores a column c of type
	// Nested(a A, b B) as the columns c.a Array(A) and c.b Array(B), each with
	// the comment, the default and the other attributes of c. A comparison then
	// reads a declared c as the columns the database holds for it. A session
	// setting can keep c whole, and a database that holds c is compared with c.
	SplitsNestedColumns bool `json:"splits_nested_columns,omitempty"`
	// CatalogTypeNames reports that the catalog names the string and byte
	// types STRING and BYTES, as internal/cockroachtype spells them, and an
	// unsized INT resolves to the width the session's default_int_size gives.
	CatalogTypeNames bool `json:"catalog_type_names,omitempty"`
	// PrimaryKeyStoresColumns reports that the primary key's index stores
	// every column of its table, so a declared payload on it is implied.
	PrimaryKeyStoresColumns bool `json:"primary_key_stores_columns,omitempty"`
	// NullableTypes reports that nullability is part of a column's type, as
	// ClickHouse's Nullable(T) wraps it.
	NullableTypes bool `json:"nullable_types,omitempty"`
	// DefaultGeneratedKind is the storage a generated column declared
	// without one gets, such as "STORED". Empty means it has no default.
	DefaultGeneratedKind string `json:"default_generated_kind,omitempty"`
	// StoredGeneratedKind and VirtualGeneratedKind are the kinds the server
	// creates for a generated column declared STORED or VIRTUAL, where it
	// names them otherwise: ClickHouse creates MATERIALIZED and ALIAS. Empty
	// compares the declared kind as written.
	StoredGeneratedKind  string `json:"stored_generated_kind,omitempty"`
	VirtualGeneratedKind string `json:"virtual_generated_kind,omitempty"`
	// GeneratedColumnsBecomePlain is retained for existing descriptors.
	// All targets compare removal of column generation.
	GeneratedColumnsBecomePlain bool `json:"generated_columns_become_plain,omitempty"`
	// GeneratedColumnTypesDerived reports that the server derives a
	// generated column's type and nullability from its expression and the
	// column's DDL states neither, as SQL Server does for a computed column.
	// On a column generated on both sides neither is compared: the declared
	// type never reaches the server, and SQL Server refuses ALTER COLUMN on a
	// computed column with Msg 4928.
	GeneratedColumnTypesDerived bool `json:"generated_column_types_derived,omitempty"`
	// ServerDatabases reports that a comparison of a whole server compares
	// the databases it holds as well as the objects in them: a database only
	// the declaration holds is created, one only the server holds is
	// dropped, and a declared character set or collation that differs is
	// changed. Such a comparison requires the declaration to state its
	// databases.
	ServerDatabases bool `json:"server_databases,omitempty"`
	// KeepUndeclaredDatabases confines server reconciliation to declared
	// databases. The server can hold permanent databases beside them.
	KeepUndeclaredDatabases bool `json:"keep_undeclared_databases,omitempty"`
	// QualifiedSequenceReads reports that the catalog stores a column default
	// that reads a sequence qualified by the sequence's schema,
	// nextval(`app`.`s`), whichever way the declaration spelled it. A
	// reference qualified by the schema that holds the column's table
	// compares equal to the same reference unqualified.
	QualifiedSequenceReads bool `json:"qualified_sequence_reads,omitempty"`
	// NoTableComments reports that the server stores no comment on a table or
	// on a column, as SQLite's CREATE TABLE has no place for one. A declared
	// comment is lost when the table is created and the catalog reports none,
	// so the comparison does not compare it: it would be a difference on every
	// run that no plan can close.
	NoTableComments bool `json:"no_table_comments,omitempty"`
	// RespelledIndexReplaced reports that an index whose catalog name the
	// name rules read as the declared name, but which is spelled otherwise,
	// such as in another case, is dropped and created under the declared
	// spelling rather than kept.
	RespelledIndexReplaced bool `json:"respelled_index_replaced,omitempty"`
	// ViewChangeDropsIndexes reports that a statement changing a view's
	// query drops every index of the view, as SQL Server's ALTER VIEW and
	// CREATE OR ALTER VIEW drop the indexes of an indexed view. An index the
	// declaration and the catalog agree on, on a view whose query the plan
	// changes, is then dropped ahead of the change and created after it,
	// rather than kept.
	ViewChangeDropsIndexes bool `json:"view_change_drops_indexes,omitempty"`
	// ViewChangeDropsTriggers reports that the plan changes a view's query
	// by dropping the view and creating it again, which also removes its
	// triggers. The comparison carries the stored definitions of any
	// undescribed triggers so the plan can put them back.
	ViewChangeDropsTriggers bool `json:"view_change_drops_triggers,omitempty"`
	// CollatedKeysRespelled reports that an index key written as a column and
	// a COLLATE, `code COLLATE NOCASE`, is that column under that collation,
	// and that a double-quoted, a bracketed, a backquoted and a bare name are
	// one identifier there, as is each spelling of the collation's name. A
	// document and a catalog then compare such a key in one spelling, so
	// `("code" COLLATE "NOCASE" ASC)` and `([code] COLLATE /*x*/ NOCASE)` are
	// one key, as SQLite reads them. MySQL reads a double-quoted word as a
	// string unless ANSI_QUOTES is set, and SQL Server and ClickHouse key no
	// column under a collation of its own, so the fact is not theirs.
	CollatedKeysRespelled bool `json:"collated_keys_respelled,omitempty"`
}

// TimePrecision states that a comparison reads the precision of a temporal column,
// and what a column that declares none holds. Two columns differ when their
// precisions do, so `timestamp(3)` and `timestamp(6)` are a change and, where six is
// the default, `timestamp` and `timestamp(6)` are not.
type TimePrecision struct {
	// Compared reports that the comparison reads the precision.
	Compared bool `json:"compared,omitempty"`
	// Default is the precision of a column that declares none. It answers whether a
	// change the comparison reports for another reason narrows the column, so an
	// engine that does not compare a precision can still state one.
	Default int `json:"default,omitempty"`
}

// BareTypes states what a column holds whose type declares no size, which decides both
// whether two spellings are one type and which way a change between them goes. `decimal`
// is `decimal(10,0)` on MySQL and `decimal(18,0)` on SQL Server, and it holds any number
// on PostgreSQL, so `decimal(10,2)` declared `decimal` loses the fraction on the first
// two and on the third keeps every value.
//
// What SQL fixes for every engine needs no field: a bare CHAR, NCHAR, BINARY or BIT holds
// one.
type BareTypes struct {
	// Stated reports that the fields below hold the engine's answers.
	Stated bool `json:"stated,omitempty"`
	// DecimalPrecision is the digits of a DECIMAL that declares none, which then holds
	// no fraction. Zero means it holds a number of any size.
	DecimalPrecision int `json:"decimal_precision,omitempty"`
	// VariableLength is the length of a VARCHAR or VARBINARY that declares none. Zero
	// means it has no limit, or that the server refuses the spelling.
	VariableLength int `json:"variable_length,omitempty"`
	// FloatBits and RealBits are the mantissa bits of a FLOAT that declares no precision
	// and of a REAL.
	FloatBits int `json:"float_bits,omitempty"`
	RealBits  int `json:"real_bits,omitempty"`
	// FloatKeepsPrecision reports that FLOAT(p) holds p bits. Elsewhere the server
	// builds the 4-byte type for a p up to 24 and the 8-byte type above it.
	FloatKeepsPrecision bool `json:"float_keeps_precision,omitempty"`
	// IntervalLeading is the digits of an interval's leading field where it declares
	// none, on an engine whose catalog reports them.
	IntervalLeading int `json:"interval_leading,omitempty"`
	// LobTiers reports that TEXT and BLOB are one of four sizes, as MySQL's are, rather
	// than holding a value of any length.
	LobTiers bool `json:"lob_tiers,omitempty"`
	// MoneyScale is the digits after the point a MONEY column keeps, where they are not
	// the four SQL Server's money keeps. PostgreSQL's money keeps the digits its
	// lc_monetary locale names, two in the C and en_US locales.
	MoneyScale int `json:"money_scale,omitempty"`
}

// ObjectNamespace states which kinds of object share one namespace in a
// schema; see [Comparison.SharedObjectNamespace]. A routine is a function or
// a procedure.
type ObjectNamespace struct {
	// Tables reports that tables are in the namespace.
	Tables bool `json:"tables,omitempty"`
	// Views reports that views are in the namespace.
	Views bool `json:"views,omitempty"`
	// MaterializedViews reports that materialized views are in the
	// namespace.
	MaterializedViews bool `json:"materialized_views,omitempty"`
	// Routines reports that functions and procedures are in the namespace,
	// as two kinds: a procedure cannot take the name a function holds.
	Routines bool `json:"routines,omitempty"`
	// RoutinesDroppedFirst reports that a plan drops a routine before it
	// creates a table, a view, a materialized view or another routine, so one
	// of those may take the name of a routine the same plan drops. Where it
	// is false, a plan drops an object after it creates one of another kind,
	// whatever the kinds are.
	RoutinesDroppedFirst bool `json:"routines_dropped_first,omitempty"`
	// Sequences reports that sequences are in the namespace.
	Sequences bool `json:"sequences,omitempty"`
	// Constraints reports that the named constraints of a table are in the
	// namespace, in the schema of their table.
	Constraints bool `json:"constraints,omitempty"`
	// Triggers reports that the triggers of a table are in the namespace, in
	// the schema of their table.
	Triggers bool `json:"triggers,omitempty"`
}

// validateComparison checks the fields of [Comparison] that contradict each
// other.
func (d Dialect) validateComparison() error {
	if d.Comparison.PrimaryKeyUnnamed && d.Comparison.PrimaryKeyName != "" {
		return fmt.Errorf("%w: dialect %q: a primary key the server keeps no name for cannot be named %q",
			ErrInvalidDescriptor, d.Name, d.Comparison.PrimaryKeyName)
	}
	return nil
}

// TypeAttributes names column attributes an engine's grammar takes behind a
// type, such as `INT AUTO_INCREMENT`, and its catalog reports apart from the
// type ([Comparison.TypeAttributes]).
type TypeAttributes struct {
	// AutoIncrement is AUTO_INCREMENT.
	AutoIncrement bool `json:"auto_increment,omitempty"`
	// Identity is IDENTITY, alone or with a seed and an increment, which are
	// not compared.
	Identity bool `json:"identity,omitempty"`
	// GeneratedIdentity is GENERATED ALWAYS AS IDENTITY and GENERATED BY
	// DEFAULT AS IDENTITY. Sequence options behind either are not compared.
	GeneratedIdentity bool `json:"generated_identity,omitempty"`
	// CharacterSet is CHARACTER SET and CHARSET with a name.
	CharacterSet bool `json:"character_set,omitempty"`
	// Collation is COLLATE with a name.
	Collation bool `json:"collation,omitempty"`
	// Nullability is NOT NULL and NULL.
	Nullability bool `json:"nullability,omitempty"`
	// Serial is the integer type of a column the engine's own SERIAL builds,
	// which is NOT NULL, UNIQUE and AUTO_INCREMENT too: BIGINT UNSIGNED on
	// MySQL. Empty is an engine whose SERIAL is another column, or none.
	Serial string `json:"serial,omitempty"`
}
