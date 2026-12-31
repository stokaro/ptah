package lintext

// Baseline is the schema state migration versions start from, which a host
// reads from a dev database for the rules that ask for it. The package
// documentation says when a host asks and what it replays. Every row names
// the version whose starting state it describes, so one value carries every
// version a run read.
type Baseline struct {
	// Columns are the columns of each version's starting state.
	Columns []BaselineColumn `json:"columns,omitempty"`
	// Indexes are the indexes of the same states, from the same read.
	Indexes []BaselineIndex `json:"indexes,omitempty"`
	// Hypertables are the TimescaleDB hypertables of the same states.
	Hypertables []BaselineHypertable `json:"hypertables,omitempty"`
	// Dependents are the views and routines that read each column of the
	// same states.
	Dependents []BaselineDependent `json:"dependents,omitempty"`
	// Objects are the objects of the same states that stand apart from a
	// table's columns and indexes, from the same read, of the kinds each
	// read lists in [BaselineRead.Listed].
	Objects []BaselineObject `json:"objects,omitempty"`
	// Constraints are the named constraints of the same states' tables, from
	// the same read.
	Constraints []BaselineConstraint `json:"constraints,omitempty"`
	// DefaultSchema is the schema the read covered whose objects the rows
	// write without a schema ([BaselineObject.Schema]). A rule then takes a
	// reference qualified by it, such as `dbo.t` on SQL Server, as the table
	// a row names `t`. Empty where the host does not know it, which leaves a
	// qualified reference to a row written without a schema unmatched.
	DefaultSchema string `json:"default_schema,omitempty"`
	// SearchPath is the schemas the server that held the states resolves a
	// table written without a schema in, in the order it tries them: on SQL
	// Server the user's default schema and then dbo, whatever schema a URL
	// selects, and on PostgreSQL the session's search path. A rule takes such
	// a reference as the table of the first schema that holds one, and as no
	// table where a schema before it was not read. Empty takes DefaultSchema
	// alone.
	SearchPath []string `json:"search_path,omitempty"`
	// Reads lists every version whose state the host read, a version whose
	// state held nothing among them. A listed version with no row starts
	// from an empty schema; a version with rows was read whether or not it
	// is listed, though only a listed one says which kinds of object its
	// read lists in full. Any other version is a state nobody read, about
	// which a rule assumes nothing.
	Reads []BaselineRead `json:"reads,omitempty"`
}

// BaselineRead is one version whose starting state a host read.
type BaselineRead struct {
	// Version is the migration version whose starting state was read.
	Version int64 `json:"version"`
	// Listed are the kinds of object the read lists in full, so one the
	// state does not hold is absent from the database. Tables, their columns
	// and their indexes are always listed. A kind not named here may hold
	// objects the read did not report, so its absence from the state shows
	// nothing.
	Listed []BaselineObjectKind `json:"listed,omitempty"`
}

// BaselineObjectKind is a kind of [BaselineObject].
type BaselineObjectKind string

const (
	// BaselineType is a user-defined type: an enum, a domain, a composite
	// type or a range type.
	BaselineType BaselineObjectKind = "type"
	// BaselineView is a view.
	BaselineView BaselineObjectKind = "view"
	// BaselineMaterializedView is a materialized view.
	BaselineMaterializedView BaselineObjectKind = "materialized_view"
	// BaselineTrigger is a trigger, which belongs to a table.
	BaselineTrigger BaselineObjectKind = "trigger"
	// BaselineSequence is a sequence.
	BaselineSequence BaselineObjectKind = "sequence"
)

// BaselineObjectKinds returns every kind of [BaselineObject], in a fixed
// order.
func BaselineObjectKinds() []BaselineObjectKind {
	return []BaselineObjectKind{BaselineType, BaselineView, BaselineMaterializedView, BaselineTrigger, BaselineSequence}
}

// BaselineObject is one object of the schema state a migration version starts
// from that stands apart from a table's columns and indexes, read from the
// dev database beside [BaselineColumn].
//
// It is what shows a statement written IF EXISTS to drop nothing: `DROP
// TRIGGER IF EXISTS audit ON users` removes no behavior when the state the
// version starts from holds no such trigger, and the text alone cannot say
// which.
type BaselineObject struct {
	// Version is the migration version whose starting state this object
	// belongs to: the state read BEFORE that version is applied.
	Version int64 `json:"version"`
	// Kind is what the object is.
	Kind BaselineObjectKind `json:"kind"`
	// Schema is the object's schema, as the server spells it, or empty for an
	// object in the schema the dev connection resolves unqualified names
	// against, the way the readers write the tables of that schema. A state
	// that writes that schema on some rows and leaves it empty on others reads
	// as a state of several schemas, and a qualified reference then misses the
	// rows written without it.
	Schema string `json:"schema,omitempty"`
	// Table is the table a trigger belongs to, as the server spells it, and
	// empty for an object that stands on its own.
	Table string `json:"table,omitempty"`
	// Name is the object's name, as the server spells it.
	Name string `json:"name"`
	// Enum reports an enum type, whose labels are Values in their declared
	// order.
	Enum   bool     `json:"enum,omitempty"`
	Values []string `json:"values,omitempty"`
	// Domain reports a domain. BaseType is its base type as the server spells
	// it, and Collation the collation a column of it takes when it names
	// none, empty for the database default and for a base type with no
	// collation. Constrained reports a NOT NULL or a CHECK, which PostgreSQL
	// tests every stored value against when a column changes to the domain.
	Domain      bool   `json:"domain,omitempty"`
	BaseType    string `json:"base_type,omitempty"`
	Collation   string `json:"collation,omitempty"`
	Constrained bool   `json:"constrained,omitempty"`
}

// BaselineConstraintKind is the kind of a [BaselineConstraint].
type BaselineConstraintKind string

const (
	// BaselinePrimaryKey is a primary key.
	BaselinePrimaryKey BaselineConstraintKind = "primary_key"
	// BaselineForeignKey is a foreign key.
	BaselineForeignKey BaselineConstraintKind = "foreign_key"
	// BaselineUnique is a unique constraint.
	BaselineUnique BaselineConstraintKind = "unique"
	// BaselineCheck is a check constraint.
	BaselineCheck BaselineConstraintKind = "check"
	// BaselineOtherConstraint is a constraint of a kind none of the others
	// names, such as an exclusion constraint.
	BaselineOtherConstraint BaselineConstraintKind = "other"
)

// BaselineConstraint is one named constraint of a table in the schema state a
// migration version starts from, read from the dev database beside
// [BaselineColumn].
//
// It is what types `ALTER TABLE t DROP CONSTRAINT c`: the statement names the
// constraint and not its kind, which an earlier migration or the base schema
// declared.
type BaselineConstraint struct {
	// Version is the migration version whose starting state this constraint
	// belongs to: the state read BEFORE that version is applied.
	Version int64 `json:"version"`
	// Schema and Table are the constrained table, as the server spells them.
	// Schema follows the rule [BaselineObject.Schema] states.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Name is the constraint name, as the server spells it.
	Name string `json:"name"`
	// Kind is what the constraint is.
	Kind BaselineConstraintKind `json:"kind"`
	// Columns are the columns of a primary key, a unique constraint or a
	// foreign key, in constraint order, as the server spells them. Empty for
	// a CHECK and where the reader gave none.
	Columns []string `json:"columns,omitempty"`
	// Check is a CHECK's condition as the server holds it, and empty for
	// every other kind.
	Check string `json:"check,omitempty"`
	// NotValid reports a CHECK or a foreign key the server holds without
	// having checked every row against it: one added WITH NOCHECK or
	// disabled on SQL Server, NOT VALID on PostgreSQL, NOT VALIDATED or
	// disabled on Oracle. An add-back that checks no row, such as SQL
	// Server's WITH NOCHECK ADD, restores only such a constraint.
	NotValid bool `json:"not_valid,omitempty"`
	// ForeignSchema and ForeignTable are the table a foreign key references,
	// as the server spells them, and ForeignColumns its referenced columns in
	// key order. ForeignSchema follows the rule [BaselineObject.Schema]
	// states. Empty for every other kind.
	ForeignSchema  string   `json:"foreign_schema,omitempty"`
	ForeignTable   string   `json:"foreign_table,omitempty"`
	ForeignColumns []string `json:"foreign_columns,omitempty"`
	// OnDelete and OnUpdate are a foreign key's referential actions, such as
	// CASCADE or SET NULL. Empty, or NO ACTION in any case and with an
	// underscore for the space, is a key without the clause.
	OnDelete string `json:"on_delete,omitempty"`
	OnUpdate string `json:"on_update,omitempty"`
	// GeneratedName reports a constraint whose name the server chose,
	// because its declaration gave none, such as SQL Server's
	// CK__items__n__4CA06362.
	GeneratedName bool `json:"generated_name,omitempty"`
	// Match is a foreign key's MATCH type, FULL or PARTIAL, and empty for
	// MATCH SIMPLE.
	Match string `json:"match,omitempty"`
	// NullsNotDistinct reports a unique constraint declared NULLS NOT
	// DISTINCT, which takes two rows whose key is NULL as duplicates.
	NullsNotDistinct bool `json:"nulls_not_distinct,omitempty"`
	// WithoutOverlaps reports a primary key or a unique constraint whose
	// last column is kept from overlapping, and Period a temporal foreign
	// key.
	WithoutOverlaps bool `json:"without_overlaps,omitempty"`
	Period          bool `json:"period,omitempty"`
	// Include are the columns a covering key carries beside its key columns.
	Include []string `json:"include,omitempty"`
	// Deferrable reports a constraint whose check a transaction may defer,
	// and NotEnforced one the server keeps and does not check.
	Deferrable  bool `json:"deferrable,omitempty"`
	NotEnforced bool `json:"not_enforced,omitempty"`
}

// BaselineSubject names the statements of one file that one rule would judge
// further with the schema state the file's version starts from. An owner
// lists it in [CheckResult.BaselineSubjects] for a rule whose input reads a
// baseline.
type BaselineSubject struct {
	// Name is the rule that asks, one of the request's names.
	Name string `json:"name"`
	// File is the position of the file in the request.
	File int `json:"file"`
	// Statements are the positions of the statements in that file, at least
	// one.
	Statements []int `json:"statements"`
}

// BaselineColumn is one column of the schema state a migration version starts
// from, as read from the dev database the run validates against.
//
// Reading SQL text is enough to see that `ALTER TABLE users RENAME COLUMN id TO
// oid` retires the name `id`. It is not enough to see what the new name
// introduces: the retired column's type, nullability and default live in an
// earlier migration file or in the base schema, never in the rename statement.
// A host that replays the directory on a dev database can read them there and
// hand them over, and only then can the add side of a rename be reported.
//
// A host reads the state only for the versions a rule lists in
// [CheckResult.BaselineSubjects], so a directory with no renames costs no
// introspection at all.
type BaselineColumn struct {
	// Version is the migration version whose starting state this column belongs
	// to: the state read BEFORE that version is applied, not after.
	Version int64 `json:"version"`
	// Schema is the schema of the owning table, as the server spells it.
	Schema string `json:"schema,omitempty"`
	// Table is the owning table, as the server spells it.
	Table string `json:"table"`
	// Name is the column name, as the server spells it.
	Name string `json:"name"`
	// DataType is the column type spelled the way the compatibility surface
	// prints it. Empty when the caller could not establish that spelling, which
	// leaves the diagnostic reported under Ptah's own wording rather than
	// inventing an Atlas sentence for a type nobody measured.
	DataType string `json:"data_type,omitempty"`
	// ColumnType is the type exactly as the server spells it, member lists
	// included: MySQL's information_schema COLUMN_TYPE, `enum('a','b')` or
	// `set('x','y')`. It is separate from DataType because DataType is a
	// normalized spelling for one family of diagnostics and is empty for
	// everything that spelling does not cover, which included every ENUM and
	// SET column; the rules that compare member lists read this field and
	// find nothing when it is empty (stokaro/ptah#2942).
	ColumnType string `json:"column_type,omitempty"`
	// Charset is the column's character set as the server names it, empty
	// for a column whose type carries none. TableCharset is the default
	// character set of the owning table, which is what a MODIFY that names
	// no character set gives the column (stokaro/ptah#2942).
	Charset      string `json:"charset,omitempty"`
	TableCharset string `json:"table_charset,omitempty"`
	// Collation is the collation the column compares with, as the server
	// names it: MySQL's COLLATION_NAME, which every character column carries,
	// or PostgreSQL's information_schema collation_name, empty for the
	// database default. TableCollation is the owning table's default
	// collation, which is what a MODIFY that names no COLLATE gives a column
	// of the table's character set. A statement that names a collation is
	// judged against these: a restated collation is a no-op on every engine
	// and a changed one costs an index rebuild or a copy (stokaro/ptah#2957).
	Collation      string `json:"collation,omitempty"`
	TableCollation string `json:"table_collation,omitempty"`
	// OwnCollation reports a PostgreSQL column that names a collation of its
	// own rather than taking its type's default. A column that restates the
	// default it would take reads as one that takes it. A column an
	// executable provider reports carries the collation it observed as its
	// own, so it reads as one whenever it has a collation. The PostgreSQL
	// rules read it: an ALTER COLUMN ... TYPE that names no COLLATE gives the
	// column its type's default, and for a type the baseline holds no
	// collation for, a column that names none keeps the collation it has.
	OwnCollation bool `json:"own_collation,omitempty"`
	// TablePartitioned reports that the owning table is a PostgreSQL
	// declaratively partitioned table (relkind 'p'), a parent or a partition
	// that is partitioned itself, or a MySQL or MariaDB table with a PARTITION
	// BY clause. Nothing in the migration text that alters it can say so.
	// PostgreSQL refuses CREATE INDEX CONCURRENTLY on one, and MySQL copies one
	// for a new collation of the column it is partitioned by.
	TablePartitioned bool `json:"table_partitioned,omitempty"`
	// TableEngine is the storage engine of the owning MySQL or MariaDB table, as
	// the server spells it, such as InnoDB. It decides whether the server can
	// apply an ALTER TABLE without a copy. Empty where the host does not know
	// it, and for a MariaDB system-versioned table, whose changes the server
	// judges by rules of their own. A rule that says a change is applied in
	// place needs it.
	TableEngine string `json:"table_engine,omitempty"`
	// NotNull reports whether the column rejects NULL.
	NotNull bool `json:"not_null,omitempty"`
	// HasDefault reports whether the column carries a DEFAULT expression.
	HasDefault bool `json:"has_default,omitempty"`
	// Generated reports a generated column, whose value the server computes
	// from an expression over the row rather than storing what a client
	// wrote. The drop rules read it: a generated column dropped and added
	// back as generated loses no value a client wrote. False where the host
	// does not report it, which leaves such a drop reported.
	Generated bool `json:"generated,omitempty"`

	// AutoIncrement records the MySQL column attribute that MODIFY and
	// CHANGE remove when the new definition omits it.
	AutoIncrement bool `json:"auto_increment,omitempty"`
	// Default is the column's DEFAULT expression as the host read it, which
	// on the PostgreSQL family is the server's own spelling, such as
	// `nextval('s'::regclass)`. The server writes a sequence such a constant
	// names bare where the search path the read ran with finds it, and
	// qualified otherwise. Empty for a column without a default, and where the
	// host does not report the expression.
	Default string `json:"default,omitempty"`
}

// BaselineDependent is one object that reads a column in the schema state a
// version starts from.
//
// It is the answer to "what breaks if this column goes", carried into the
// linter rather than derived there: resolving it needs the view and routine
// bodies of the replayed schema, and the linter reads migration text.
//
// Kind names what does the reading -- a view, a materialized view, a function
// or a procedure -- because the operator's next move differs by kind and a bare
// name does not say which.
type BaselineDependent struct {
	// Version is the migration version whose starting state this belongs to:
	// the state read BEFORE that version is applied.
	Version int64 `json:"version"`
	// Schema and Table are the owning table, as the server spells them.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Column is the column that is read.
	Column string `json:"column"`
	// Dependent is the object that reads it.
	Dependent string `json:"dependent"`
	// Kind is what the dependent is.
	Kind string `json:"kind"`
	// Undecided says why what the dependent reads is not known: its
	// definition could not be read, and neither could the server's records
	// of what it depends on. Table and Column are empty on such a record. It
	// stands beside every column of the version's starting state, and a rule
	// that would name it as a reader says instead that it cannot judge it,
	// rather than treat it as one that reads nothing. Empty on a dependent
	// whose reads are known.
	Undecided string `json:"undecided,omitempty"`
}

// BaselineIndex is one index of the schema state a migration version starts
// from, read from the dev database beside [BaselineColumn].
//
// It settles the questions the columns alone leave open: whether a collation
// or character-set change on a column takes a copy or an index rebuild,
// whether a unique index that replaces a dropped one covers the same columns,
// which columns a primary key attached USING INDEX sets NOT NULL, and whether
// a unique index already proves the rows unique (stokaro/ptah#2957).
type BaselineIndex struct {
	// Version is the migration version whose starting state this index
	// belongs to: the state read BEFORE that version is applied.
	Version int64 `json:"version"`
	// Schema and Table are the indexed table, as the server spells them.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
	// Name is the index name, as the server spells it.
	Name string `json:"name"`
	// Parts are the key parts in key order.
	Parts []BaselineIndexPart `json:"parts,omitempty"`
	// Unique reports a unique index or constraint, and Primary the primary
	// key, which is unique as well.
	Unique  bool `json:"unique,omitempty"`
	Primary bool `json:"primary,omitempty"`
	// Method is the access method as the server spells it, such as btree or gin
	// on PostgreSQL and BTREE, FULLTEXT or SPATIAL on MySQL and MariaDB. Empty
	// where the host does not know it.
	Method string `json:"method,omitempty"`
	// Partial reports an index with a WHERE clause, which covers some rows
	// and so proves nothing about the others.
	Partial bool `json:"partial,omitempty"`
	// Incomplete reports a key part the reader could not name, so Parts
	// lists fewer parts than the key has.
	Incomplete bool `json:"incomplete,omitempty"`
}

// BaselineIndexPart is one key part of a [BaselineIndex].
type BaselineIndexPart struct {
	// Column is the indexed column, empty for a part that is an expression.
	Column string `json:"column,omitempty"`
	// Prefix is the number of leading characters the part indexes, MySQL's
	// `KEY (notes(20))`; zero indexes the whole value.
	Prefix int `json:"prefix,omitempty"`
}

// BaselineHypertable is one TimescaleDB hypertable of the schema state a
// migration version starts from, read from the dev database beside
// [BaselineColumn].
//
// Nothing in PostgreSQL's own catalogs says a table is a hypertable: it
// reads back as an ordinary table, and only the extension's catalog knows. The
// difference decides what an index build on it may be told to do. Measured on
// TimescaleDB 2.30.1 over PostgreSQL 18.6, a hypertable refuses `CREATE INDEX
// CONCURRENTLY` outright (`hypertables do not support concurrent index
// creation`), so the remedy that fits an ordinary table is a statement the
// engine rejects here.
type BaselineHypertable struct {
	// Version is the migration version whose starting state this hypertable
	// belongs to: the state read BEFORE that version is applied.
	Version int64 `json:"version"`
	// Schema and Table name the hypertable, as the server spells them.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table"`
}
