package ast

// AlterOperation represents different types of operations that can be performed in ALTER TABLE statements.
//
// This interface extends the Node interface and includes a marker method to ensure
// type safety. All ALTER operations must implement both the visitor pattern
// and the marker method.
type AlterOperation interface {
	Node
	alterOperation() // marker method to ensure type safety
}

// ColumnPosition records the order requested by an ALTER TABLE column
// definition. The zero value leaves the column in its normal position.
type ColumnPosition struct {
	// First places the column at the start of the table.
	First bool
	// After names the column that immediately precedes this one.
	After string
}

// AddColumnOperation represents an ADD COLUMN operation in ALTER TABLE statements.
//
// This operation adds a new column to an existing table with all the specified
// column attributes (type, constraints, defaults, etc.).
type AddColumnOperation struct {
	// Position records FIRST or AFTER on a MySQL-family statement.
	Position ColumnPosition
	// Column contains the complete column definition to add
	Column *ColumnNode
	// IfNotExists records ADD COLUMN IF NOT EXISTS: adding a column the table
	// already has does nothing instead of failing. The PostgreSQL family
	// renders it; a dialect without the form refuses the operation rather
	// than render a statement that fails where the author asked it not to.
	IfNotExists bool
}

// Accept hands the visitor this operation.
//
// The column it carries is not visited separately: an ALTER TABLE renderer reads
// the operation to learn which alteration was asked for, and a visitor handed
// the bare column could not tell this operation from its siblings.
func (op *AddColumnOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *AddColumnOperation) alterOperation() {}

// DropColumnOperation represents a DROP COLUMN operation in ALTER TABLE statements.
//
// This operation removes an existing column from a table. Note that dropping
// columns may have cascading effects on indexes, constraints, and foreign keys.
type DropColumnOperation struct {
	// ColumnName is the name of the column to drop
	ColumnName string
	// Cascade indicates whether to automatically drop dependent objects
	Cascade bool
	// IfExists makes the operation do nothing for a column the table does not
	// have. The PostgreSQL family renders it; a renderer for a target that
	// does not refuses the operation rather than drop the guard.
	IfExists bool
}

// Accept implements the Node interface for DropColumnOperation.
//
// An operation is not a statement. A renderer reached with one standing alone
// has no table to alter and refuses it; the operation is rendered as part of the
// ALTER TABLE that carries it.
func (op *DropColumnOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(op)
}

// alterOperation implements the marker method for type safety.
func (op *DropColumnOperation) alterOperation() {}

// ModifyColumnOperation represents an ALTER COLUMN/MODIFY COLUMN operation in ALTER TABLE statements.
//
// This operation changes the definition of an existing column. The exact syntax
// varies between database systems (ALTER COLUMN vs MODIFY COLUMN).
type ModifyColumnOperation struct {
	// Position records FIRST or AFTER on a MySQL-family statement.
	Position ColumnPosition
	// Column contains the new column definition
	Column *ColumnNode
	// PreviousType is the best-known existing database type before the
	// modification. Safety analysis uses it to distinguish narrowing changes
	// from other column modifications. The PostgreSQL renderer reads it to cast
	// a string column to a type no assignment cast reaches.
	PreviousType string
	// TypeNarrows reports that a value the column holds may not fit the new type, as
	// the comparison read the two on the target engine. Renderers ignore it. Safety
	// analysis reads it because a transition alone cannot say: `timestamp(3)` to
	// `timestamp` loses digits on MySQL and gains them on PostgreSQL.
	TypeNarrows bool
	// TypeNarrowingKnown reports that TypeNarrows is the comparison's answer
	// for this engine, including false. When absent, safety may inspect the
	// type spellings of an operation assembled without a comparison.
	TypeNarrowingKnown bool
	// RemovesCheckProtection reports that a restated column replaces or removes
	// a CHECK that the live column held. The rendered MODIFY COLUMN cannot say
	// which protection existed before it, so safety analysis reads this mark.
	RemovesCheckProtection bool
	// PreviousNullable is the best-known existing database nullability before
	// the modification. Safety analysis uses it to distinguish DROP NOT NULL
	// from SET NOT NULL. Most renderers ignore it. Oracle's MODIFY repeats a
	// nullability clause only when this says it changed. The ClickHouse
	// renderer fills the NULL rows of a nullable column made non-nullable from
	// its default first, refuses one without a default, and adds a MATERIALIZED
	// one back rather than modifying it (stokaro/ptah#4025).
	PreviousNullable bool
	// HasPreviousNullable reports whether PreviousNullable was populated.
	HasPreviousNullable bool
	// PreviousUnique is the best-known existing uniqueness before the
	// modification: whether a key held the column alone. Most renderers
	// ignore it. Oracle's MODIFY names UNIQUE when the column gains its key,
	// and a key the column loses is dropped with a statement of its own.
	PreviousUnique bool
	// HasPreviousUnique reports whether PreviousUnique was populated, which a
	// planner does only when the column's uniqueness changes.
	HasPreviousUnique bool
	// PreviousDefault is the best-known existing default before the
	// modification, empty when the column had none.
	//
	// Like PreviousNullable it is metadata most renderers ignore. The Oracle
	// and ClickHouse renderers cannot, because a MODIFY that omits the default
	// leaves the old one in place and the migration reports success: Oracle
	// spells a cleared default DEFAULT NULL (stokaro/ptah#1885), and ClickHouse
	// writes REMOVE DEFAULT (stokaro/ptah#4030).
	PreviousDefault string
	// HasPreviousDefault reports whether PreviousDefault was populated.
	HasPreviousDefault bool
	// PreviousCharset is the character set the column holds where the
	// modification gives it another one, Charset, and empty where the
	// character set stays or the plan cannot name both. The server converts
	// every value the column holds, so the statement fails on a value the new
	// character set cannot hold, or replaces its characters where the session
	// is not strict. migration/safety rates such a modification destructive.
	// A renderer ignores both fields: the column definition states the new
	// character set.
	PreviousCharset string
	// Charset is the character set the modification gives the column, set
	// together with PreviousCharset.
	Charset string
	// PreviousIdentity is the identity generation the column holds before the
	// modification, empty when it has none. The PostgreSQL family reads it where
	// [ColumnProperties.Identity] is named: a column with one takes SET GENERATED,
	// and a column without one takes ADD GENERATED.
	PreviousIdentity string
	// PreviousIdentityOptions is the normalized sequence option list held
	// by an existing identity when the plan changes its options.
	PreviousIdentityOptions string
	// PreviousGeneratedKind is the generated kind the column holds before a
	// modification that changes its generation, such as MATERIALIZED, and
	// empty when it has none or its generation holds. The ClickHouse renderer
	// reads it: a MODIFY COLUMN that names only the type keeps a MATERIALIZED,
	// ALIAS or EPHEMERAL expression, so making the column ordinary takes a
	// statement of its own, which depends on the kind.
	PreviousGeneratedKind string
	// Changed names the properties the modification changes. It is read only
	// when HasChanged is set.
	//
	// A renderer that alters one property per clause, as the PostgreSQL
	// family does, writes a clause only for a property named here, so a
	// default-only change is one SET DEFAULT. Restating the rest is not free:
	// a TYPE clause naming the type the column already has still locks the
	// table (stokaro/ptah#3645). A renderer whose statement states the whole
	// new definition, such as MySQL's MODIFY, ignores the field.
	Changed ColumnProperties
	// HasChanged reports whether Changed was populated. Without it the
	// operation restates the column: a renderer that alters one property per
	// clause writes a clause for every property it can alter.
	HasChanged bool
	// DropsSequence names the sequence the column's default draws from, where an
	// identity takes its place. The PostgreSQL family drops it between the default
	// and the identity, so the identity's sequence takes the name and is the only
	// one the column owns.
	DropsSequence string
	// SeedsSequence names the sequence a plain column takes as its default, which
	// the PostgreSQL family moves past the values the column holds.
	SeedsSequence string
	// SharesSeededSequence reports that the same plan seeds the sequence from
	// another column too, so the statement never moves it below the value it
	// has: the columns are seeded one after another, and the last one may hold
	// the lower values.
	SharesSeededSequence bool
	// OmitNullBackfill asks for SET NOT NULL without filling the column's
	// NULL rows from its declared default first, so the statement fails on a
	// NULL row as it does when the column declares no default. It leaves out the
	// statement that moves a new identity's or serial column's sequence past the
	// column's values too: both write more than the statements the change asked for.
	//
	// It is read only by a renderer that fills those rows, which the
	// PostgreSQL family does; the zero value keeps the fill. ClickHouse does
	// not read it: its MODIFY COLUMN states the column's default, and there is
	// no separate fill statement to leave out.
	OmitNullBackfill bool
	// NotNullConstraintName is the name of the NOT NULL this modification adds,
	// where the plan asks for one, and is empty for the name the server gives it.
	//
	// The PostgreSQL family writes `ADD CONSTRAINT name NOT NULL column` for it in
	// place of SET NOT NULL. A rename after SET NOT NULL would have to guess what
	// the server picked, which is `<table>_<column>_not_null1` when another
	// constraint holds the plain name, and a wrong guess renames that constraint.
	// The statement is PostgreSQL 18's, and callers gate the name on
	// [capability.NamedNotNullConstraints] as they gate
	// [RenameConstraintOperation]. Every other renderer ignores it.
	NotNullConstraintName string

	// NotNullProof names a temporary check the server validates before it sets NOT NULL.
	NotNullProof string
}

// ColumnProperties names the properties of a column that a
// [ModifyColumnOperation] changes. The zero value names none.
type ColumnProperties struct {
	// Type is set when the column's data type changes.
	Type bool
	// Nullability is set when the column gains or loses NOT NULL.
	Nullability bool
	// Default is set when the column's default is set, replaced or dropped.
	Default bool
	// Identity is set when the column gains or loses an identity, or its
	// generation changes.
	Identity bool
	// Collation is set when the column's collation changes. The column's
	// Collate is the one it takes, and an empty one is its type's.
	Collation bool
}

// Any reports whether at least one property is named.
func (p ColumnProperties) Any() bool {
	return p.Type || p.Nullability || p.Default || p.Identity || p.Collation
}

// Accept hands the visitor this operation.
//
// The column it carries is not visited separately: an ALTER TABLE renderer reads
// the operation to learn which alteration was asked for, and a visitor handed
// the bare column could not tell this operation from its siblings.
func (op *ModifyColumnOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *ModifyColumnOperation) alterOperation() {}

// AlterColumnAction names the one property an [AlterColumnOperation] changes.
type AlterColumnAction string

// The actions of ALTER TABLE ... ALTER [COLUMN] that an [AlterColumnOperation]
// carries.
const (
	// AlterColumnSetDefault sets the column's default to Default.
	AlterColumnSetDefault AlterColumnAction = "SET DEFAULT"
	// AlterColumnDropDefault removes the column's default.
	AlterColumnDropDefault AlterColumnAction = "DROP DEFAULT"
	// AlterColumnSetNotNull makes the column NOT NULL.
	AlterColumnSetNotNull AlterColumnAction = "SET NOT NULL"
	// AlterColumnDropNotNull makes the column nullable.
	AlterColumnDropNotNull AlterColumnAction = "DROP NOT NULL"
	// AlterColumnDropExpression makes a stored generated column ordinary.
	AlterColumnDropExpression AlterColumnAction = "DROP EXPRESSION"
	// AlterColumnSetType changes the column's type to Type.
	AlterColumnSetType AlterColumnAction = "SET DATA TYPE"
	// AlterColumnAddIdentity makes the column an identity column, generated as
	// IdentityGeneration says: PostgreSQL's ADD GENERATED ... AS IDENTITY,
	// which pg_dump writes for every identity column.
	AlterColumnAddIdentity AlterColumnAction = "ADD GENERATED"
)

// AlterColumnOperation is one action of ALTER TABLE ... ALTER [COLUMN] name:
// it changes one property of an existing column and leaves the rest of its
// definition alone. PostgreSQL spells every action here; MySQL and MariaDB
// spell SET DEFAULT and DROP DEFAULT the same way.
//
// It differs from [ModifyColumnOperation], which carries a whole new column
// definition, the way MySQL's MODIFY and SQL Server's ALTER COLUMN state one.
// The PostgreSQL family renders every action. SQL Server renders the two
// default actions, where a default is a constraint of its own: SET DEFAULT
// replaces the column's default, and DROP DEFAULT drops it when there is one.
// Other renderers refuse it, and SQL Server refuses the other actions.
type AlterColumnOperation struct {
	// ColumnName is the column to change.
	ColumnName string
	// Action is the property the operation changes.
	Action AlterColumnAction
	// NotNullConstraintName is the name [AlterColumnSetNotNull] gives the
	// constraint, where the statement states one: `ADD CONSTRAINT name NOT NULL
	// column`, which the PostgreSQL family writes back. It is empty otherwise, and
	// every other renderer ignores it.
	NotNullConstraintName string
	// Default is the new default for [AlterColumnSetDefault], nil otherwise.
	Default *DefaultValue
	// Type is the new type for [AlterColumnSetType], empty otherwise.
	Type string
	// Using is the conversion expression of [AlterColumnSetType], without the
	// USING keyword, or empty. It says how existing rows are converted, which
	// a desired schema does not describe.
	Using string
	// IdentityGeneration is the generation [AlterColumnAddIdentity] gives the
	// column, ALWAYS or BY_DEFAULT, spelled as [ColumnNode.IdentityGeneration]
	// is. It is empty for every other action.
	IdentityGeneration string
	// IdentityStart, IdentityIncrement and IdentityOptions are the sequence
	// options of [AlterColumnAddIdentity], as [ColumnNode] carries the options
	// of an identity declared on the column: the START WITH and INCREMENT BY
	// values, and the text between the parentheses, kept as written. Each is
	// empty where the statement does not state it.
	IdentityStart     string
	IdentityIncrement string
	IdentityOptions   string
}

// Accept implements the Node interface for AlterColumnOperation.
//
// An operation is not a statement. A renderer reached with one standing alone
// has no table to alter and refuses it; the operation is rendered as part of the
// ALTER TABLE that carries it.
func (op *AlterColumnOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *AlterColumnOperation) alterOperation() {}

// AlterGeneratedColumnExpressionOperation changes the expression of an existing
// generated column without dropping the column and its dependents.
type AlterGeneratedColumnExpressionOperation struct {
	// ColumnName is the generated column to alter.
	ColumnName string
	// Expression is the target generated-column expression without wrapping
	// parentheses.
	Expression string
}

// Accept implements the Node interface for AlterGeneratedColumnExpressionOperation.
func (op *AlterGeneratedColumnExpressionOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(

		// alterOperation implements the marker method for type safety.
		op)
}

func (op *AlterGeneratedColumnExpressionOperation) alterOperation() {}

// AddConstraintOperation represents an ADD CONSTRAINT operation in ALTER TABLE statements.
//
// This operation adds a new constraint to an existing table. The constraint can be
// a primary key, unique, foreign key, or check constraint.
type AddConstraintOperation struct {
	// Constraint contains the complete constraint definition to add
	Constraint *ConstraintNode
	// Disabled adds a CHECK or a foreign key that a
	// [DisableConstraintOperation] later in the plan disables, without
	// checking the rows the table holds: SQL Server writes WITH NOCHECK ADD.
	// Checked, the ADD fails on a row the constraint refuses although the
	// plan keeps it disabled. A target without
	// [capability.DisabledConstraints] never sees it: its planner refuses a
	// diff that disables a constraint before any statement is built.
	Disabled bool
	// ValidateOnAdd prevents an online planner from separating the addition
	// from validation when the target cannot defer it for this table.
	ValidateOnAdd bool
}

// Accept hands the visitor this operation.
//
// The constraint it carries is not visited separately: an ALTER TABLE renderer reads
// the operation to learn which alteration was asked for, and a visitor handed
// the bare constraint could not tell this operation from its siblings.
func (op *AddConstraintOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *AddConstraintOperation) alterOperation() {}

// ValidateConstraintOperation represents ALTER TABLE ... VALIDATE CONSTRAINT.
//
// It completes a constraint that was added NOT VALID: the server scans the rows
// that were already there and marks the constraint validated. The scan takes a
// weaker lock than the one an unqualified ADD CONSTRAINT holds, which is the
// whole reason the pair exists -- so the two belong to different transactions,
// and a plan that puts them in one gains nothing.
//
// A target without [capability.AddConstraintNotValid] never sees this
// operation: the renderer that cannot write NOT VALID writes the plain ADD
// CONSTRAINT, which validates as it goes.
type ValidateConstraintOperation struct {
	// ConstraintName is the name of the constraint to validate.
	ConstraintName string
	// GeneratedName reports that the server chose ConstraintName, as
	// [DropConstraintOperation.GeneratedName] does. A renderer that can find
	// the constraint by its definition validates it that way: by Columns for
	// a foreign key, and by CheckExpression and its deferral for a CHECK. A
	// renderer that cannot validates it by ConstraintName.
	GeneratedName bool
	// ForeignKey reports that the constraint is a foreign key.
	ForeignKey bool
	// Columns, CheckExpression, Deferrable and Initially are the definition
	// [DropConstraintOperation] carries for the same purpose. A renderer reads
	// them only with GeneratedName.
	Columns         []string
	CheckExpression string
	Deferrable      bool
	Initially       string
	// ForeignTable is the table a foreign key references, qualified as the
	// database holds it, for a renderer that finds a foreign key by its
	// columns and the table it references. A renderer reads it only with
	// GeneratedName.
	ForeignTable string
}

// Accept hands the visitor this operation.
func (op *ValidateConstraintOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *ValidateConstraintOperation) alterOperation() {}

// DisableConstraintOperation represents ALTER TABLE ... NOCHECK CONSTRAINT
// name, which keeps a CHECK or a foreign key and stops checking rows against
// it until a [ValidateConstraintOperation] enables it again.
//
// A target without [capability.DisabledConstraints] never sees this
// operation: a declaration that disables a constraint is refused there before
// any statement is built.
type DisableConstraintOperation struct {
	// ConstraintName is the name of the constraint to disable.
	ConstraintName string
	// GeneratedName reports that the server chose ConstraintName, so another
	// database holding the constraint gave it another name. A renderer finds
	// the constraint by its definition: a CHECK by CheckExpression, a foreign
	// key by Columns and ForeignTable.
	GeneratedName bool
	// Added reports, with GeneratedName, that the plan adds the constraint
	// just before, without a name and without checking the rows the table
	// holds ([AddConstraintOperation.Disabled]), so the server names it where
	// the plan runs. A renderer then looks only among the constraints in the
	// state that ADD leaves, enabled and not trusted; two such constraints of
	// one definition cannot be told apart, and disabling either is the same
	// change.
	Added bool
	// CheckExpression is a CHECK's condition, and Columns and ForeignTable a
	// foreign key's columns in constraint order and the table it references,
	// as the database holds them. A renderer reads them only with
	// GeneratedName.
	CheckExpression string
	Columns         []string
	ForeignTable    string
}

// Accept hands the visitor this operation.
func (op *DisableConstraintOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *DisableConstraintOperation) alterOperation() {}

// AlterConstraintOperation represents ALTER TABLE ... ALTER CONSTRAINT name
// [NOT] DEFERRABLE | INITIALLY DEFERRED | INITIALLY IMMEDIATE, which changes
// when a foreign key is checked without dropping and re-adding it.
//
// Each field is a change to make, and a field left unset keeps what the
// constraint has: PostgreSQL reads `ALTER CONSTRAINT c INITIALLY IMMEDIATE` as a
// change of timing alone.
type AlterConstraintOperation struct {
	// ConstraintName is the name of the constraint to change.
	ConstraintName string
	// Deferrable is the new deferrability, or nil to keep it. A pointer, because
	// `NOT DEFERRABLE` and no clause at all are different statements.
	Deferrable *bool
	// Initially is the new default timing, "deferred" or "immediate", or empty
	// to keep it.
	Initially string
}

// Accept hands the visitor this operation.
func (op *AlterConstraintOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *AlterConstraintOperation) alterOperation() {}

// DropConstraintOperation represents a DROP CONSTRAINT operation in ALTER TABLE statements.
//
// This operation removes an existing constraint from a table. The constraint can be
// a primary key, unique, foreign key, check, or exclude constraint.
type DropConstraintOperation struct {
	// ConstraintName is the name of the constraint to drop
	ConstraintName string
	// IfExists indicates whether to use IF EXISTS clause to avoid errors if constraint doesn't exist
	IfExists bool
	// ForeignKey marks the constraint as a FOREIGN KEY. MySQL/MariaDB require
	// the dedicated `DROP FOREIGN KEY <name>` syntax for foreign keys rather
	// than the generic `DROP CONSTRAINT <name>`; renderers that distinguish the
	// two read this flag. Renderers where DROP CONSTRAINT already covers foreign
	// keys (PostgreSQL) may ignore it.
	ForeignKey bool
	// Check requests the dedicated `DROP CHECK <name>` spelling instead of the
	// generic `DROP CONSTRAINT <name>`. MySQL 8.0.16–8.0.18 accept only the
	// former (the generic clause arrived in 8.0.19), so planners targeting a
	// capability set without drop_constraint_generic set this for CHECK
	// constraints. Ignored when ForeignKey is set; renderers where the generic
	// clause always exists (PostgreSQL) may ignore it entirely.
	Check bool
	// Unique requests the `DROP INDEX <name>` spelling for a UNIQUE
	// constraint (dropping its backing index), which is valid across the
	// entire MySQL/MariaDB family — unlike the generic DROP CONSTRAINT
	// clause, which only exists from MySQL 8.0.19. The MySQL-family planner
	// sets it for every UNIQUE removal (issue #195). Ignored when ForeignKey
	// or Check is set; PostgreSQL-style renderers may ignore it.
	Unique bool
	// PrimaryKey requests the MySQL-family `DROP PRIMARY KEY` spelling. MySQL
	// and MariaDB do not accept a generic DROP CONSTRAINT form for primary keys,
	// and the primary key name is always implicit in that syntax.
	PrimaryKey bool
	// GeneratedName reports that the server chose ConstraintName because the
	// constraint's declaration gave none, as Oracle names an unnamed CHECK
	// SYS_C008933. Another database holding the same constraint has another
	// name for it, so a renderer that can find the constraint by its
	// definition drops it that way: by Columns for a key or a foreign key, and
	// by CheckExpression for a CHECK. A renderer that cannot drops it by
	// ConstraintName.
	GeneratedName bool
	// Columns are the constraint's columns in constraint order, where they are
	// known. A renderer reads them only with GeneratedName.
	Columns []string
	// ForeignTable is the table a foreign key references, qualified as the
	// database holds it, for a renderer that finds a foreign key by its
	// columns and the table it references: a table may hold a key on the same
	// columns for each of two tables. A renderer reads it only with
	// GeneratedName.
	ForeignTable string
	// CheckExpression is a CHECK constraint's condition as the database holds
	// it, and empty for every other kind. A renderer reads it only with
	// GeneratedName.
	CheckExpression string
	// Deferrable and Initially are that CHECK's deferral as the database holds
	// it, with Initially "deferred" or "immediate". A replacement that changes
	// only the deferral holds the same condition, so a renderer that finds
	// the CHECK by its condition reads them too. A renderer reads them only
	// with CheckExpression.
	Deferrable bool
	Initially  string
	// TwinState reports that the table holds another constraint whose name
	// the server chose with the same definition. Disabled and NotValid then
	// say which one to drop, as the database holds it, and a renderer that
	// finds the constraint by its definition finds it in that state too. A
	// renderer reads them only with GeneratedName.
	TwinState bool
	Disabled  bool
	NotValid  bool
	// Twins is how many other constraints of the table the definition, and
	// the state under TwinState, finds as well where the plan was made, and
	// TwinsKept how many of them the plan keeps. Twins cannot be told apart,
	// so a renderer that finds the constraint by its definition drops any one
	// of them, and nothing where it finds TwinsKept or fewer, or more than
	// Twins + 1. Both zero expect the definition to find one constraint. A
	// renderer reads them only with GeneratedName.
	Twins     int
	TwinsKept int
}

// Accept implements the Node interface for DropConstraintOperation.
//
// An operation is not a statement. A renderer reached with one standing alone
// has no table to alter and refuses it; the operation is rendered as part of the
// ALTER TABLE that carries it.
func (op *DropConstraintOperation) Accept(visitor Visitor) error {
	return visitor.
		// This would be handled by the visitor's VisitAlterTable method
		VisitNode(op)
}

// alterOperation implements the marker method for type safety.
func (op *DropConstraintOperation) alterOperation() {}

// RenameColumnOperation represents a RENAME COLUMN operation in ALTER TABLE statements.
//
// Both PostgreSQL and MySQL 8.0+/MariaDB 10.5.2+ natively support
// `ALTER TABLE x RENAME COLUMN old TO new`. ClickHouse 22.6+ also supports
// the same syntax on MergeTree-family engines. The runtime DB version is the
// caller's responsibility; the renderer always emits the canonical spelling.
type RenameColumnOperation struct {
	// OldName is the current column name.
	OldName string
	// NewName is the new column name.
	NewName string
}

// Accept implements the Node interface for RenameColumnOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method;
// this stub exists to satisfy the Node interface.
func (op *RenameColumnOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(

		// alterOperation implements the marker method for type safety.
		op)
}

func (op *RenameColumnOperation) alterOperation() {}

// RenameTableOperation represents a RENAME TO operation in ALTER TABLE statements.
//
// It is modeled separately from RenameColumnOperation because it changes the
// relation name itself rather than a column inside the relation. Dialects may
// render this as `ALTER TABLE old_name RENAME TO new_name` or as an equivalent
// standalone table-rename statement.
type RenameTableOperation struct {
	// NewName is the new table name.
	NewName string
	// PreserveReferences asks the target to move references to the new name
	// even when the session is configured for legacy rename behavior.
	PreserveReferences bool
}

// Accept implements the Node interface for RenameTableOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method;
// this stub exists to satisfy the Node interface.
func (op *RenameTableOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(

		// alterOperation implements the marker method for type safety.
		op)
}

func (op *RenameTableOperation) alterOperation() {}

// AddIndexOperation adds a secondary index to an existing table, the shape
// MySQL and MariaDB write as `ALTER TABLE t ADD KEY k (a)` and its `ADD INDEX`,
// `ADD SPATIAL KEY` and `ADD FULLTEXT KEY` spellings.
//
// It carries the whole index rather than a copy of its parts, because a
// table-body `KEY` and an added one are the same object declared in two places
// and a reader that modelled them differently would compare them as different.
//
// A `UNIQUE` key is not this operation. Both engines take it, but it is a
// uniqueness guarantee rather than an index alone, and it reaches the model as
// an AddConstraintOperation so that every comparison reading the constraint
// list still sees it.
type AddIndexOperation struct {
	// Index is the index to add. It is never nil in a node the parser built.
	Index *IndexNode
}

// Accept implements the Node interface for AddIndexOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method.
func (op *AddIndexOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

func (op *AddIndexOperation) alterOperation() {}

// SetCommentOperation carries an object's comment to the state a declaration
// asks for.
//
// It is an alter operation rather than a statement node because it is scoped to
// one table and travels with the other changes to it, and because the engines
// spell it in incompatible places: PostgreSQL and Oracle write a separate
// `COMMENT ON`, MySQL and MariaDB write a table option or a column clause, and
// SQL Server calls a stored procedure. Each renderer decides; the operation
// only says which object and what the comment should become
// (stokaro/ptah#2168).
type SetCommentOperation struct {
	// Column names the column whose comment is being set. Empty means the
	// table's own comment.
	Column string
	// Comment is what the comment should become. Empty removes it, which is a
	// state of its own: an engine that stores an absent comment as NULL needs
	// a statement to get there, and leaving it alone is what made a comment
	// deleted from a declaration survive in the database forever.
	Comment string
	// HasCurrent reports whether the object already carries a comment.
	//
	// Most renderers ignore it: PostgreSQL, Oracle and the MySQL family each
	// have one statement that sets, changes and clears a comment alike. SQL
	// Server does not -- a comment there is an extended property, and adding,
	// changing and dropping one are three different stored procedures. Calling
	// the wrong one is an error rather than a no-op, so that renderer needs to
	// know which state it is starting from, the way ModifyColumnOperation
	// carries the previous type and nullability for the decisions that need
	// them (stokaro/ptah#2168).
	HasCurrent bool
}

// SetTableCollationOperation changes a table's default collation, and its
// default character set where Charset names one. MySQL and MariaDB write it
// as table options, `CHARSET latin1, COLLATE latin1_bin`, or `COLLATE
// utf8mb4_bin` alone; every other renderer refuses it.
//
// The option leaves every column the table holds as it is. A column that takes
// the table's default is restated by a [ModifyColumnOperation] beside it, in
// the same ALTER TABLE: the server reads the new default for that column, and
// a value it cannot convert fails the whole statement, so the table is never
// left with the new default and the old column.
type SetTableCollationOperation struct {
	// Charset is the table's new default character set, empty where the
	// change keeps it.
	Charset string
	// Collation is the table's new default collation.
	Collation string
}

// Accept hands the visitor this operation.
func (op *SetTableCollationOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *SetTableCollationOperation) alterOperation() {}

// RenameConstraintOperation renames a constraint in place.
//
// It exists for a NOT NULL constraint whose name drifted, which is the one
// change where dropping and re-adding is not equivalent: PostgreSQL generates a
// name for an unnamed NOT NULL, so `DROP CONSTRAINT` followed by
// `ALTER COLUMN ... SET NOT NULL` would land on the generated name rather than
// the declared one, and the column is momentarily nullable in between
// (stokaro/ptah#2161).
//
// The statement is PostgreSQL 18's, and callers gate it on
// [capability.NamedNotNullConstraints] rather than on the dialect name.
type RenameConstraintOperation struct {
	// From is the name the database holds.
	From string
	// To is the name the declaration asks for.
	To string
	// Index asks for the constraint's index to take the new name too, where the
	// index has the old one. Oracle names the index of a key after the key and
	// leaves it at a rename, so the old name stays taken among the schema's
	// indexes. PostgreSQL renames the index with its constraint. Only the Oracle
	// renderer reads it.
	Index bool
}

// Accept implements the Node interface for RenameConstraintOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method;
// this stub exists to satisfy the Node interface.
func (op *RenameConstraintOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(

		// alterOperation implements the marker method for type safety.
		op)
}

func (op *RenameConstraintOperation) alterOperation() {}

// RenameIndexOperation renames an index of the table in place, as MySQL,
// MariaDB and YDB spell it: `ALTER TABLE t RENAME INDEX a TO b`, or `RENAME
// KEY` on the first two.
//
// On MySQL and MariaDB a UNIQUE constraint is an index, so the operation
// renames one too. The MySQL-family renderers and the YDB renderer write it;
// the other renderers refuse it, because their engines rename an index with a
// statement of its own or not at all.
type RenameIndexOperation struct {
	// From is the name the index has.
	From string
	// To is the name it takes.
	To string
}

// Accept hands the visitor this operation. The rendering is the ALTER TABLE
// renderer's, which reads the operation out of the statement that carries it.
func (op *RenameIndexOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *RenameIndexOperation) alterOperation() {}

// AlterIndexVisibilityOperation shows or hides an index from the optimizer in
// place, as MySQL spells it, `ALTER TABLE t ALTER INDEX k VISIBLE | INVISIBLE`,
// MariaDB, `ALTER TABLE t ALTER INDEX k NOT IGNORED | IGNORED`, and
// CockroachDB, `ALTER INDEX t@k VISIBLE | NOT VISIBLE`. The server keeps
// maintaining a hidden index; only the optimizer stops using it. The
// MySQL-family renderers and the PostgreSQL renderer for CockroachDB write it;
// the other renderers refuse it, because their engines have no such index.
type AlterIndexVisibilityOperation struct {
	// IndexName is the index to show or hide.
	IndexName string
	// Invisible hides the index; false shows it.
	Invisible bool
}

// Accept hands the visitor this operation. The rendering is the ALTER TABLE
// renderer's, which reads the operation out of the statement that carries it.
func (op *AlterIndexVisibilityOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *AlterIndexVisibilityOperation) alterOperation() {}

// ReplaceIndexOperation drops an index and adds it again under the same name
// in one statement: `ALTER TABLE t DROP INDEX k, ADD INDEX k (...)`. It is how
// the MySQL family changes what it cannot change in place, such as an index
// comment. One statement leaves no moment without the index, and MySQL 8.4.11
// refuses a DROP INDEX alone on an index a foreign key needs (ERROR 1553)
// while it takes the pair. The MySQL-family renderers write it; the other
// renderers refuse it.
type ReplaceIndexOperation struct {
	// Index is the index as it is added. Its name is the one dropped, unless
	// Drops names the ones to drop.
	Index *IndexNode
	// Drops names the indexes the statement drops, where they are not the one
	// it adds.
	Drops []string
	// DropsUniqueConstraint reports that the index dropped is the one a
	// UNIQUE constraint enforces, as [DropIndexNode.EnforcesUniqueConstraint]
	// does: a safety check reads it to see a rebuild that loses uniqueness.
	DropsUniqueConstraint bool
}

// Accept hands the visitor this operation. The rendering is the ALTER TABLE
// renderer's, which reads the operation out of the statement that carries it.
func (op *ReplaceIndexOperation) Accept(visitor Visitor) error { return visitor.VisitNode(op) }

// alterOperation implements the marker method for type safety.
func (op *ReplaceIndexOperation) alterOperation() {}

// Accept implements the Node interface for SetCommentOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method;
// this stub exists to satisfy the Node interface.
func (op *SetCommentOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(

		// alterOperation implements the marker method for type safety.
		op)
}

func (op *SetCommentOperation) alterOperation() {}

// SetConstraintCommentOperation sets, changes or clears the comment of one
// constraint of the table the surrounding ALTER TABLE names.
//
// It is an operation of its own rather than a field of [SetCommentOperation]
// because only the PostgreSQL family has a statement for it, `COMMENT ON
// CONSTRAINT ... ON table`. A renderer that has none refuses the operation as
// one it does not know, where a field it did not read would write the table's
// comment instead. Callers gate it on [capability.ConstraintComments].
type SetConstraintCommentOperation struct {
	// Constraint names the constraint as the database holds it.
	Constraint string
	// Comment is what the comment should become. Empty removes it.
	Comment string
}

// Accept implements the Node interface for SetConstraintCommentOperation.
//
// The actual rendering is handled by the dialect's VisitAlterTable method;
// this stub exists to satisfy the Node interface.
func (op *SetConstraintCommentOperation) Accept(visitor Visitor) error {
	return visitor.VisitNode(op)
}

func (op *SetConstraintCommentOperation) alterOperation() {}
