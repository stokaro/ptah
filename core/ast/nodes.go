package ast

import (
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Node represents any SQL AST node that can be visited by a Visitor.
//
// All AST nodes implement this interface to participate in the visitor pattern.
// The Accept method allows visitors to traverse the AST and generate
// dialect-specific SQL output.
type Node interface {
	// Accept implements the visitor pattern for rendering
	Accept(visitor Visitor) error
}

// AlterTableNode represents ALTER TABLE statements with one or more operations.
//
// This node can contain multiple operations like adding columns, dropping columns,
// or modifying existing columns. Each operation is represented by a specific
// AlterOperation implementation.
type AlterTableNode struct {
	// IfExists skips the whole statement if the table is absent.
	IfExists bool
	// Name is the name of the table to alter
	Name string
	// Operations contains the list of operations to perform on the table, in an
	// order that runs when each is a statement of its own.
	Operations []AlterOperation
	// OneStatement, when set, is what one ALTER TABLE writes for Operations: the
	// same changes in the order that statement lists them, less a change a later
	// one replaces. A server reads a statement as a whole, so this order may hold
	// only inside one statement. A renderer writes it where all of it fits one ALTER
	// TABLE, separated by commas, and writes Operations instead where one of its
	// changes needs another statement beside it, such as a backfill or a comment.
	// It holds the same operation values as Operations: a pass that rewrites an
	// operation in place reaches both, and a pass that replaces one in Operations has
	// to replace it here, or the renderer writes Operations.
	OneStatement []AlterOperation
	// Algorithm is the MySQL-family `ALGORITHM=` value the statement asks the
	// server for -- INSTANT, INPLACE or COPY -- and is empty when the
	// statement asks for nothing.
	//
	// It is a request the server refuses rather than a hint it may ignore, so
	// a statement carrying it either runs the way it said or does not run.
	// Renderers for targets without [capability.AlterTableAlgorithmLock] leave
	// it out; see the MySQL renderer for what happens to the request there.
	Algorithm string
	// Lock is the MySQL-family `LOCK=` value -- NONE, SHARED, EXCLUSIVE or
	// DEFAULT -- and is empty when the statement asks for nothing. It travels
	// with Algorithm because the two are one grammar; see
	// [capability.AlterTableAlgorithmLock].
	Lock string
}

// Accept implements the Node interface for AlterTableNode.
func (n *AlterTableNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// EnumNode represents a CREATE TYPE ... AS ENUM statement (PostgreSQL-specific).
//
// Enums are primarily supported by PostgreSQL. Other databases may handle
// enum-like functionality differently (e.g., CHECK constraints with IN clauses).
type EnumNode struct {
	// Name is the name of the enum type
	Name string
	// Values contains the list of allowed enum values
	Values []string
	// Comment is the type's own comment. The PostgreSQL family writes it with
	// COMMENT ON TYPE after the CREATE; a dialect that writes an enum inline in
	// a column has no type to put it on.
	Comment string
}

// NewEnum creates a new enum node with the specified name and values.
//
// Example:
//
//	enum := NewEnum("status", "active", "inactive", "pending")
func NewEnum(name string, values ...string) *EnumNode {
	return &EnumNode{
		Name:   name,
		Values: slices.Clone(values),
	}
}

// Accept implements the Node interface for EnumNode.
func (n *EnumNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateTableNode represents a CREATE TABLE statement with all its components.
//
// This node contains the complete definition of a table including columns,
// constraints, dialect-specific options, and optional comments. It supports
// a fluent API for easy construction.
type CreateTableNode struct {
	// Mode specifies generated periods, optimized storage or graph semantics.
	Mode *schemaext.TableMode `json:",omitempty"`
	// Projections holds the stored queries declared in the table body.
	Projections []schemaext.TableProjection `json:",omitempty"`
	// OwnedObjects captures the named child objects created with this table.
	OwnedObjects schemaext.Objects
	// OwnedConstraints are source declarations awaiting shared naming and folding.
	OwnedConstraints []*OwnedIndexConstraint
	// Facets carries inline settings interpreted by the selected feature owner.
	Facets schemaext.Facets
	// Name is the name of the table to create
	Name string
	// IfNotExists preserves an IF NOT EXISTS guard when present.
	IfNotExists bool
	// PrimaryKeyServerNamed reports that the server chose the name of the
	// table's primary key, which the node leaves unnamed. A renderer that names
	// an unnamed primary key writes this one with no name, so the server names
	// it again.
	PrimaryKeyServerNamed bool
	// Columns contains all column definitions for the table
	Columns []*ColumnNode
	// Constraints contains table-level constraints (PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK)
	Constraints []*ConstraintNode
	// Options contains dialect-specific table options like ENGINE for MySQL
	Options map[string]string
	// Indexes carries indexes declared inside the column list rather than as
	// separate statements. ClickHouse writes its data-skipping indexes there,
	// and a live server's SHOW CREATE TABLE returns them that way, so a reader
	// that only understood standalone CREATE INDEX lost them (stokaro/ptah#1574).
	Indexes []*IndexNode
	// Elements is the order the table body declared its columns, constraints,
	// indexes and owned objects in.
	//
	// Columns, Constraints and Indexes above are three slices, so between them
	// they cannot say which came first, and on MySQL and MariaDB that is
	// load-bearing. An index takes its name from the first free candidate at
	// the moment it is read, so `CONSTRAINT b FOREIGN KEY (a) ..., KEY (b)`
	// builds `b` and `b_2` while the same two elements the other way round is
	// refused with `ERROR 1061 Duplicate key name`. Measured on MySQL 26.7 and
	// MariaDB 12.3, and on the 8.4 and 11.8 lines before them. MySQL numbers
	// an unnamed CHECK in the order the body writes it, on a column or on the
	// table, so `CHECK (b > 0), a int CHECK (a > 0)` names the table-level
	// CHECK `_chk_1` (stokaro/ptah#3741).
	//
	// [CreateTableNode.AddColumn], [CreateTableNode.AddConstraint] and
	// [CreateTableNode.AddIndex] record an element each. A node whose slices
	// were assigned directly records none, and a reader that finds a slice's
	// elements missing falls back to that slice's own order (stokaro/ptah#2773).
	Elements []TableElement
	// SelectBody stores the SELECT tail for CREATE TABLE ... SELECT statements.
	SelectBody string
	// CommentStated reports that the statement writes a comment, be it an
	// empty one, which a table that takes its structure from another then has
	// in place of the other's comment.
	CommentStated bool
	// StructureFrom names the table whose columns this one takes, as
	// ClickHouse's `CREATE TABLE a AS b ENGINE = ...` does. Columns is then
	// empty. Empty states none.
	StructureFrom string
	// CustomSQL is raw SQL the author asked to be appended to CREATE TABLE,
	// written verbatim after the closing parenthesis and before the statement
	// terminator.
	//
	// It is a separate field from Options because Options is a key=value map a
	// renderer spells as `KEY=VALUE`; a clause such as `PARTITION BY RANGE (id)`
	// or `WITHOUT OIDS` has no key and no value, so routing it through Options
	// produced `CUSTOM=PARTITION BY RANGE (id)`, which no server parses.
	//
	// Ptah does not read the text. It is emitted on every dialect rather than
	// gated on one, because it is the author's own SQL for the target they
	// wrote it against and Ptah has nothing to check it with -- a capability
	// gate here would be a guess about text nobody parsed. See
	// stokaro/ptah#2590.
	CustomSQL string
	// Comment is an optional table comment
	Comment string
}

// NewCreateTable creates a new CREATE TABLE node with the specified table name.
//
// The returned node has empty slices for columns and constraints, and an empty
// options map. Use the fluent API methods to add columns, constraints, and options.
//
// Example:
//
//	table := NewCreateTable("users")
func NewCreateTable(name string) *CreateTableNode {
	return &CreateTableNode{
		Name:        name,
		Columns:     make([]*ColumnNode, 0),
		Constraints: make([]*ConstraintNode, 0),
		Options:     make(map[string]string),
	}
}

// Accept implements the Node interface for CreateTableNode.
func (n *CreateTableNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateSchemaNode represents a CREATE SCHEMA statement.
type CreateSchemaNode struct {
	// Name is the schema name.
	Name string
	// IfNotExists preserves an IF NOT EXISTS guard when the dialect supports it.
	IfNotExists bool
	// Comment is an optional schema comment.
	Comment string
	// Charset is an optional default character set for MySQL-compatible dialects.
	Charset string
	// Collate is an optional default collation for MySQL-compatible dialects.
	Collate string
	// Engine is an optional database engine with its arguments and settings,
	// as written after ENGINE =, for ClickHouse.
	Engine string
}

// NewCreateSchema creates a new CREATE SCHEMA node.
func NewCreateSchema(name string) *CreateSchemaNode {
	return &CreateSchemaNode{Name: name}
}

// Accept implements the Node interface for CreateSchemaNode.
func (n *CreateSchemaNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateDatabaseNode represents a CREATE DATABASE statement.
type CreateDatabaseNode struct {
	// Name is the database name.
	Name string
	// IfNotExists preserves an IF NOT EXISTS guard when the dialect supports it.
	IfNotExists bool
	// Charset is an optional default character set, on a dialect where a
	// database is what the model calls a schema and carries one, as MySQL and
	// MariaDB do. Empty states none.
	Charset string
	// Collate is an optional default collation, on the same dialects as
	// Charset. Empty states none.
	Collate string
	// Engine is an optional database engine with its arguments and settings,
	// as written after ENGINE =, on a dialect where a database has one, as
	// ClickHouse's has. Empty states none.
	Engine string
	// Comment is an optional database comment, on the same dialects as Engine.
	Comment string
}

// NewCreateDatabase creates a new CREATE DATABASE node.
func NewCreateDatabase(name string) *CreateDatabaseNode {
	return &CreateDatabaseNode{Name: name}
}

// Accept implements the Node interface for CreateDatabaseNode.
func (n *CreateDatabaseNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AddColumn adds a column to the CREATE TABLE statement, records where it sat
// in the table body, and returns the table node for chaining.
//
// Example:
//
//	table.AddColumn(NewColumn("id", "INTEGER").SetPrimary())
func (n *CreateTableNode) AddColumn(column *ColumnNode) *CreateTableNode {
	n.Columns = append(n.Columns, column)
	n.Elements = append(n.Elements, TableElement{Column: column})
	return n
}

// SetIfNotExists marks the CREATE TABLE statement as conditional.
func (n *CreateTableNode) SetIfNotExists() *CreateTableNode {
	n.IfNotExists = true
	return n
}

// SetSelectBody stores the SELECT tail for CREATE TABLE ... SELECT statements.
func (n *CreateTableNode) SetSelectBody(body string) *CreateTableNode {
	n.SelectBody = body
	return n
}

// TableElement is one entry in a table body's declaration order.
//
// Exactly one field is set. Common elements point to their nodes instead of
// recording indexes into growing slices. Owned elements name their objects
// by stable identities in CreateTableNode.OwnedObjects.
type TableElement struct {
	// Projection is the query declared at this position in the table body.
	Projection *schemaext.TableProjection `json:",omitempty"`
	// Column is the element, when it was a column definition.
	Column *ColumnNode
	// Constraint is the element, when it was a table-level constraint.
	Constraint *ConstraintNode
	// Index is the element, when it was an inline index.
	Index *IndexNode
	// Objects names the child declarations this element contributes. Their
	// values live in CreateTableNode.OwnedObjects; this slice records order.
	Objects []objectidentity.ID
	// OwnedConstraint is an owner-defined index constraint awaiting naming.
	OwnedConstraint *OwnedIndexConstraint
	// OfColumn is the column whose definition wrote Constraint, when the
	// column carries more than one CHECK and the later ones stand on the
	// table: `a int CHECK (a > 0) CHECK (a < 10)` records `a < 10` as a
	// table-level CHECK whose OfColumn is a. It is nil for a constraint the
	// table body wrote itself.
	OfColumn *ColumnNode
}

// AddConstraint adds a table-level constraint and returns the table node for chaining.
//
// Example:
//
//	table.AddConstraint(NewUniqueConstraint("uk_email", "email"))
func (n *CreateTableNode) AddConstraint(constraint *ConstraintNode) *CreateTableNode {
	n.Constraints = append(n.Constraints, constraint)
	n.Elements = append(n.Elements, TableElement{Constraint: constraint})
	return n
}

// AddIndex adds an inline index and records where it sat in the table body.
//
// It exists so that the order cannot be recorded by some callers and not
// others: appending to Indexes directly leaves Elements behind, and a reader
// that trusts Elements would then see a table missing one of its indexes.
func (n *CreateTableNode) AddIndex(index *IndexNode) *CreateTableNode {
	n.Indexes = append(n.Indexes, index)
	n.Elements = append(n.Elements, TableElement{Index: index})
	return n
}

// SetOption sets a dialect-specific table option and returns the table node for chaining.
//
// Common options include:
//   - MySQL/MariaDB: ENGINE, CHARSET, COLLATE
//   - PostgreSQL: TABLESPACE, WITH
//
// Example:
//
//	table.SetOption("ENGINE", "InnoDB")
func (n *CreateTableNode) SetOption(key, value string) *CreateTableNode {
	if n.Options == nil {
		n.Options = make(map[string]string)
	}
	n.Options[key] = value
	return n
}

// ColumnNode represents a table column definition with all its attributes.
//
// This node contains the complete specification of a table column including
// its data type, constraints, default values, and other properties. It supports
// a fluent API for easy configuration.
type ColumnNode struct {
	// Facets carries inline settings interpreted by the selected feature owner.
	Facets schemaext.Facets
	// Name is the column name
	Name string
	// Type is the column data type (e.g., "INTEGER", "VARCHAR(255)", "TIMESTAMP")
	Type string
	// TypeRawSQL records that Type came from Atlas HCL's sql() raw expression
	// -- `type = sql("USER_DEFINED")` -- rather than from a type the Atlas HCL
	// grammar names. Type always holds the reduced SQL text, so SQL renderers
	// need not consult this; it exists so a writer emitting Atlas HCL can put
	// the call back instead of a bare identifier the Atlas community binary
	// refuses.
	TypeRawSQL bool
	// TypeIsDeclaredText records that Type came from a catalog that stores the
	// declaration verbatim, which is SQLite and nothing else.
	//
	// The SQLite renderer honors it by writing the type as it stands. Without
	// it that renderer canonicalizes -- `VARCHAR(80)` becomes `TEXT` -- which
	// is right for a declaration a person wrote and wrong for a description of
	// a database that already has one (stokaro/ptah#2040).
	TypeIsDeclaredText bool
	// EnumType records that the column's declared type names an enum the schema
	// declares, an array of one, or a domain over one, rather than a built-in
	// type.
	//
	// PostgreSQL needs this to attach `USING <column>::text::<type>` when an
	// existing column changes type into an enum: without the cast the server
	// refuses the migration with `column ... cannot be cast automatically`
	// (SQLSTATE 42804).
	// Identity comes from the declaration and never from the type's spelling --
	// an enum called "status_kind" is exactly as much an enum as one called
	// "enum_status" (stokaro/ptah#931 item 1).
	//
	// Dialects that model enums on the column instead of as a standalone type
	// rewrite Type to their inline form (MySQL `ENUM(...)`, SQLite `TEXT` plus a
	// CHECK), and this flag still reports what the author declared.
	EnumType bool
	// Nullable indicates whether the column allows NULL values (default: true)
	Nullable bool
	// ExplicitNull writes NULL on a nullable column. The column means the same
	// without it on every engine this package renders, except that a MySQL
	// TIMESTAMP column with explicit_defaults_for_timestamp off is NOT NULL unless
	// it says otherwise.
	ExplicitNull bool
	// Primary indicates whether this column is part of the primary key
	Primary bool
	// Unique indicates whether this column has a unique constraint
	Unique bool
	// AutoInc indicates whether this column is auto-incrementing
	AutoInc bool
	// IdentityGeneration stores PostgreSQL identity generation mode: ALWAYS or BY_DEFAULT.
	IdentityGeneration string
	// IdentityStart stores the optional PostgreSQL identity START WITH value.
	IdentityStart string
	// IdentityIncrement stores the optional PostgreSQL identity INCREMENT BY value.
	IdentityIncrement string
	// IdentityOptions stores raw PostgreSQL identity sequence options for SQL round-trips.
	IdentityOptions string
	// Default contains the default value specification (literal or function)
	Default *DefaultValue
	// Check contains a check constraint expression for this column
	Check string
	// CheckName is an optional explicit constraint name for the column-level
	// CHECK. When empty, dialect renderers emit an unnamed `CHECK (...)` and
	// the engine names it.
	CheckName string
	// CheckNotEnforced marks the column-level CHECK as one the server keeps
	// and does not check. See [ConstraintNode.NotEnforced].
	CheckNotEnforced bool
	// NotNullConstraintName is an optional explicit constraint name for the
	// column's NOT NULL.
	//
	// It is only meaningful where the target PERSISTS that name as an
	// addressable catalog object -- PostgreSQL 18 records one per NOT NULL in
	// pg_constraint with contype 'n', keyed to the column through conkey, and
	// can drop, add and rename it by name. PostgreSQL 17 accepts the same
	// syntax and stores nothing, and MariaDB 12.3 refuses it outright, so the
	// name is gated on [capability.NamedNotNullConstraints] rather than on the
	// syntax being parseable (stokaro/ptah#2161).
	//
	// Empty means the declaration did not name the constraint, which is not the
	// same as naming it whatever the engine generated: an omitted name leaves
	// the actual name unmanaged, under the repository's omitted-attribute rule.
	NotNullConstraintName string
	// GeneratedExpression stores the raw SQL expression for generated columns.
	GeneratedExpression string
	// GeneratedKind stores the generated column kind, such as VIRTUAL or STORED.
	GeneratedKind string
	// Collate is an optional column collation.
	Collate string
	// Comment is an optional column comment
	Comment string
	// ForeignKey contains foreign key reference information if this column references another table
	ForeignKey *ForeignKeyRef
}

// NewColumn creates a new column node with the specified name and data type.
//
// The column is created with nullable=true by default. Use the fluent API
// methods to configure other properties.
//
// Example:
//
//	column := NewColumn("email", "VARCHAR(255)")
func NewColumn(name, dataType string) *ColumnNode {
	return &ColumnNode{
		Name:     name,
		Type:     dataType,
		Nullable: true, // Default to nullable
	}
}

// Accept implements the Node interface for ColumnNode.
func (n *ColumnNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// SetPrimary marks the column as a primary key and returns the column for chaining.
//
// Nullability is left alone. "A primary key is NOT NULL" is a rule of the
// dialect, not of this AST: SQLite does not enforce it on a rowid table, where
// `id INTEGER PRIMARY KEY` is a rowid alias whose `pragma table_info.notnull`
// is 0 and which accepts an explicit NULL insert. Clearing the flag here made
// every reader of a SQLite database and every parser of SQLite DDL invent a
// NOT NULL its source never wrote, so a dump taken through `schema inspect`
// restored a stricter table than the one it read. See stokaro/ptah#1235.
//
// The dialects that do enforce it say so in their own renderer, which is where
// the dialect is known. On the CREATE TABLE path they always have: the
// PostgreSQL, MySQL, MariaDB and SQL Server renderers write NOT NULL beside
// PRIMARY KEY without consulting this flag, and the ClickHouse renderer
// excludes a primary-key column from Nullable() wrapping.
//
// The ALTER path is not free of it, and assuming otherwise cost a live
// regression. The PostgreSQL and SQL Server MODIFY-COLUMN renderers do read
// this flag, and PostgreSQL refuses `ALTER COLUMN ... DROP NOT NULL` on a key
// column outright (SQLSTATE 42P16), so leaving the flag set there made every
// modification of a single-column key column unappliable. Both now take the
// primary-key branch as well; see the guards in engine/builtin, pinned by
// TestModifyColumn_KeyColumnNeverRendersNullable across every supported
// dialect. Any new consumer of this flag owes the same decision.
//
// SQLite's own answer is not "never" either, and a consumer that reads it as
// such is wrong in the other direction: a STRICT or WITHOUT ROWID table does
// make its key columns NOT NULL, and the catalog reports them that way. The
// rule is a property of the table rather than of the dialect, so it lives in
// internal/sqlitekey with the measured shape table rather than here.
//
// Example:
//
//	column.SetPrimary()
func (n *ColumnNode) SetPrimary() *ColumnNode {
	n.Primary = true
	return n
}

// SetNotNull marks the column as NOT NULL and returns the column for chaining.
//
// Example:
//
//	column.SetNotNull()
func (n *ColumnNode) SetNotNull() *ColumnNode {
	n.Nullable = false
	return n
}

// SetUnique marks the column as UNIQUE and returns the column for chaining.
//
// This creates a column-level unique constraint. For multi-column unique
// constraints, use table-level constraints instead.
//
// Example:
//
//	column.SetUnique()
func (n *ColumnNode) SetUnique() *ColumnNode {
	n.Unique = true
	return n
}

// SetAutoIncrement marks the column as auto-incrementing and returns the column for chaining.
//
// Auto-increment behavior varies by database:
//   - MySQL/MariaDB: AUTO_INCREMENT
//   - PostgreSQL: SERIAL or IDENTITY
//   - SQLite: AUTOINCREMENT
//
// Example:
//
//	column.SetAutoIncrement()
func (n *ColumnNode) SetAutoIncrement() *ColumnNode {
	n.AutoInc = true
	return n
}

// SetIdentity marks the column as a PostgreSQL identity column and returns the column for chaining.
func (n *ColumnNode) SetIdentity(generation, start, increment string) *ColumnNode {
	n.AutoInc = true
	n.IdentityGeneration = generation
	n.IdentityStart = start
	n.IdentityIncrement = increment
	return n
}

// SetIdentityOptions stores raw PostgreSQL identity sequence options and returns the column for chaining.
func (n *ColumnNode) SetIdentityOptions(options string) *ColumnNode {
	n.IdentityOptions = strings.TrimSpace(options)
	return n
}

// SetDefault sets a literal default value and returns the column for chaining.
//
// The value should be properly quoted for string literals (e.g., "'active'").
// For function calls, use SetDefaultExpression instead.
//
// Example:
//
//	column.SetDefault("'active'")
//	column.SetDefault("0")
func (n *ColumnNode) SetDefault(value string) *ColumnNode {
	n.Default = &DefaultValue{Value: value, ValueSet: true}
	return n
}

// SetDefaultExpression sets a function as the default value and returns the column for chaining.
//
// Common functions include NOW(), CURRENT_TIMESTAMP, UUID(), etc.
//
// Example:
//
//	column.SetDefaultExpression("NOW()")
//	column.SetDefaultExpression("UUID()")
func (n *ColumnNode) SetDefaultExpression(fn string) *ColumnNode {
	n.Default = &DefaultValue{Expression: fn}
	return n
}

// SetCheck sets a check constraint expression and returns the column for chaining.
//
// The expression should be a valid SQL boolean expression that references
// the column.
//
// Example:
//
//	column.SetCheck("status IN ('active', 'inactive')")
//	column.SetCheck("price > 0")
func (n *ColumnNode) SetCheck(expression string) *ColumnNode {
	n.Check = expression
	return n
}

// SetCheckName sets the constraint name used to emit
// `CONSTRAINT <name> CHECK (...)` instead of the unnamed inline form.
// Use this when round-trip stability with database introspection is
// required (e.g. for drift detection on field-level CHECKs).
func (n *ColumnNode) SetCheckName(name string) *ColumnNode {
	n.CheckName = name
	return n
}

// SetNotNullConstraintName sets the constraint name used to emit
// `CONSTRAINT <name> NOT NULL` instead of the bare form.
//
// It does not itself mark the column NOT NULL: a name describes a constraint
// that [ColumnNode.SetNotNull] establishes, and setting one on a nullable
// column names nothing.
func (n *ColumnNode) SetNotNullConstraintName(name string) *ColumnNode {
	n.NotNullConstraintName = name
	return n
}

// SetGenerated marks the column as generated from the supplied raw SQL expression.
func (n *ColumnNode) SetGenerated(expression, kind string) *ColumnNode {
	n.GeneratedExpression = expression
	n.GeneratedKind = kind
	return n
}

// SetCollate sets the column collation and returns the column for chaining.
func (n *ColumnNode) SetCollate(collate string) *ColumnNode {
	n.Collate = collate
	return n
}

// SetComment sets a column comment and returns the column for chaining.
//
// Example:
//
//	column.SetComment("User's email address")
func (n *ColumnNode) SetComment(comment string) *ColumnNode {
	n.Comment = comment
	return n
}

// SetForeignKey sets a foreign key reference and returns the column for chaining.
//
// This creates a column-level foreign key constraint. The name parameter
// is the constraint name.
//
// Example:
//
//	column.SetForeignKey("users", "id", "fk_orders_user")
func (n *ColumnNode) SetForeignKey(table, column, name string) *ColumnNode {
	n.ForeignKey = &ForeignKeyRef{
		Table:  table,
		Column: column,
		Name:   name,
	}
	return n
}

// ConstraintColumn represents a column reference inside a table-level constraint.
type ConstraintColumn struct {
	// Name is the referenced column name. It is empty when the part is an
	// expression rather than a column, in which case Expr carries it.
	Name string
	// Expr is a MySQL functional key part -- the expression written where a
	// column name would go, as in KEY k ((a + 1)) -- without its outer
	// parentheses. It is empty for an ordinary column part, and the two are
	// never both set.
	//
	// Only MySQL has these. MariaDB answers ERROR 1064 to the syntax, and MySQL
	// itself refuses one in a PRIMARY KEY with ERROR 3756, so a reader that
	// accepts this field is not thereby accepting it everywhere.
	Expr string
	// Prefix stores MySQL index prefix length, as in PRIMARY KEY (`name` (7)).
	Prefix string
	// Desc is true when the constraint column is declared with DESC ordering.
	Desc bool
}

// ConstraintNode represents common table constraints (PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK).
//
// Table-level constraints can span multiple columns and are defined separately
// from column definitions. This is different from column-level constraints
// which are defined as part of the column specification.
type ConstraintNode struct {
	// Facets carries inline settings interpreted by the selected feature
	// owner. On a PRIMARY KEY they are the key's, such as the MySQL family's
	// KEY_BLOCK_SIZE hint.
	Facets schemaext.Facets
	// Type specifies the constraint type (PRIMARY KEY, UNIQUE, etc.)
	Type ConstraintType
	// Name is the constraint name (optional for some constraint types)
	Name string
	// Columns contains the list of column names involved in the constraint
	Columns []string
	// ColumnParts contains structured column references for dialect-specific
	// attributes such as MySQL prefix lengths and DESC ordering.
	ColumnParts []ConstraintColumn
	// IncludeColumns contains PostgreSQL INCLUDE columns for primary key and
	// unique constraints.
	IncludeColumns []string
	// NullsDistinct carries PostgreSQL UNIQUE NULLS [NOT] DISTINCT state.
	// Nil means the clause was not specified.
	NullsDistinct *bool
	// Deferrable marks a PRIMARY KEY, UNIQUE or CHECK constraint whose check
	// may be postponed to the end of a transaction. A foreign key carries its
	// own on [ForeignKeyRef.Deferrable]. A renderer for a target that cannot
	// defer the constraint refuses it rather than write it plain; only a
	// target whose descriptor states
	// [ptah.run/core/platform/descriptor.Deferral.Checks] defers a
	// CHECK.
	Deferrable bool
	// Initially is the default timing of a deferrable key: "deferred" or
	// "immediate", or empty for a clause the author did not write, which is
	// IMMEDIATE.
	Initially string
	// Reference contains foreign key reference information (only for FOREIGN KEY constraints)
	Reference *ForeignKeyRef
	// Expression contains the check expression (only for CHECK constraints)
	Expression string
	// NotValid asks the server to add the constraint without scanning the rows
	// that are already there, leaving it enforced for new rows and unvalidated
	// for the old ones until a [ValidateConstraintOperation] completes it.
	//
	// It is only meaningful on an added constraint: a table created with the
	// constraint has no prior rows to exempt. Renderers for targets without
	// [capability.AddConstraintNotValid] leave it out and write the plain
	// constraint, which validates as it goes.
	NotValid bool
	// NotEnforced marks a CHECK the server keeps and does not check, written
	// `NOT ENFORCED`: PostgreSQL 18 records it in pg_constraint.conenforced,
	// and MySQL 8.0.16 and later in TABLE_CONSTRAINTS.ENFORCED. A foreign
	// key's is on [ForeignKeyRef.NotEnforced]. A renderer for a target without
	// the clause refuses the constraint rather than write one that checks
	// every row (stokaro/ptah#3853).
	NotEnforced bool
	// WithoutOverlaps marks a PRIMARY KEY or UNIQUE constraint whose last column
	// is a range or multirange that the key keeps from overlapping between rows
	// that agree on the other columns: `PRIMARY KEY (id, valid_at WITHOUT
	// OVERLAPS)`. PostgreSQL 18 builds a GiST index for it and records
	// pg_constraint.conperiod. A foreign key's PERIOD is on
	// [ForeignKeyRef.Period]. A renderer for a target without
	// [ptah.run/core/platform/capability.TemporalKeys] refuses the constraint
	// rather than write a key that accepts the overlapping rows
	// (stokaro/ptah#6330).
	WithoutOverlaps bool
	// UsingMethod specifies the primary key index access method.
	UsingMethod string
	// UsingIndex names the existing unique index a PRIMARY KEY or UNIQUE
	// constraint is made of, as PostgreSQL's `ALTER TABLE ... ADD [CONSTRAINT
	// name] UNIQUE USING INDEX index` writes it. The key's columns, INCLUDE
	// columns and NULLS treatment are then the index's, which the statement
	// does not write, so Columns is empty, and the server renames the index to
	// the constraint's name. Empty for a key that lists its columns. No
	// renderer writes a constraint that sets it.
	UsingIndex string
	// Comment is the constraint's description.
	//
	// PostgreSQL stores it through COMMENT ON CONSTRAINT, which is its own
	// statement after the table rather than a clause inside it. A target with
	// no spelling for it renders nothing, the way it already treats a table
	// comment it cannot store.
	Comment string
}

// Accept implements the Node interface for ConstraintNode.
func (n *ConstraintNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// IndexPart represents one column or expression inside a CREATE INDEX column list.
type IndexPart struct {
	// Name is the indexed column name.
	Name string
	// Expr is a raw indexed expression. It is mutually exclusive with Name.
	Expr string
	// Operator is the PostgreSQL operator class for this index part.
	Operator string
	// Prefix stores the MySQL index prefix length for column parts.
	Prefix string
	// Desc indicates DESC ordering for this index part.
	Desc bool
	// Collation is the collation this part orders by on PostgreSQL and
	// YugabyteDB, spelled as [ptah.run/core/schemamodel.IndexPart.Collation]
	// says. Empty writes no COLLATE.
	Collation string
	// Sharding is [IndexShardingHash] or [IndexShardingRange] where a
	// YugabyteDB part names one, and empty where the server decides.
	Sharding string
	// NullsOrder carries an explicit NULLS ordering: "FIRST", "LAST", or
	// empty when the part uses the direction's default. PostgreSQL's defaults
	// are NULLS LAST for ASC and NULLS FIRST for DESC, so an empty value
	// renders no clause and reproduces the index either way.
	NullsOrder string
}

// The values of IndexPart.Sharding.
const (
	IndexShardingHash  = "HASH"
	IndexShardingRange = "RANGE"
)

// Index NULLS ordering spellings for IndexPart.NullsOrder.
const (
	NullsOrderFirst = "FIRST"
	NullsOrderLast  = "LAST"
)

// Reference returns the column name or expression represented by the index part.
func (p IndexPart) Reference() string {
	if p.Expr != "" {
		return p.Expr
	}
	return p.Name
}

// IndexNode represents a CREATE INDEX statement.
//
// Indexes can be unique or non-unique and may specify an index type
// depending on the database system capabilities. PostgreSQL-specific
// features like partial indexes and operator classes are also supported.
type IndexNode struct {
	// Facets carries inline settings interpreted by the selected feature owner.
	Facets schemaext.Facets
	// Name is the raw, unqualified index identifier. Dialect renderers derive
	// its namespace from Table.
	Name string
	// Table is the qualified name of the table to index.
	Table string
	// Only is PostgreSQL's `ON ONLY`: the index of a partitioned table is
	// created without the copies its partitions would get, which `ALTER INDEX
	// ... ATTACH PARTITION` attaches one by one. It comes from parsed SQL;
	// the built-in renderer refuses it to avoid indexing the partitions.
	Only bool
	// Columns contains the list of column names to include in the index
	Columns []string
	// Parts contains structured index elements. When empty, Columns remains
	// the source of truth for legacy callers.
	Parts []IndexPart
	// Unique indicates whether this is a unique index
	Unique bool
	// NullsDistinct carries PostgreSQL UNIQUE INDEX NULLS [NOT] DISTINCT state.
	// Nil means the clause was not specified.
	NullsDistinct *bool
	// Type specifies the index type (BTREE, HASH, GIN, GIST, etc. for
	// PostgreSQL; "minmax", "set(N)", "bloom_filter(p)", "tokenbf_v1(...)"
	// etc. for ClickHouse data-skipping indexes) - database-specific.
	Type string
	// Comment is an optional index comment
	Comment string
	// Invisible asks for an index the optimizer does not use; see
	// [ptah.run/core/schemamodel.Index.Invisible].
	Invisible bool
	// IfNotExists indicates whether to use IF NOT EXISTS clause for idempotent migrations
	IfNotExists bool
	// ExplicitGuard distinguishes a requested guard from the default
	// declaration guard that MariaDB and ClickHouse omit.
	ExplicitGuard bool

	// PostgreSQL-specific features
	// Condition specifies a WHERE clause for partial indexes
	Condition string
	// Operator specifies the operator class (gin_trgm_ops, etc.)
	Operator string
	// IncludeColumns contains INCLUDE payload columns for PostgreSQL,
	// YugabyteDB, and Spanner PostgreSQL-dialect covering indexes.
	IncludeColumns []string
	// StorageParams contains index WITH options, including YDB full-text analyzers and PostgreSQL parameters rendered as
	// WITH (key='value'), for example pages_per_range for BRIN indexes.
	StorageParams map[string]string
	// Concurrently requests CREATE INDEX CONCURRENTLY, PostgreSQL's
	// non-locking index build. Set by planners only when the target
	// capability set includes capability.CreateIndexConcurrently and the
	// caller opted into concurrent builds (they cannot run inside a
	// transaction block). Ignored by non-PostgreSQL renderers.
	Concurrently bool
}

// CreateSequenceNode represents a CREATE SEQUENCE statement (PostgreSQL).
//
// A sequence is a standalone schema object, distinct from the implicit,
// table-owned sequences that back SERIAL / BIGSERIAL columns. Optional numeric
// options use pointers so an unset option is distinguishable from an explicit
// zero (which callers must never rely on for INCREMENT, since zero is invalid).
type CreateSequenceNode struct {
	// Name is the sequence name.
	Name string
	// Schema is an optional schema/namespace qualifier.
	Schema string
	// IfNotExists indicates whether to use IF NOT EXISTS.
	IfNotExists bool
	// AsType is the optional underlying integer type (e.g. "bigint").
	AsType string
	// Start is the optional START WITH value.
	Start *int64
	// Increment is the optional INCREMENT BY value (must be non-zero).
	Increment *int64
	// MinValue is the optional MINVALUE bound.
	MinValue *int64
	// MaxValue is the optional MAXVALUE bound.
	MaxValue *int64
	// Cache is the optional CACHE size.
	Cache *int64
	// CachePerSession renders Cache as PER SESSION CACHE on CockroachDB, so
	// each session caches the values; a Cache of 1 sets the node cache to 1
	// as well. False renders CACHE, which CockroachDB keeps per node. Other
	// targets render CACHE either way.
	CachePerSession bool
	// Cycle indicates whether the sequence uses CYCLE (default NO CYCLE).
	Cycle bool
	// OwnedBy is an optional "table.column" association (OWNED BY). Because a
	// sequence referenced by a column DEFAULT must be created before its table
	// while OWNED BY requires the table to already exist, planners typically
	// emit OWNED BY as a separate ALTER SEQUENCE after table creation rather
	// than inline here.
	OwnedBy string
	// Comment is an optional comment for the sequence.
	Comment string
}

// NewCreateSequence creates a new CREATE SEQUENCE node with the specified name.
func NewCreateSequence(name string) *CreateSequenceNode {
	return &CreateSequenceNode{Name: name}
}

// SetSchema sets the schema/namespace qualifier.
func (n *CreateSequenceNode) SetSchema(schema string) *CreateSequenceNode {
	n.Schema = schema
	return n
}

// SetIfNotExists marks the sequence to use IF NOT EXISTS.
func (n *CreateSequenceNode) SetIfNotExists() *CreateSequenceNode {
	n.IfNotExists = true
	return n
}

// SetAs sets the underlying integer type.
func (n *CreateSequenceNode) SetAs(asType string) *CreateSequenceNode {
	n.AsType = asType
	return n
}

// SetStart sets the START WITH value.
func (n *CreateSequenceNode) SetStart(start int64) *CreateSequenceNode {
	n.Start = &start
	return n
}

// SetIncrement sets the INCREMENT BY value.
func (n *CreateSequenceNode) SetIncrement(increment int64) *CreateSequenceNode {
	n.Increment = &increment
	return n
}

// SetMinValue sets the MINVALUE bound.
func (n *CreateSequenceNode) SetMinValue(minValue int64) *CreateSequenceNode {
	n.MinValue = &minValue
	return n
}

// SetMaxValue sets the MAXVALUE bound.
func (n *CreateSequenceNode) SetMaxValue(maxValue int64) *CreateSequenceNode {
	n.MaxValue = &maxValue
	return n
}

// SetCache sets the CACHE size.
func (n *CreateSequenceNode) SetCache(cache int64) *CreateSequenceNode {
	n.Cache = &cache
	return n
}

// SetCachePerSession sets whether the cache is kept per session; see
// [CreateSequenceNode.CachePerSession].
func (n *CreateSequenceNode) SetCachePerSession(perSession bool) *CreateSequenceNode {
	n.CachePerSession = perSession
	return n
}

// SetCycle sets whether the sequence uses CYCLE.
func (n *CreateSequenceNode) SetCycle(cycle bool) *CreateSequenceNode {
	n.Cycle = cycle
	return n
}

// SetOwnedBy sets the OWNED BY association ("table.column").
func (n *CreateSequenceNode) SetOwnedBy(ownedBy string) *CreateSequenceNode {
	n.OwnedBy = ownedBy
	return n
}

// SetComment sets a comment for the sequence.
func (n *CreateSequenceNode) SetComment(comment string) *CreateSequenceNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for CreateSequenceNode.
func (n *CreateSequenceNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterSequenceNode represents an ALTER SEQUENCE statement. PostgreSQL emits
// only the set (non-nil / non-empty) options, for a targeted change or a
// post-table OWNED BY association. The desired-YQL reader folds START and
// INCREMENT into a declared Serial column before planning; YDB rendering of
// this unresolved node is refused.
type AlterSequenceNode struct {
	// Name is the sequence name.
	Name string
	// Schema is an optional schema/namespace qualifier.
	Schema string
	// AsType changes the underlying integer type when non-empty.
	AsType string
	// Start changes the START WITH value when non-nil.
	Start *int64
	// KeepReachedStart leaves the counter where it is when it has reached
	// Start, in the direction the sequence counts. SQL Server spells a new
	// start RESTART WITH, which also makes it the next value, so its renderer
	// asks the server where the counter is and restarts the sequence only
	// forward. False renders the restart without the question. Other targets
	// change where a later restart begins and ignore the field.
	KeepReachedStart bool
	// Increment changes the INCREMENT BY value when non-nil.
	Increment *int64
	// MinValue changes the MINVALUE bound when non-nil.
	MinValue *int64
	// MaxValue changes the MAXVALUE bound when non-nil.
	MaxValue *int64
	// Cache changes the CACHE size when non-nil.
	Cache *int64
	// CachePerSession renders a set Cache as PER SESSION CACHE on CockroachDB,
	// which changes the cache each session keeps; a Cache of 1 sets the node
	// cache to 1 as well, since the node cache takes effect once the session
	// cache is 1. False renders CACHE, which changes the cache CockroachDB
	// keeps per node. Other targets render CACHE either way.
	CachePerSession bool
	// Cycle sets CYCLE / NO CYCLE when non-nil.
	Cycle *bool
	// OwnedBy sets the OWNED BY association when non-empty (use "NONE" to detach).
	OwnedBy string
	// Comment is an optional comment for the operation.
	Comment string
}

// NewAlterSequence creates a new ALTER SEQUENCE node with the specified name.
func NewAlterSequence(name string) *AlterSequenceNode {
	return &AlterSequenceNode{Name: name}
}

// SetSchema sets the schema/namespace qualifier.
func (n *AlterSequenceNode) SetSchema(schema string) *AlterSequenceNode {
	n.Schema = schema
	return n
}

// SetAs sets the underlying integer type.
func (n *AlterSequenceNode) SetAs(asType string) *AlterSequenceNode {
	n.AsType = asType
	return n
}

// SetStart sets the START WITH value.
func (n *AlterSequenceNode) SetStart(start int64) *AlterSequenceNode {
	n.Start = &start
	return n
}

// SetKeepReachedStart sets whether a counter that has reached Start stays where
// it is; see [AlterSequenceNode.KeepReachedStart].
func (n *AlterSequenceNode) SetKeepReachedStart(keep bool) *AlterSequenceNode {
	n.KeepReachedStart = keep
	return n
}

// SetIncrement sets the INCREMENT BY value.
func (n *AlterSequenceNode) SetIncrement(increment int64) *AlterSequenceNode {
	n.Increment = &increment
	return n
}

// SetMinValue sets the MINVALUE bound.
func (n *AlterSequenceNode) SetMinValue(minValue int64) *AlterSequenceNode {
	n.MinValue = &minValue
	return n
}

// SetMaxValue sets the MAXVALUE bound.
func (n *AlterSequenceNode) SetMaxValue(maxValue int64) *AlterSequenceNode {
	n.MaxValue = &maxValue
	return n
}

// SetCache sets the CACHE size.
func (n *AlterSequenceNode) SetCache(cache int64) *AlterSequenceNode {
	n.Cache = &cache
	return n
}

// SetCachePerSession sets whether a set cache is the one kept per session;
// see [AlterSequenceNode.CachePerSession].
func (n *AlterSequenceNode) SetCachePerSession(perSession bool) *AlterSequenceNode {
	n.CachePerSession = perSession
	return n
}

// SetCycle sets CYCLE / NO CYCLE.
func (n *AlterSequenceNode) SetCycle(cycle bool) *AlterSequenceNode {
	n.Cycle = &cycle
	return n
}

// SetOwnedBy sets the OWNED BY association ("table.column" or "NONE").
func (n *AlterSequenceNode) SetOwnedBy(ownedBy string) *AlterSequenceNode {
	n.OwnedBy = ownedBy
	return n
}

// SetComment sets a comment for the operation.
func (n *AlterSequenceNode) SetComment(comment string) *AlterSequenceNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for AlterSequenceNode.
func (n *AlterSequenceNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterSerialSequenceNode sets the start and the increment of the sequence
// behind a Serial column: YDB's ALTER SEQUENCE, which names that sequence by
// its absolute path and takes START, INCREMENT and RESTART only.
//
// It is a node of its own rather than an [AlterSequenceNode] because the
// sequence is not an object a declaration names. It belongs to the column,
// the server names it, and a renderer that has no such sequence refuses the
// node rather than reading it as a standalone sequence.
type AlterSerialSequenceNode struct {
	// Table is the table the column belongs to, as the plan names it.
	Table string
	// Column is the Serial column whose sequence this changes.
	Column string
	// Path is the sequence's absolute path, the database's own path
	// included, such as /local/app/orders/_serial_column_id.
	Path string
	// Start is the value the sequence starts at. It is always written.
	Start int64
	// Increment is the step between two values. It is always written.
	Increment int64
	// Restart moves the sequence's next value to Start. Without it the next
	// value stays where it is, whatever Start says.
	Restart bool
}

// Accept implements the Node interface for AlterSerialSequenceNode.
func (n *AlterSerialSequenceNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropSequenceNode represents a DROP SEQUENCE statement (PostgreSQL).
type DropSequenceNode struct {
	// Name is the sequence name to drop.
	Name string
	// Schema is an optional schema/namespace qualifier.
	Schema string
	// IfExists indicates whether to use IF EXISTS.
	IfExists bool
	// Cascade indicates whether to use CASCADE (removes dependent objects).
	Cascade bool
	// Comment is an optional comment for the drop operation.
	Comment string
}

// NewDropSequence creates a new DROP SEQUENCE node with the specified name.
func NewDropSequence(name string) *DropSequenceNode {
	return &DropSequenceNode{Name: name}
}

// SetSchema sets the schema/namespace qualifier.
func (n *DropSequenceNode) SetSchema(schema string) *DropSequenceNode {
	n.Schema = schema
	return n
}

// SetIfExists marks the drop to use IF EXISTS.
func (n *DropSequenceNode) SetIfExists() *DropSequenceNode {
	n.IfExists = true
	return n
}

// SetCascade marks the drop to use CASCADE.
func (n *DropSequenceNode) SetCascade() *DropSequenceNode {
	n.Cascade = true
	return n
}

// SetComment sets a comment for the DROP SEQUENCE operation.
func (n *DropSequenceNode) SetComment(comment string) *DropSequenceNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropSequenceNode.
func (n *DropSequenceNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// NewIndex creates a new index node with the specified name, table, and columns.
//
// Example:
//
//	index := NewIndex("idx_user_email", "users", "email")
//	index := NewIndex("idx_user_name_status", "users", "name", "status")
func NewIndex(name, table string, columns ...string) *IndexNode {
	return &IndexNode{
		Name:    name,
		Table:   table,
		Columns: slices.Clone(columns),
	}
}

// Accept implements the Node interface for IndexNode.
func (n *IndexNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// SetParts replaces the structured index parts and returns the index for chaining.
func (n *IndexNode) SetParts(parts []IndexPart) *IndexNode {
	n.Parts = slices.Clone(parts)
	return n
}

// EffectiveParts returns structured index parts, falling back to Columns for legacy callers.
func (n *IndexNode) EffectiveParts() []IndexPart {
	if len(n.Parts) > 0 {
		return slices.Clone(n.Parts)
	}
	parts := make([]IndexPart, 0, len(n.Columns))
	for _, column := range n.Columns {
		parts = append(parts, IndexPart{Name: column})
	}
	return parts
}

// SetUnique marks the index as unique and returns the index for chaining.
//
// Unique indexes enforce uniqueness constraints on the indexed columns.
//
// Example:
//
//	index.SetUnique()
func (n *IndexNode) SetUnique() *IndexNode {
	n.Unique = true
	return n
}

// SetIfNotExists marks the index to use IF NOT EXISTS clause and returns the index for chaining.
//
// This makes the CREATE INDEX statement idempotent, allowing it to be safely executed
// multiple times without failing if the index already exists.
//
// Example:
//
//	index.SetIfNotExists()
func (n *IndexNode) SetIfNotExists() *IndexNode {
	n.IfNotExists = true
	return n
}

// DropIndexNode represents a DROP INDEX statement.
//
// This node supports various DROP INDEX options including IF EXISTS,
// and dialect-specific features. Different databases have different
// syntax for dropping indexes (some require table name, others don't).
type DropIndexNode struct {
	// Name is the index identifier the statement names, and it is the only
	// place a schema qualifier can live when the statement names no table.
	//
	// A planned drop names the index bare and carries the namespace on Table,
	// which is where every renderer reads it from. A drop recovered from SQL
	// text may have no table to record: PostgreSQL and SQLite spell the
	// statement `DROP INDEX app.idx`, putting a schema on the index and naming
	// no table at all, where MySQL, MariaDB, SQL Server and CockroachDB name
	// the table and leave the index bare. Name therefore carries whatever
	// qualifier the source spelled on the index, and nothing more.
	//
	// Anything that has to answer "which schema is this index in" reads Table
	// first and falls back to Name, never the other way round: a bare Name is
	// unqualified and belongs to its table's schema, so reading it first would
	// place `DROP INDEX app.idx` inside every schema (stokaro/ptah#1296).
	Name string
	// Table is the qualified owning table. It is required for every planned
	// index drop even when the target SQL names the index by schema, and it is
	// empty for a drop parsed from a statement that names no table -- see Name.
	Table string
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Concurrently requests DROP INDEX CONCURRENTLY, PostgreSQL's non-blocking
	// index removal. Renderers emit the keyword only when the target's
	// capability set includes capability.DropIndexConcurrently; every other
	// dialect ignores the flag. PostgreSQL rejects CONCURRENTLY inside a
	// transaction block and rejects it for an index that backs a constraint, so
	// planners set it only for standalone index drops the caller routes into a
	// no_transaction migration.
	Concurrently bool
	// Cascade requests DROP INDEX ... CASCADE, which also drops the objects
	// that depend on the index. Only PostgreSQL's grammar has the clause;
	// every other renderer ignores the flag. RESTRICT, the opposite spelling,
	// is the default everywhere and is therefore not modeled: a node with
	// Cascade unset already means it.
	Cascade bool
	// EnforcesUniqueConstraint reports that the index being dropped is the one
	// a UNIQUE constraint of the same name enforces, so the statement removes a
	// uniqueness protection and not only an access path.
	//
	// It carries no SQL: on MySQL and MariaDB, the engines that reach it, a
	// unique key and its constraint are one catalog row and DROP INDEX is the
	// statement that removes it. It exists so risk classification can tell the
	// two apart, because the spelling cannot: dropping `uq_users_email` and
	// dropping `idx_users_email` are the same statement shape and a very
	// different change to the data's guarantees.
	EnforcesUniqueConstraint bool
	// Comment is an optional comment for the drop operation
	Comment string
}

// NewDropIndex creates a new DROP INDEX node with the specified index name.
//
// The node is created with IfExists=false by default. The table parameter
// is optional and may be required depending on the database dialect.
// Use the fluent API methods to configure options.
//
// Example:
//
//	dropIndex := NewDropIndex("idx_users_email")
//	dropIndex := NewDropIndex("idx_users_email").SetTable("users").SetIfExists()
func NewDropIndex(name string) *DropIndexNode {
	return &DropIndexNode{
		Name:     name,
		IfExists: false,
	}
}

// SetTable sets the table name for the DROP INDEX statement.
//
// Some databases (like MySQL) require the table name in DROP INDEX statements,
// while others (like PostgreSQL) do not.
//
// Example:
//
//	dropIndex.SetTable("users")
func (n *DropIndexNode) SetTable(table string) *DropIndexNode {
	n.Table = table
	return n
}

// SetIfExists sets the IF EXISTS option for the DROP INDEX statement.
//
// This makes the statement safe to execute even if the index doesn't exist.
//
// Example:
//
//	dropIndex.SetIfExists()
func (n *DropIndexNode) SetIfExists() *DropIndexNode {
	n.IfExists = true
	return n
}

// SetConcurrently requests DROP INDEX CONCURRENTLY for the statement.
//
// The keyword only reaches the SQL when the renderer's capability set has
// capability.DropIndexConcurrently. Callers must place the statement in a
// migration that runs outside a transaction.
//
// Example:
//
//	dropIndex.SetConcurrently()
func (n *DropIndexNode) SetConcurrently() *DropIndexNode {
	n.Concurrently = true
	return n
}

// SetCascade marks the drop to use CASCADE.
//
// The clause only reaches the SQL on PostgreSQL, whose DROP INDEX is the only
// one of Ptah's targets that has it.
//
// Example:
//
//	dropIndex.SetCascade()
func (n *DropIndexNode) SetCascade() *DropIndexNode {
	n.Cascade = true
	return n
}

// SetEnforcesUniqueConstraint records that this drop removes the index a
// UNIQUE constraint of the same name enforces. It changes no SQL; see
// [DropIndexNode.EnforcesUniqueConstraint].
func (n *DropIndexNode) SetEnforcesUniqueConstraint() *DropIndexNode {
	n.EnforcesUniqueConstraint = true
	return n
}

// SetComment sets a comment for the DROP INDEX operation.
//
// This comment can be used for documentation or warnings.
//
// Example:
//
//	dropIndex.SetComment("Remove unused index")
func (n *DropIndexNode) SetComment(comment string) *DropIndexNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropIndexNode.
func (n *DropIndexNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterIndexNode is PostgreSQL's `ALTER INDEX [IF EXISTS] name RENAME TO
// new_name`, or `ALTER INDEX name ATTACH PARTITION partition_index`.
//
// The statement names the index alone, as PostgreSQL finds it: in the schema
// Name spells, or in the default one when Name is bare. Renaming the index
// behind a UNIQUE, a primary key or an EXCLUDE constraint renames the
// constraint too. RENAME TO and ATTACH PARTITION are the actions the node
// carries; the parser refuses the others by name. Ptah plans neither, so the
// node comes from parsed SQL. The PostgreSQL renderer writes it; the other
// renderers refuse it.
type AlterIndexNode struct {
	// Name is the index the statement names, as the statement spells it,
	// schema-qualified or bare.
	Name string
	// IfExists makes the statement do nothing for an index that does not
	// exist.
	IfExists bool
	// NewName is the name the index takes. It is bare, because the index
	// stays in its schema.
	NewName string
	// AttachPartition is the index of a partition the statement attaches to
	// this index, as `ALTER INDEX name ATTACH PARTITION partition_index` spells
	// it, schema-qualified or bare. A statement sets it or NewName, never both.
	AttachPartition string
}

// Accept hands the visitor this node.
func (n *AlterIndexNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CommentNode represents SQL comments that can be included in generated scripts.
//
// Comments are useful for documenting generated SQL and providing context
// about the schema structure.
//
// A comment is one of two kinds, and the code that writes it says which. A
// descriptive comment restates the statements beside it, such as "Add/modify
// columns for table: users", and a plan may leave it out without losing
// anything. Every other comment reports something the statements cannot say:
// a change the plan skipped, a step a person has to take, or a declaration the
// target cannot hold. Such a comment is written in every statement style,
// because leaving it out would drop that report in silence.
type CommentNode struct {
	// Text is the comment content
	Text string
	// Descriptive marks a comment that only describes the statements around
	// it. The zero value is a comment that reports something, which is always
	// written.
	Descriptive bool
	// ExplainsNext marks a comment that explains the statement that follows
	// it in the plan, such as a caveat of the change that statement makes,
	// rather than reporting something else, such as a change the plan
	// skipped. The zero value is a comment that stands on its own.
	//
	// The flag changes no SQL: a plan renders the same text, and in the same
	// order, whichever value it holds. It decides where a comment goes in
	// output that writes a line naming each change above the change's
	// statement, as the Atlas-shaped plans of ptah-compat do: a comment with
	// ExplainsNext goes below that line, next to the statement it explains,
	// and any other comment stays above it.
	ExplainsNext bool
}

// NewComment creates a new comment node with the specified text. The comment
// reports something the statements beside it do not say and is always
// written; [NewDescriptiveComment] creates one a plan may leave out.
//
// Example:
//
//	comment := NewComment("User management tables")
func NewComment(text string) *CommentNode {
	return &CommentNode{Text: text}
}

// NewDescriptiveComment creates a comment that only describes the statements
// around it, such as which table the next statements change. A plan made with
// [ptah.run/core/planext.StatementStyleExact] leaves it out.
func NewDescriptiveComment(text string) *CommentNode {
	return &CommentNode{Text: text, Descriptive: true}
}

// Accept implements the Node interface for CommentNode.
func (n *CommentNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CommentedObject names the kind of object an [ObjectCommentNode] sets the
// comment of. Its value is the keyword COMMENT ON spells the kind with.
type CommentedObject string

// The kinds an [ObjectCommentNode] can name. A composite, a range and an enum
// type are all CommentedType: the statement does not tell them apart.
const (
	CommentedView             CommentedObject = "VIEW"
	CommentedSequence         CommentedObject = "SEQUENCE"
	CommentedDomain           CommentedObject = "DOMAIN"
	CommentedType             CommentedObject = "TYPE"
	CommentedExtension        CommentedObject = "EXTENSION"
	CommentedFunction         CommentedObject = "FUNCTION"
	CommentedProcedure        CommentedObject = "PROCEDURE"
	CommentedMaterializedView CommentedObject = "MATERIALIZED VIEW"
	CommentedTrigger          CommentedObject = "TRIGGER"
	CommentedPolicy           CommentedObject = "POLICY"
	// CommentedIndex is an index, which Table names the table of: on YDB an
	// index name is unique only within its table, and its comment is kept on
	// the table.
	CommentedIndex CommentedObject = "INDEX"
	// CommentedSchema is a schema, whose name is never qualified.
	CommentedSchema CommentedObject = "SCHEMA"
	// CommentedRole is a role, whose name is cluster-wide and never
	// qualified.
	CommentedRole CommentedObject = "ROLE"
)

// ObjectCommentNode sets or removes the comment of an existing view,
// sequence, domain, type, extension, function, procedure, materialized view,
// trigger, policy, index, schema or role.
//
// It is a statement rather than a field of the node that creates the object:
// a create node carries the comment the object is created with, and this node
// is what changes the comment of an object that already exists. A table's and
// a column's comment travel as [SetCommentOperation] instead, beside the other
// changes to the table.
//
// Renderers for the PostgreSQL family write `COMMENT ON <kind> <name> IS ...`
// where the target stores that kind's comment, and a named skip where it does
// not. Renderers for other dialects write a note that the statement is not
// supported, because none of them has one.
type ObjectCommentNode struct {
	// Object is the kind of object Name names.
	Object CommentedObject
	// Name is the object's name, schema-qualified where the object has a
	// schema. An extension's, a schema's and a role's name is never split on
	// a dot. A trigger's and a policy's name is scoped to Table and is never
	// qualified.
	Name string
	// Table is the table a trigger, a policy or an index belongs to, which
	// the statement names after ON. It is empty for every other kind.
	Table string
	// Arguments is the argument list that addresses a function or a
	// procedure, and nil for every other kind. Nil and an empty list are
	// different statements for a routine, for the reason
	// [DropFunctionNode.Parameters] gives: an empty list names the overload
	// that takes no arguments, and nil names the routine by its name alone.
	Arguments *string
	// Comment is what the comment should become. Empty removes it.
	Comment string
	// HasCurrent reports that the object holds a comment now, which a dialect
	// that sets a new comment and replaces one with different statements reads.
	HasCurrent bool
}

// NewObjectComment creates a node that sets the comment of the object of kind
// object named name. An empty comment removes the comment.
func NewObjectComment(object CommentedObject, name, comment string) *ObjectCommentNode {
	return &ObjectCommentNode{Object: object, Name: name, Comment: comment}
}

// SetTable sets the table a trigger, a policy or an index belongs to and returns the
// node for chaining.
func (n *ObjectCommentNode) SetTable(table string) *ObjectCommentNode {
	n.Table = table
	return n
}

// SetArguments sets the argument list that addresses a function or a
// procedure and returns the node for chaining. See [ObjectCommentNode.Arguments]
// for why an empty list is not the same as none.
func (n *ObjectCommentNode) SetArguments(arguments string) *ObjectCommentNode {
	n.Arguments = &arguments
	return n
}

// SetHasCurrent records that the object holds a comment now and returns the node
// for chaining. See [ObjectCommentNode.HasCurrent].
func (n *ObjectCommentNode) SetHasCurrent(hasCurrent bool) *ObjectCommentNode {
	n.HasCurrent = hasCurrent
	return n
}

// Accept implements the Node interface for ObjectCommentNode.
func (n *ObjectCommentNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropTableNode represents a DROP TABLE statement.
//
// This node supports various DROP TABLE options including IF EXISTS,
// CASCADE/RESTRICT, and dialect-specific features.
type DropTableNode struct {
	// Name is the name of the table to drop
	Name string
	// Names contains all tables to drop. Name is kept as the first table for compatibility.
	Names []string
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Cascade indicates whether to use CASCADE option (PostgreSQL)
	Cascade bool
	// Comment is an optional comment for the drop operation
	Comment string
}

// NewDropTable creates a new DROP TABLE node with the specified table name.
//
// The node is created with IfExists=false and Cascade=false by default.
// Use the fluent API methods to configure these options.
//
// Example:
//
//	dropTable := NewDropTable("users").SetIfExists().SetCascade()
func NewDropTable(name string) *DropTableNode {
	return &DropTableNode{
		Name:     name,
		Names:    []string{name},
		IfExists: false,
		Cascade:  false,
	}
}

// SetNames sets the table names to drop and keeps Name aligned with the first table.
func (n *DropTableNode) SetNames(names []string) *DropTableNode {
	n.Names = slices.Clone(names)
	if len(names) == 0 {
		n.Name = ""
		return n
	}
	n.Name = names[0]
	return n
}

// TableNames returns every table targeted by the DROP TABLE statement.
func (n *DropTableNode) TableNames() []string {
	if len(n.Names) > 0 {
		return slices.Clone(n.Names)
	}
	if n.Name == "" {
		return nil
	}
	return []string{n.Name}
}

// SetIfExists sets the IF EXISTS option for the DROP TABLE statement.
//
// This makes the statement safe to execute even if the table doesn't exist.
func (n *DropTableNode) SetIfExists() *DropTableNode {
	n.IfExists = true
	return n
}

// SetCascade sets the CASCADE option for the DROP TABLE statement.
//
// This is primarily used in PostgreSQL to automatically drop dependent objects.
func (n *DropTableNode) SetCascade() *DropTableNode {
	n.Cascade = true
	return n
}

// SetComment sets a comment for the DROP TABLE operation.
//
// This comment can be used for documentation or warnings.
func (n *DropTableNode) SetComment(comment string) *DropTableNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropTableNode.
func (n *DropTableNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateTypeNode represents a CREATE TYPE statement for an enum, in TypeDef, or
// for a SQL Server alias or table type, in Defined.
//
// Domains, composite types and range types belong to their feature owners, whose
// operations render their own statements.
type CreateTypeNode struct {
	// Defined holds an alias or table type instead of an enum definition.
	Defined *schemaext.SQLServerType `json:",omitempty"`
	// Name is the name of the type to create
	Name string
	// TypeDef contains the type definition, an enum's.
	TypeDef TypeDefinition
	// Comment is an optional comment for the type creation
	Comment string
}

// NewCreateType creates a new CREATE TYPE node with the specified name and type definition.
//
// Example:
//
//	createType := NewCreateType("status", NewEnumTypeDef("active", "inactive"))
func NewCreateType(name string, typeDef TypeDefinition) *CreateTypeNode {
	return &CreateTypeNode{
		Name:    name,
		TypeDef: typeDef,
	}
}

// SetComment sets a comment for the CREATE TYPE operation.
//
// Example:
//
//	createType.SetComment("User status enumeration")
func (n *CreateTypeNode) SetComment(comment string) *CreateTypeNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for CreateTypeNode.
func (n *CreateTypeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterTypeNode represents an ALTER TYPE statement with one or more operations.
//
// This node can contain multiple operations like adding enum values, renaming values,
// or modifying type properties. Each operation is represented by a specific
// TypeOperation implementation.
type AlterTypeNode struct {
	// Name is the name of the type to alter
	Name string
	// Operations contains the list of operations to perform on the type
	Operations []TypeOperation
}

// NewAlterType creates a new ALTER TYPE node with the specified type name.
//
// Example:
//
//	alterType := NewAlterType("status")
func NewAlterType(name string) *AlterTypeNode {
	return &AlterTypeNode{
		Name:       name,
		Operations: make([]TypeOperation, 0),
	}
}

// AddOperation adds a type operation and returns the alter type node for chaining.
//
// Example:
//
//	alterType.AddOperation(NewAddEnumValueOperation("pending"))
func (n *AlterTypeNode) AddOperation(operation TypeOperation) *AlterTypeNode {
	n.Operations = append(n.Operations, operation)
	return n
}

// Accept implements the Node interface for AlterTypeNode.
func (n *AlterTypeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropTypeNode represents a DROP TYPE statement (PostgreSQL-specific).
//
// This node is used to drop custom types, particularly enum types in PostgreSQL.
// Other databases may not support this operation or handle it differently.
type DropTypeNode struct {
	// Name is the name of the type to drop
	Name string
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Cascade indicates whether to use CASCADE option
	Cascade bool
	// Comment is an optional comment for the drop operation
	Comment string
}

// NewDropType creates a new DROP TYPE node with the specified type name.
//
// The node is created with IfExists=false and Cascade=false by default.
// Use the fluent API methods to configure these options.
//
// Example:
//
//	dropType := NewDropType("status_enum").SetIfExists().SetCascade()
func NewDropType(name string) *DropTypeNode {
	return &DropTypeNode{
		Name:     name,
		IfExists: false,
		Cascade:  false,
	}
}

// SetIfExists sets the IF EXISTS option for the DROP TYPE statement.
//
// This makes the statement safe to execute even if the type doesn't exist.
func (n *DropTypeNode) SetIfExists() *DropTypeNode {
	n.IfExists = true
	return n
}

// SetCascade sets the CASCADE option for the DROP TYPE statement.
//
// This automatically drops dependent objects that use this type.
func (n *DropTypeNode) SetCascade() *DropTypeNode {
	n.Cascade = true
	return n
}

// SetComment sets a comment for the DROP TYPE operation.
//
// This comment can be used for documentation or warnings.
func (n *DropTypeNode) SetComment(comment string) *DropTypeNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropTypeNode.
func (n *DropTypeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateViewNode represents a CREATE VIEW statement.
type CreateViewNode struct {
	// Name is the view name, written as an identifier and quoted by the
	// renderer.
	Name string
	// Body is the view's SELECT statement. Ptah does not parse or rewrite it:
	// it reaches the target as written, so it has to be valid there.
	Body string
	// Replace asks for replace-if-exists semantics. Each renderer reaches them
	// the way its target spells them, so the SQL differs while the outcome
	// does not.
	Replace bool
	// IfNotExists is the IF NOT EXISTS of a CREATE VIEW the parser read: the
	// server skips the statement when an object already holds the name. A
	// plan creates a view only where it knows none exists, so the built-in
	// renderers write no such guard and refuse a node that sets it, rather
	// than write a statement without it.
	IfNotExists bool
	// WithCheck asks for the WITH CHECK OPTION clause. A target without the
	// clause refuses the node rather than rendering a view that silently does
	// not check.
	//
	// Without LocalCheck the clause is written as WITH CHECK OPTION, which
	// PostgreSQL, MySQL and MariaDB read as WITH CASCADED CHECK OPTION: a row
	// written through the view is checked against the conditions of the views
	// it reads too.
	WithCheck bool
	// LocalCheck narrows WithCheck to WITH LOCAL CHECK OPTION, which checks a
	// row against this view's own condition alone. It means nothing without
	// WithCheck. A target with no LOCAL level refuses the node rather than
	// rendering the stricter CASCADED check.
	//
	// A node built from a model takes it from
	// [ptah.run/core/schemamodel.View.LocalCheck].
	LocalCheck bool
	// Security is the SQL SECURITY mode a view declares. Renderers refuse
	// modes they cannot preserve.
	Security string
	// Definer is the account a MySQL or MariaDB view runs as under SQL
	// SECURITY DEFINER, spelled user@host as the catalog's DEFINER column
	// spells it. The MySQL-family renderer writes it as a DEFINER clause, so
	// the statement keeps that definer or fails: naming another account than
	// the one that runs it needs a privilege. Every other renderer refuses a
	// view that carries one. Empty writes no clause, and the account that runs
	// the statement becomes the definer.
	Definer string
	// Comment is the view's own comment. A target with the capability
	// view_comments stores it with COMMENT ON VIEW after the CREATE. Another
	// target of the PostgreSQL family writes a note that it was skipped, and the
	// other engines write it as a SQL comment above the statement.
	Comment string
	// Attributes carries the view's own WITH clause on the targets that have
	// one -- SQL Server's SCHEMABINDING and VIEW_METADATA. It is separate from
	// WithCheck, which is a clause that follows the body rather than one that
	// precedes it (stokaro/ptah#2125).
	Attributes []string
	// Options is the view's options as PostgreSQL holds them in
	// pg_class.reloptions, each `name=value`, such as security_invoker=true or
	// security_barrier=true. The check option is not one of them: it is
	// WithCheck. Only the PostgreSQL renderer writes them, as WITH (...) before
	// AS, on a target with [ptah.run/core/platform/capability.ViewOptions];
	// every other target refuses a view that carries any.
	//
	// CREATE OR REPLACE VIEW replaces the options the view holds with the ones
	// it states, so a replace that states none clears them.
	Options []string
	// Owner is the role the view is given to after it is created, as the
	// server stores the role's name; empty leaves the view with the role that
	// runs the statement, or, for a replace, with the owner it has. Only a
	// renderer whose target manages the owner of a view writes it, as an
	// ALTER VIEW ... OWNER TO after the CREATE and its comment; every other
	// target refuses a view that carries one.
	Owner string
	// OwnerRestored reports that Owner is not a declared owner but the role
	// that owned the view before the plan dropped it, given back so the view
	// the plan creates again keeps the owner it had. A safety assessment reads
	// it to tell a restored owner from a change of owner; the statement the
	// renderer writes is the same.
	OwnerRestored bool
	// Facets carries settings interpreted by the selected feature owner, such
	// as whose rights a ClickHouse view runs with. A renderer that does not
	// interpret an active kind refuses the node.
	Facets schemaext.Facets
}

// NewCreateView starts a CREATE VIEW for a named view.
//
// The body is set separately, through [CreateViewNode.SetBody], because a view
// without one is a node under construction rather than an error: the parser
// fills the name from the statement's head and the body from its tail.
func NewCreateView(name string) *CreateViewNode {
	return &CreateViewNode{Name: name}
}

// SetBody sets the view's SELECT statement and returns the node for chaining.
func (n *CreateViewNode) SetBody(body string) *CreateViewNode {
	n.Body = body
	return n
}

// SetReplace asks for replace-if-exists semantics and returns the node for
// chaining.
func (n *CreateViewNode) SetReplace() *CreateViewNode {
	n.Replace = true
	return n
}

// SetWithCheck sets whether the WITH CHECK OPTION clause is rendered and
// returns the node for chaining.
func (n *CreateViewNode) SetWithCheck(withCheck bool) *CreateViewNode {
	n.WithCheck = withCheck
	return n
}

// SetComment sets an optional comment and returns the node for chaining.
func (n *CreateViewNode) SetComment(comment string) *CreateViewNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for CreateViewNode.
func (n *CreateViewNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropViewNode represents a DROP VIEW statement.
type DropViewNode struct {
	Name     string
	IfExists bool
	Cascade  bool
	Comment  string
}

// NewDropView starts a DROP VIEW for a named view. IF EXISTS and CASCADE are
// added through the setters, because a target that does not accept them takes
// the node without.
func NewDropView(name string) *DropViewNode {
	return &DropViewNode{Name: name}
}

func (n *DropViewNode) SetIfExists() *DropViewNode {
	n.IfExists = true
	return n
}

func (n *DropViewNode) SetCascade() *DropViewNode {
	n.Cascade = true
	return n
}

func (n *DropViewNode) SetComment(comment string) *DropViewNode {
	n.Comment = comment
	return n
}

func (n *DropViewNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateMaterializedViewNode represents a CREATE MATERIALIZED VIEW statement.
// A materialized view node carries no refresh strategy: refreshing is an
// operation, not schema state (stokaro/ptah#1625). [RefreshMaterializedViewNode]
// is the operation, and nothing in schema reconciliation produces one.
type CreateMaterializedViewNode struct {
	// WithNoData asks a migration to defer population until the first refresh.
	WithNoData bool

	// SwapIndexes is non-nil when PostgreSQL should build a replacement
	// alongside the live view. Build these indexes before the atomic swap.
	SwapIndexes []*IndexNode

	// Facets carries settings interpreted by the selected feature owner, such
	// as a ClickHouse refresh schedule the CREATE statement states inline.
	Facets schemaext.Facets
	Name   string
	// IfNotExists records CREATE MATERIALIZED VIEW IF NOT EXISTS, which the
	// server skips when the name is in use. The built-in renderer refuses the guard.
	IfNotExists bool
	Body        string
	Comment     string
	// Options is the materialized view's storage parameters as PostgreSQL
	// holds them in pg_class.reloptions, each `name=value`, such as
	// fillfactor=70. Only the PostgreSQL renderer writes them, as WITH (...)
	// before AS, on a target with
	// [ptah.run/core/platform/capability.MaterializedViewOptions]; every other
	// target refuses a materialized view that carries any.
	Options []string
	// Owner is the role the materialized view is given to after it is
	// created, on the terms of [CreateViewNode.Owner].
	Owner string
	// OwnerRestored reports that Owner is the role that owned the
	// materialized view before the plan dropped it, on the terms of
	// [CreateViewNode.OwnerRestored].
	OwnerRestored bool
}

// NewCreateMaterializedView starts a CREATE MATERIALIZED VIEW for a named view.
//
// It is a separate node from [CreateViewNode] rather than a flag on it: a
// materialized view stores its rows, so it carries facts a view does not, such
// as WITH NO DATA, storage parameters and the indexes a swap builds first.
func NewCreateMaterializedView(name string) *CreateMaterializedViewNode {
	return &CreateMaterializedViewNode{Name: name}
}

func (n *CreateMaterializedViewNode) SetBody(body string) *CreateMaterializedViewNode {
	n.Body = body
	return n
}

func (n *CreateMaterializedViewNode) SetComment(comment string) *CreateMaterializedViewNode {
	n.Comment = comment
	return n
}

func (n *CreateMaterializedViewNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropMaterializedViewNode represents a DROP MATERIALIZED VIEW statement.
type DropMaterializedViewNode struct {
	Name     string
	IfExists bool
	Cascade  bool
	Comment  string
}

// NewDropMaterializedView starts a DROP MATERIALIZED VIEW for a named view.
func NewDropMaterializedView(name string) *DropMaterializedViewNode {
	return &DropMaterializedViewNode{Name: name}
}

func (n *DropMaterializedViewNode) SetIfExists() *DropMaterializedViewNode {
	n.IfExists = true
	return n
}

func (n *DropMaterializedViewNode) SetCascade() *DropMaterializedViewNode {
	n.Cascade = true
	return n
}

func (n *DropMaterializedViewNode) SetComment(comment string) *DropMaterializedViewNode {
	n.Comment = comment
	return n
}

func (n *DropMaterializedViewNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// RefreshMaterializedViewNode represents a REFRESH MATERIALIZED VIEW statement.
type RefreshMaterializedViewNode struct {
	Name         string
	Concurrently bool
	Comment      string
}

// NewRefreshMaterializedView starts a REFRESH MATERIALIZED VIEW for a named
// view.
//
// Refreshing is not a schema change, and no planner produces this node. It is for
// a caller that refreshes a view itself. CONCURRENTLY is a setter rather than a parameter because it needs a
// unique index on the view, which the node cannot check.
func NewRefreshMaterializedView(name string) *RefreshMaterializedViewNode {
	return &RefreshMaterializedViewNode{Name: name}
}

func (n *RefreshMaterializedViewNode) SetConcurrently() *RefreshMaterializedViewNode {
	n.Concurrently = true
	return n
}

func (n *RefreshMaterializedViewNode) SetComment(comment string) *RefreshMaterializedViewNode {
	n.Comment = comment
	return n
}

func (n *RefreshMaterializedViewNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterViewOptionsNode changes the PostgreSQL options a view or a materialized
// view holds, in place: ALTER [MATERIALIZED] VIEW name SET (...) for the
// options it sets and RESET (...) for the ones it removes. The view keeps its
// definition, its dependents and its privileges, and a materialized view keeps
// its rows, which is why an option change alone is not written as a
// replacement.
//
// Only the PostgreSQL renderer writes it, on a target with
// [ptah.run/core/platform/capability.ViewOptions] or, for a materialized
// view, [ptah.run/core/platform/capability.MaterializedViewOptions]; every
// other target refuses it.
type AlterViewOptionsNode struct {
	// Name is the view's name, written as an identifier and quoted by the
	// renderer.
	Name string
	// Materialized reports that the object is a materialized view.
	Materialized bool
	// Set is each option the statement sets, `name=value`.
	Set []string
	// Reset is the name of each option the statement removes.
	Reset []string
}

// NewAlterViewOptions starts an option change for a named view, or a
// materialized view when materialized is true. The options to set and remove
// are given through [AlterViewOptionsNode.SetOptions] and
// [AlterViewOptionsNode.ResetOptions].
func NewAlterViewOptions(name string, materialized bool) *AlterViewOptionsNode {
	return &AlterViewOptionsNode{Name: name, Materialized: materialized}
}

// SetOptions sets the options the statement sets, each `name=value`, and
// returns the node for chaining.
func (n *AlterViewOptionsNode) SetOptions(options []string) *AlterViewOptionsNode {
	n.Set = slices.Clone(options)
	return n
}

// ResetOptions sets the names of the options the statement removes and
// returns the node for chaining.
func (n *AlterViewOptionsNode) ResetOptions(names []string) *AlterViewOptionsNode {
	n.Reset = slices.Clone(names)
	return n
}

// Accept implements the Node interface for AlterViewOptionsNode.
func (n *AlterViewOptionsNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterOwnerNode gives an existing object to a role:
// ALTER <kind> <name> OWNER TO <role>. The object keeps its definition, its
// rows and the privileges granted on it; the new owner holds the privileges an
// owner has, and the role that owned it before keeps none of them.
//
// Kind is one of the kinds a target's descriptor lists among its managed owner
// kinds ([ptah.run/core/platform/descriptor.StatementForms.ManagedOwners]):
// VIEW or MATERIALIZED VIEW. Only a renderer whose target manages the kind
// writes it; every other target refuses it. A FUNCTION or a PROCEDURE, whose
// owner no target manages, is written only with Restored set.
type AlterOwnerNode struct {
	// Kind is the kind of object, spelled as ALTER spells it.
	Kind string
	// Name is the object's name, possibly qualified by its schema, written as
	// an identifier and quoted by the renderer.
	Name string
	// Arguments is a routine's argument list, which tells its overloads
	// apart, written as it stands. Empty for a routine that takes no input,
	// and for every other kind.
	Arguments string
	// Restored reports that Owner is the role that owned the object before
	// the plan dropped it, on the terms of [CreateViewNode.OwnerRestored].
	Restored bool
	// Owner is the role the object is given to, as the server stores the
	// role's name, quoted by the renderer.
	Owner string
}

// NewAlterOwner gives the object of kind named name to owner.
func NewAlterOwner(kind, name, owner string) *AlterOwnerNode {
	return &AlterOwnerNode{Kind: kind, Name: name, Owner: owner}
}

// Accept implements the Node interface for AlterOwnerNode.
func (n *AlterOwnerNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateTriggerNode represents a CREATE TRIGGER statement.
type CreateTriggerNode struct {
	// Name is the trigger name.
	Name string
	// Table is the table the trigger fires on.
	Table string
	// Timing is the firing clause: BEFORE or AFTER, and INSTEAD OF where the
	// target has it. A timing the target does not have is refused rather than
	// swapped for one that fires at a different moment.
	Timing string
	// Event names the triggering statement or statements, such as INSERT or
	// UPDATE. Several are joined by OR, and an UPDATE may name its columns:
	// `INSERT OR UPDATE OF a, b`. A target that fires a trigger on one
	// statement only refuses a list rather than keeping one of its members.
	Event string
	// ForEach is the trigger level: ROW or STATEMENT. Empty means ROW, the
	// value [NewCreateTrigger] starts from. A target with row-level triggers
	// only refuses STATEMENT rather than downgrading it: a trigger that fires
	// once per row instead of once per statement is a different program.
	ForEach string
	// Body is the trigger code, in whatever language the target runs triggers
	// in. Where the target keeps that code in a routine of its own rather than
	// inside the trigger, the renderer emits the routine from Body as well --
	// unless ExternalFunction says the routine already exists.
	Body string
	// FunctionName is the function the trigger executes, on a target that
	// needs one. Leave it empty to have the renderer derive a name
	// deterministically from Table and Name; see ExternalFunction for
	// referencing a function that already exists.
	FunctionName string
	// Keep the argument list behind a pointer so CreateTriggerNode remains
	// comparable for callers of the public AST package.
	functionArguments *[]string
	// ExternalFunction reports that FunctionName refers to a function that
	// already exists rather than one rendered from Body. PostgreSQL keeps
	// trigger code in a function, so renderers normally emit that function
	// alongside the trigger; when this is set they must not, because
	// redefining a function they were only asked to reference would discard
	// its body.
	ExternalFunction bool
	// Replace asks for replace-if-exists semantics. Each renderer reaches them
	// the way its target allows, and a target that has no way to reach them
	// refuses rather than emitting a plain CREATE that would fail against the
	// trigger already there.
	Replace bool
	// IfNotExists reports an IF NOT EXISTS guard the statement was written
	// with, which the server skips the statement under where a trigger of the
	// name is in place. The built-in renderer refuses the guard.
	IfNotExists bool
	// When is the condition of a WHEN clause, without its parentheses. Empty
	// means the trigger fires unconditionally. A target without the clause
	// refuses a condition rather than firing the trigger on every row.
	When string
	// OldTable and NewTable name the transition tables of a REFERENCING
	// clause, where the target has them. Empty means the trigger declares
	// none. A target without transition tables refuses them.
	OldTable string
	NewTable string
	// OldAlias and NewAlias are the names a row trigger's body and WHEN
	// condition give the old and the new row, written REFERENCING OLD AS o
	// NEW AS n on Oracle. Empty means the default name, OLD or NEW. A target
	// without row aliases refuses them.
	OldAlias string
	NewAlias string
	// Disabled creates the trigger disabled, so that it does not fire until it
	// is enabled: Oracle writes DISABLE in the CREATE TRIGGER. A target that
	// keeps no trigger status refuses it.
	Disabled bool
	// StatusOnly asks for the status of a trigger that is in place, and
	// nothing else, to be set to the one Disabled states: Oracle writes ALTER
	// TRIGGER name ENABLE or DISABLE. A target that keeps no trigger status
	// refuses it.
	StatusOnly bool
	// Follows names the trigger of the same table, timing and event this one
	// runs after, written FOLLOWS on a target that orders such triggers.
	// Empty writes no order clause.
	Follows string
	// Precedes names the trigger of the same table, timing and event this one
	// runs before, written PRECEDES where Follows is empty, on a target that
	// orders such triggers. Empty writes no order clause.
	Precedes string
	// SQLMode is the sql_mode the trigger is created under and runs with,
	// on a target that keeps one with the trigger, as MySQL and MariaDB do.
	// Nil creates it under the session's mode.
	SQLMode *string
	// Comment is the trigger's own comment. A target with the capability
	// trigger_comments stores it with COMMENT ON TRIGGER after the CREATE.
	// Another target of the PostgreSQL family writes a note that it was skipped,
	// and the other engines write it as a SQL comment above the statement.
	Comment string
}

// NewCreateTrigger starts a CREATE TRIGGER on a named table.
//
// ForEach starts at ROW rather than empty; [CreateTriggerNode.SetForEach]
// changes it, and a target that renders no other value says so. Everything a
// trigger still needs -- the timing, the events, the body or the function it
// calls -- is set through the other setters, which is why the constructor takes
// only the two names a trigger cannot exist without.
func NewCreateTrigger(name, table string) *CreateTriggerNode {
	return &CreateTriggerNode{Name: name, Table: table, ForEach: "ROW"}
}

// SetTiming sets the firing clause (BEFORE, AFTER, INSTEAD OF) and returns the
// node for chaining.
func (n *CreateTriggerNode) SetTiming(timing string) *CreateTriggerNode {
	n.Timing = timing
	return n
}

// SetEvent sets the triggering statement, such as INSERT or UPDATE, and
// returns the node for chaining.
func (n *CreateTriggerNode) SetEvent(event string) *CreateTriggerNode {
	n.Event = event
	return n
}

// SetForEach sets the trigger level, ROW or STATEMENT, and returns the node
// for chaining.
func (n *CreateTriggerNode) SetForEach(forEach string) *CreateTriggerNode {
	n.ForEach = forEach
	return n
}

// SetWhen sets the condition of the WHEN clause, without its parentheses, and
// returns the node for chaining.
func (n *CreateTriggerNode) SetWhen(condition string) *CreateTriggerNode {
	n.When = condition
	return n
}

// SetFollows names the trigger this one runs after and returns the node for
// chaining. An empty name writes no order clause.
func (n *CreateTriggerNode) SetFollows(trigger string) *CreateTriggerNode {
	n.Follows = trigger
	return n
}

// SetPrecedes names the trigger this one runs before and returns the node for
// chaining. It is written only where [CreateTriggerNode.Follows] is empty.
func (n *CreateTriggerNode) SetPrecedes(trigger string) *CreateTriggerNode {
	n.Precedes = trigger
	return n
}

// SetSQLMode sets the sql_mode the trigger is created under and returns the
// node for chaining. Nil creates it under the session's mode.
func (n *CreateTriggerNode) SetSQLMode(sqlMode *string) *CreateTriggerNode {
	n.SQLMode = sqlMode
	return n
}

// SetReferencing names the transition tables of the REFERENCING clause; either
// may be empty. It returns the node for chaining.
func (n *CreateTriggerNode) SetReferencing(oldTable, newTable string) *CreateTriggerNode {
	n.OldTable = oldTable
	n.NewTable = newTable
	return n
}

// SetRowAliases names the old and the new row the REFERENCING clause gives a
// row trigger; either may be empty, which keeps the default name. It returns
// the node for chaining.
func (n *CreateTriggerNode) SetRowAliases(oldAlias, newAlias string) *CreateTriggerNode {
	n.OldAlias = oldAlias
	n.NewAlias = newAlias
	return n
}

// SetDisabled sets whether the trigger is created disabled and returns the
// node for chaining.
func (n *CreateTriggerNode) SetDisabled(disabled bool) *CreateTriggerNode {
	n.Disabled = disabled
	return n
}

// SetStatusOnly asks for the status Disabled states to be set on the trigger
// in place, and nothing else, and returns the node for chaining.
func (n *CreateTriggerNode) SetStatusOnly() *CreateTriggerNode {
	n.StatusOnly = true
	return n
}

// StatesRowAliasesOrStatus reports whether the node names a row alias, asks
// for a disabled trigger, or asks only for a status change: what a target
// without Oracle's trigger status and REFERENCING row aliases refuses.
func (n *CreateTriggerNode) StatesRowAliasesOrStatus() bool {
	return n.OldAlias != "" || n.NewAlias != "" || n.Disabled || n.StatusOnly
}

// SetBody sets the trigger code and returns the node for chaining.
func (n *CreateTriggerNode) SetBody(body string) *CreateTriggerNode {
	n.Body = body
	return n
}

// SetFunctionName names the function the trigger executes and returns the node
// for chaining.
func (n *CreateTriggerNode) SetFunctionName(functionName string) *CreateTriggerNode {
	n.FunctionName = functionName
	return n
}

// FunctionArguments returns a copy of the text values passed to the trigger
// function. PostgreSQL stores these separately from function parameters.
func (n *CreateTriggerNode) FunctionArguments() []string {
	if n.functionArguments == nil {
		return nil
	}
	return slices.Clone(*n.functionArguments)
}

// SetFunctionArguments copies the values passed by the trigger to its
// function and returns the node for chaining.
func (n *CreateTriggerNode) SetFunctionArguments(arguments []string) *CreateTriggerNode {
	if len(arguments) == 0 {
		n.functionArguments = nil
		return n
	}
	values := slices.Clone(arguments)
	n.functionArguments = &values
	return n
}

// SetExternalFunction marks FunctionName as an already-existing function that
// the renderer must reference without defining.
func (n *CreateTriggerNode) SetExternalFunction() *CreateTriggerNode {
	n.ExternalFunction = true
	return n
}

// SetReplace asks for replace-if-exists semantics and returns the node for
// chaining.
func (n *CreateTriggerNode) SetReplace() *CreateTriggerNode {
	n.Replace = true
	return n
}

// SetComment sets an optional comment and returns the node for chaining.
func (n *CreateTriggerNode) SetComment(comment string) *CreateTriggerNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for CreateTriggerNode.
func (n *CreateTriggerNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropTriggerNode represents a DROP TRIGGER statement.
type DropTriggerNode struct {
	Name         string
	Table        string
	FunctionName string
	// ExternalFunction reports that the trigger runs a function declared
	// separately rather than one generated for it. PostgreSQL renderers drop a
	// trigger's generated function with the trigger; when this is set they drop
	// no function, because a function the schema declares on its own may run
	// other triggers and is removed, if at all, as a function of its own.
	ExternalFunction bool
	IfExists         bool
	Cascade          bool
	Comment          string
}

// NewDropTrigger starts a DROP TRIGGER on a named table. The table travels with
// the trigger because PostgreSQL requires it in the statement -- a trigger name
// is unique to its table, not to the schema.
func NewDropTrigger(name, table string) *DropTriggerNode {
	return &DropTriggerNode{Name: name, Table: table}
}

func (n *DropTriggerNode) SetIfExists() *DropTriggerNode {
	n.IfExists = true
	return n
}

func (n *DropTriggerNode) SetCascade() *DropTriggerNode {
	n.Cascade = true
	return n
}

func (n *DropTriggerNode) SetFunctionName(functionName string) *DropTriggerNode {
	n.FunctionName = functionName
	return n
}

// SetExternalFunction marks the trigger as running a function declared
// separately, so the drop leaves that function in place. See
// [DropTriggerNode.ExternalFunction].
func (n *DropTriggerNode) SetExternalFunction() *DropTriggerNode {
	n.ExternalFunction = true
	return n
}

func (n *DropTriggerNode) SetComment(comment string) *DropTriggerNode {
	n.Comment = comment
	return n
}

func (n *DropTriggerNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateFunctionNode represents a CREATE FUNCTION statement for PostgreSQL custom functions.
//
// This node contains the complete definition of a PostgreSQL function including
// parameters, return type, language, security attributes, and function body.
// It supports various PostgreSQL function attributes like SECURITY DEFINER,
// STABLE, IMMUTABLE, etc.
type CreateFunctionNode struct {
	// Facets carries settings interpreted by the selected feature owner, such
	// as the principal a SQL Server routine runs as.
	Facets schemaext.Facets
	// Name is the name of the function to create
	Name string
	// Kind separates a function from a procedure. Empty means function.
	//
	// It is a field rather than a node of its own because the two are one
	// catalog object differing in one property, and a second node would widen
	// [Visitor] for every dialect that already answers this one
	// (stokaro/ptah#1722).
	Kind string
	// Parameters contains the function parameter definitions (e.g., "tenant_id_param TEXT")
	Parameters string
	// Returns specifies the return type (e.g., "VOID", "TEXT", "INTEGER")
	Returns string
	// Language specifies the function language (e.g., "plpgsql", "sql")
	Language string
	// Body contains the function implementation code
	Body string
	// BodyKind specifies how Body should be rendered.
	BodyKind FunctionBodyKind
	// RoutineBody is the body as the routine grammar of the dialect read it,
	// and nil where no routine grammar read the statement. Rendering still
	// uses Body and BodyKind.
	RoutineBody *RoutineBody
	// Security specifies security attributes (e.g., "DEFINER", "INVOKER")
	Security string
	// Volatility specifies function volatility (e.g., "STABLE", "IMMUTABLE", "VOLATILE")
	Volatility string
	// DataAccess is the SQL data access the routine states where its
	// volatility does not imply it, such as MODIFIES SQL DATA. Empty means the
	// one the renderer writes for the volatility.
	DataAccess string
	// SQLMode is the sql_mode the routine is created under and runs with, on
	// a target that keeps one with the routine, as MySQL and MariaDB do. Nil
	// creates it under the session's mode.
	SQLMode *string
	// Settings are the routine's own configuration settings, each as
	// `name=value` with the value in SQL, as a `SET name = value` clause writes
	// it: `work_mem='8MB'`, `search_path=pg_catalog`.
	//
	// The one that matters is search_path. A SECURITY DEFINER routine without a
	// pinned search_path resolves unqualified names through whatever the caller
	// set, which is the classic PostgreSQL privilege-escalation shape -- and
	// Ptah could not express the remedy: the parser refused the clause, the
	// renderer emitted routines that could never satisfy it, and following the
	// advice of PRV02 deleted the routine from the change model
	// (stokaro/ptah#2356).
	//
	// `SET name TO value` is recorded as `name=value`, because a catalog reports
	// one spelling for both. `SET name FROM CURRENT` keeps its own words: the
	// server resolves it at definition time, so no declared form can equal what
	// the catalog reports back, and normalizing it would claim otherwise.
	Settings []string
	// Replace says the routine exists already and this statement replaces its
	// definition. The PostgreSQL renderer writes CREATE OR REPLACE for it and a
	// plain CREATE otherwise, so a plan says which of the two it does: a
	// replacement rewrites code that policies, triggers and other roles already
	// call, and a plain CREATE of a routine that exists fails instead of
	// overwriting it. The Oracle and SQL Server renderers use their replacing
	// form either way, and the MySQL-family planner drops a routine before it
	// creates it again.
	Replace bool
	// AlterCharacteristics marks a routine that exists and differs only in
	// characteristics an ALTER sets in place. The MySQL and MariaDB renderers
	// write ALTER FUNCTION or ALTER PROCEDURE with the routine's data access,
	// SQL SECURITY and COMMENT, and leave its body, parameters, deterministic
	// flag and sql_mode as the server holds them. The MySQL-family planner
	// sets it; the other renderers do not read it.
	AlterCharacteristics bool
	// Comment is an optional comment for the function
	Comment string
	// Description is the comment the routine itself carries, where a
	// dialect writes it in the statement that creates the routine: MySQL and
	// MariaDB write it as the COMMENT characteristic. Comment is the note
	// written above the statement, which a planner may replace with one
	// that says why the routine is created.
	Description string
}

// FunctionBodyKind specifies the PostgreSQL CREATE FUNCTION body syntax.
type FunctionBodyKind string

const (
	// FunctionBodyQuoted renders AS $$ body $$.
	FunctionBodyQuoted FunctionBodyKind = "quoted"
	// FunctionBodyReturn renders a SQL-standard RETURN body.
	FunctionBodyReturn FunctionBodyKind = "return"
	// FunctionBodyAtomic renders a SQL-standard BEGIN ATOMIC body.
	FunctionBodyAtomic FunctionBodyKind = "atomic"
)

// SetKind marks this routine as a function or a procedure and returns the node
// for chaining.
func (n *CreateFunctionNode) SetKind(kind string) *CreateFunctionNode {
	n.Kind = kind
	return n
}

// IsProcedure reports whether this routine is a procedure.
func (n *CreateFunctionNode) IsProcedure() bool {
	return strings.EqualFold(strings.TrimSpace(n.Kind), "procedure")
}

// SetKind marks the dropped routine as a function or a procedure and returns
// the node for chaining.
func (n *DropFunctionNode) SetKind(kind string) *DropFunctionNode {
	n.Kind = kind
	return n
}

// IsProcedure reports whether the dropped routine is a procedure.
func (n *DropFunctionNode) IsProcedure() bool {
	return strings.EqualFold(strings.TrimSpace(n.Kind), "procedure")
}

// NewCreateFunction creates a new CREATE FUNCTION node with the specified name.
//
// Example:
//
//	createFunc := NewCreateFunction("set_tenant_context").
//		SetParameters("tenant_id_param TEXT").
//		SetReturns("VOID").
//		SetLanguage("plpgsql").
//		SetSecurity("DEFINER").
//		SetBody("BEGIN PERFORM set_config('app.current_tenant_id', tenant_id_param, false); END;")
func NewCreateFunction(name string) *CreateFunctionNode {
	return &CreateFunctionNode{
		Name:     name,
		BodyKind: FunctionBodyQuoted,
	}
}

// SetParameters sets the function parameters.
//
// Example:
//
//	createFunc.SetParameters("tenant_id_param TEXT, user_id INTEGER")
func (n *CreateFunctionNode) SetParameters(parameters string) *CreateFunctionNode {
	n.Parameters = parameters
	return n
}

// SetReturns sets the function return type.
//
// Example:
//
//	createFunc.SetReturns("TEXT")
func (n *CreateFunctionNode) SetReturns(returns string) *CreateFunctionNode {
	n.Returns = returns
	return n
}

// SetLanguage sets the function language.
//
// Example:
//
//	createFunc.SetLanguage("plpgsql")
func (n *CreateFunctionNode) SetLanguage(language string) *CreateFunctionNode {
	n.Language = language
	return n
}

// SetBody sets the function body/implementation.
//
// Example:
//
//	createFunc.SetBody("BEGIN RETURN current_setting('app.current_tenant_id', true); END;")
func (n *CreateFunctionNode) SetBody(body string) *CreateFunctionNode {
	n.Body = body
	n.BodyKind = FunctionBodyQuoted
	return n
}

// SetReturnBody sets a SQL-standard RETURN function body.
func (n *CreateFunctionNode) SetReturnBody(body string) *CreateFunctionNode {
	n.Body = body
	n.BodyKind = FunctionBodyReturn
	return n
}

// SetAtomicBody sets a SQL-standard BEGIN ATOMIC function body.
func (n *CreateFunctionNode) SetAtomicBody(body string) *CreateFunctionNode {
	n.Body = body
	n.BodyKind = FunctionBodyAtomic
	return n
}

// SetSecurity sets the function security attribute.
//
// Example:
//
//	createFunc.SetSecurity("DEFINER")
func (n *CreateFunctionNode) SetSecurity(security string) *CreateFunctionNode {
	n.Security = security
	return n
}

// AddSetting records one routine configuration setting as `name=value`, the
// value in SQL as a `SET name = value` clause writes it.
func (n *CreateFunctionNode) AddSetting(setting string) *CreateFunctionNode {
	n.Settings = append(n.Settings, setting)
	return n
}

// SetSettings replaces the routine's configuration settings.
func (n *CreateFunctionNode) SetSettings(settings []string) *CreateFunctionNode {
	n.Settings = slices.Clone(settings)
	return n
}

// SetVolatility sets the function volatility attribute.
//
// Example:
//
//	createFunc.SetVolatility("STABLE")
func (n *CreateFunctionNode) SetVolatility(volatility string) *CreateFunctionNode {
	n.Volatility = volatility
	return n
}

// SetDataAccess sets the SQL data access the routine states, such as
// MODIFIES SQL DATA. An empty value leaves the one the volatility implies.
func (n *CreateFunctionNode) SetDataAccess(dataAccess string) *CreateFunctionNode {
	n.DataAccess = dataAccess
	return n
}

// SetSQLMode sets the sql_mode the routine is created under and returns the
// node for chaining. Nil creates it under the session's mode.
func (n *CreateFunctionNode) SetSQLMode(sqlMode *string) *CreateFunctionNode {
	n.SQLMode = sqlMode
	return n
}

// SetComment sets a comment for the CREATE FUNCTION operation.
//
// Example:
//
//	createFunc.SetComment("Sets the current tenant context for RLS")
func (n *CreateFunctionNode) SetComment(comment string) *CreateFunctionNode {
	n.Comment = comment
	return n
}

// SetDescription sets the comment the routine itself carries; see
// [CreateFunctionNode.Description].
func (n *CreateFunctionNode) SetDescription(description string) *CreateFunctionNode {
	n.Description = description
	return n
}

// SetReplace marks the routine as one that exists already, so the statement
// replaces its definition, and returns the node for chaining.
func (n *CreateFunctionNode) SetReplace() *CreateFunctionNode {
	n.Replace = true
	return n
}

// Accept implements the Node interface for CreateFunctionNode.
func (n *CreateFunctionNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreatePolicyNode represents a CREATE POLICY statement for PostgreSQL Row-Level Security.
//
// This node contains the complete definition of an RLS policy including
// the target table, policy type (FOR clause), target roles (TO clause),
// and the policy expression (USING clause).
type CreatePolicyNode struct {
	// Name is the name of the policy to create
	Name string
	// Table is the name of the table this policy applies to
	Table string
	// PolicyFor specifies what operations the policy applies to (e.g., "ALL", "SELECT", "INSERT", "UPDATE", "DELETE")
	PolicyFor string
	// ToRoles specifies which roles the policy applies to (e.g., "inventario_app", "PUBLIC")
	ToRoles string
	// UsingExpression contains the USING clause expression for the policy
	UsingExpression string
	// WithCheckExpression contains the WITH CHECK clause expression (for INSERT/UPDATE policies)
	WithCheckExpression string
	// Restrictive selects AS RESTRICTIVE rather than the AS PERMISSIVE default.
	//
	// The two combine differently and cannot substitute for each other: a row
	// passes when at least one permissive policy admits it AND every
	// restrictive policy admits it. So a restrictive policy declared as
	// permissive stops narrowing access and starts widening it, which is why
	// this is a field rather than a rendering detail (stokaro/ptah#3121).
	Restrictive bool
	// Replace indicates whether to drop the policy first if it exists (for conflict resolution)
	Replace bool
	// Comment is an optional comment for the policy
	Comment string
}

// NewCreatePolicy creates a new CREATE POLICY node with the specified name and table.
//
// Example:
//
//	createPolicy := NewCreatePolicy("user_tenant_isolation", "users").
//		SetPolicyFor("ALL").
//		SetToRoles("inventario_app").
//		SetUsingExpression("tenant_id = get_current_tenant_id()")
func NewCreatePolicy(name, table string) *CreatePolicyNode {
	return &CreatePolicyNode{
		Name:  name,
		Table: table,
	}
}

// SetPolicyFor sets the FOR clause of the policy.
//
// Example:
//
//	createPolicy.SetPolicyFor("SELECT")
func (n *CreatePolicyNode) SetPolicyFor(policyFor string) *CreatePolicyNode {
	n.PolicyFor = policyFor
	return n
}

// SetToRoles sets the TO clause of the policy.
//
// Example:
//
//	createPolicy.SetToRoles("app_user, admin_user")
func (n *CreatePolicyNode) SetToRoles(toRoles string) *CreatePolicyNode {
	n.ToRoles = toRoles
	return n
}

// SetUsingExpression sets the USING clause expression.
//
// Example:
//
//	createPolicy.SetUsingExpression("tenant_id = get_current_tenant_id()")
func (n *CreatePolicyNode) SetUsingExpression(expression string) *CreatePolicyNode {
	n.UsingExpression = expression
	return n
}

// SetWithCheckExpression sets the WITH CHECK clause expression.
//
// Example:
//
//	createPolicy.SetWithCheckExpression("tenant_id = get_current_tenant_id()")
func (n *CreatePolicyNode) SetWithCheckExpression(expression string) *CreatePolicyNode {
	n.WithCheckExpression = expression
	return n
}

// SetRestrictive marks the policy AS RESTRICTIVE.
//
// Example:
//
//	createPolicy.SetRestrictive()
func (n *CreatePolicyNode) SetRestrictive() *CreatePolicyNode {
	n.Restrictive = true
	return n
}

// SetReplace marks the policy to be replaced (drop first if exists, then create).
//
// This is useful for handling policy conflicts during migrations.
//
// Example:
//
//	createPolicy.SetReplace()
func (n *CreatePolicyNode) SetReplace() *CreatePolicyNode {
	n.Replace = true
	return n
}

// SetComment sets a comment for the CREATE POLICY operation.
//
// Example:
//
//	createPolicy.SetComment("Ensures users can only access their tenant's data")
func (n *CreatePolicyNode) SetComment(comment string) *CreatePolicyNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for CreatePolicyNode.
func (n *CreatePolicyNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterTableEnableRLSNode represents an ALTER TABLE ... ENABLE ROW LEVEL SECURITY statement.
//
// This node is used to enable Row-Level Security on a specific table.
// RLS must be enabled before policies can be applied to a table.
type AlterTableEnableRLSNode struct {
	// Table is the name of the table to enable RLS on
	Table string
	// Force additionally applies the table's policies to its owner, which
	// ENABLE alone does not: a table owner reads and writes straight past
	// every policy until FORCE ROW LEVEL SECURITY is set. It renders as a
	// second statement rather than a variant of the first, because the two
	// flags are independent in pg_class (stokaro/ptah#3121).
	Force bool
	// Comment is an optional comment for the operation
	Comment string
}

// NewAlterTableEnableRLS creates a new ALTER TABLE ENABLE ROW LEVEL SECURITY node.
//
// Example:
//
//	enableRLS := NewAlterTableEnableRLS("users").
//		SetComment("Enable RLS for multi-tenant isolation")
func NewAlterTableEnableRLS(table string) *AlterTableEnableRLSNode {
	return &AlterTableEnableRLSNode{
		Table: table,
	}
}

// SetForce marks the table FORCE ROW LEVEL SECURITY, so its policies apply to
// the table's owner too.
//
// Example:
//
//	enableRLS.SetForce()
func (n *AlterTableEnableRLSNode) SetForce() *AlterTableEnableRLSNode {
	n.Force = true
	return n
}

// SetComment sets a comment for the ALTER TABLE ENABLE RLS operation.
//
// Example:
//
//	enableRLS.SetComment("Enable RLS for tenant isolation")
func (n *AlterTableEnableRLSNode) SetComment(comment string) *AlterTableEnableRLSNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for AlterTableEnableRLSNode.
func (n *AlterTableEnableRLSNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropFunctionNode represents a DROP FUNCTION statement for PostgreSQL custom functions.
//
// This node is used to remove PostgreSQL custom functions from the database.
// Function removal should be done carefully as other database objects may depend on the function.
type DropFunctionNode struct {
	// Name is the name of the function to drop
	Name string
	// Kind separates a function from a procedure. Empty means function.
	// DROP PROCEDURE and DROP FUNCTION are different statements, and a server
	// refuses the wrong one by name.
	Kind string
	// Parameters is the argument list that addresses the routine, or nil when
	// no producer established one.
	//
	// Nil and an empty list are different statements. `DROP FUNCTION f()` names
	// the zero-argument overload of f, while the bare `DROP FUNCTION f` names
	// whichever routine of that name the server can resolve and is refused when
	// the name is overloaded. So a routine that takes no arguments is dropped
	// with an empty list, and a node that knows no list is dropped by name.
	Parameters *string
	// Others are further routines of the same kind the one statement drops, for
	// PostgreSQL, which drops the routines one statement names together. Each is
	// addressed as Name and Parameters are.
	Others []DropFunctionTarget
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Cascade indicates whether to use CASCADE option (removes dependent objects)
	Cascade bool
	// Comment is an optional comment for the drop operation
	Comment string
}

// DropFunctionTarget is one routine a [DropFunctionNode] names: its name and the
// argument list that addresses it, which [DropFunctionNode.Parameters] describes.
type DropFunctionTarget struct {
	Name       string
	Parameters *string
}

// Targets returns every routine the statement drops, Name and Parameters first.
// The slice is independent of the node.
func (n *DropFunctionNode) Targets() []DropFunctionTarget {
	return append([]DropFunctionTarget{{Name: n.Name, Parameters: n.Parameters}}, n.Others...)
}

// NewDropFunction creates a new DROP FUNCTION node with the specified name.
//
// Example:
//
//	dropFunc := NewDropFunction("set_tenant_context").
//		SetParameters("tenant_id_param TEXT").
//		SetIfExists().
//		SetComment("Remove tenant context function")
func NewDropFunction(name string) *DropFunctionNode {
	return &DropFunctionNode{
		Name:     name,
		IfExists: false,
		Cascade:  false,
	}
}

// SetParameters sets the argument list that addresses the routine.
//
// This is important for PostgreSQL function overloading support. The empty
// string is a list rather than the absence of one: it addresses the routine of
// this name that takes no arguments, which is what a schema holding overloads
// needs to say. A node whose list is never set is dropped by its bare name.
//
// Example:
//
//	dropFunc.SetParameters("tenant_id_param TEXT, user_id INTEGER")
func (n *DropFunctionNode) SetParameters(parameters string) *DropFunctionNode {
	n.Parameters = &parameters
	return n
}

// SetIfExists marks the drop function to use IF EXISTS clause.
//
// This prevents errors if the function doesn't exist.
//
// Example:
//
//	dropFunc.SetIfExists()
func (n *DropFunctionNode) SetIfExists() *DropFunctionNode {
	n.IfExists = true
	return n
}

// SetCascade marks the drop function to use CASCADE option.
//
// This automatically drops dependent objects that use this function.
//
// Example:
//
//	dropFunc.SetCascade()
func (n *DropFunctionNode) SetCascade() *DropFunctionNode {
	n.Cascade = true
	return n
}

// SetComment sets a comment for the DROP FUNCTION operation.
//
// This comment can be used for documentation or warnings.
//
// Example:
//
//	dropFunc.SetComment("WARNING: This function is used by RLS policies")
func (n *DropFunctionNode) SetComment(comment string) *DropFunctionNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropFunctionNode.
func (n *DropFunctionNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropPolicyNode represents a DROP POLICY statement for PostgreSQL Row-Level Security.
//
// This node is used to remove RLS policies from tables. Policy removal should be done
// carefully as it changes the security model of the table.
type DropPolicyNode struct {
	// Name is the name of the policy to drop
	Name string
	// Table is the name of the table this policy applies to
	Table string
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Comment is an optional comment for the drop operation
	Comment string
}

// NewDropPolicy creates a new DROP POLICY node with the specified name and table.
//
// Example:
//
//	dropPolicy := NewDropPolicy("user_tenant_isolation", "users").
//		SetIfExists().
//		SetComment("Remove tenant isolation policy")
func NewDropPolicy(name, table string) *DropPolicyNode {
	return &DropPolicyNode{
		Name:     name,
		Table:    table,
		IfExists: false,
	}
}

// SetIfExists marks the drop policy to use IF EXISTS clause.
//
// This prevents errors if the policy doesn't exist.
//
// Example:
//
//	dropPolicy.SetIfExists()
func (n *DropPolicyNode) SetIfExists() *DropPolicyNode {
	n.IfExists = true
	return n
}

// SetComment sets a comment for the DROP POLICY operation.
//
// This comment can be used for documentation or warnings.
//
// Example:
//
//	dropPolicy.SetComment("WARNING: Removing this policy changes table security")
func (n *DropPolicyNode) SetComment(comment string) *DropPolicyNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DropPolicyNode.
func (n *DropPolicyNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterTableDisableRLSNode represents an ALTER TABLE ... DISABLE ROW LEVEL SECURITY statement.
//
// This node is used to disable Row-Level Security on a specific table.
// RLS should only be disabled after all policies have been removed from the table.
type AlterTableDisableRLSNode struct {
	// Table is the name of the table to disable RLS on
	Table string
	// Comment is an optional comment for the operation
	Comment string
}

// NewAlterTableDisableRLS creates a new ALTER TABLE DISABLE ROW LEVEL SECURITY node.
//
// Example:
//
//	disableRLS := NewAlterTableDisableRLS("users").
//		SetComment("Disable RLS after removing all policies")
func NewAlterTableDisableRLS(table string) *AlterTableDisableRLSNode {
	return &AlterTableDisableRLSNode{
		Table: table,
	}
}

// SetComment sets a comment for the ALTER TABLE DISABLE RLS operation.
//
// Example:
//
//	disableRLS.SetComment("Disable RLS for rollback")
func (n *AlterTableDisableRLSNode) SetComment(comment string) *AlterTableDisableRLSNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for AlterTableDisableRLSNode.
func (n *AlterTableDisableRLSNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterTableForceRLSNode represents an ALTER TABLE ... FORCE ROW LEVEL SECURITY
// or ALTER TABLE ... NO FORCE ROW LEVEL SECURITY statement.
//
// FORCE subjects the table's owner to its policies, which enabling row-level
// security alone does not do. It is a flag of its own on the relation
// (pg_class.relforcerowsecurity), independent of enablement, so it has its own
// node: a statement that only forces must not read as one that enables.
// [AlterTableEnableRLSNode.Force] is the other spelling, for a table that is
// enabled and forced in one step.
type AlterTableForceRLSNode struct {
	// Table is the name of the table whose flag changes.
	Table string
	// NoForce selects NO FORCE, which returns the owner to reading and writing
	// past the table's policies. The zero value is FORCE.
	NoForce bool
	// Comment is an optional comment for the operation.
	Comment string
}

// NewAlterTableForceRLS creates a new ALTER TABLE FORCE ROW LEVEL SECURITY node.
//
// Example:
//
//	forceRLS := NewAlterTableForceRLS("users").
//		SetComment("Apply the policies to the table owner too")
func NewAlterTableForceRLS(table string) *AlterTableForceRLSNode {
	return &AlterTableForceRLSNode{
		Table: table,
	}
}

// SetNoForce turns the node into NO FORCE ROW LEVEL SECURITY.
//
// Example:
//
//	forceRLS.SetNoForce()
func (n *AlterTableForceRLSNode) SetNoForce() *AlterTableForceRLSNode {
	n.NoForce = true
	return n
}

// SetComment sets a comment for the ALTER TABLE FORCE RLS operation.
//
// Example:
//
//	forceRLS.SetComment("Owner is subject to policies")
func (n *AlterTableForceRLSNode) SetComment(comment string) *AlterTableForceRLSNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for AlterTableForceRLSNode.
func (n *AlterTableForceRLSNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// CreateRoleNode represents a CREATE ROLE statement for PostgreSQL role management.
//
// This node contains the complete definition of a PostgreSQL role including
// login capabilities, password, privileges, and other role attributes.
// It supports various PostgreSQL role attributes for comprehensive role management.
type CreateRoleNode struct {
	// BypassRLS allows this role to bypass row security policies.
	BypassRLS bool `json:"bypass_rls,omitempty"`
	// BypassRLSStated distinguishes explicit NOBYPASSRLS from an omitted option.
	BypassRLSStated bool `json:"bypass_rls_stated,omitempty"`
	// ConnectionLimit bounds concurrent sessions. Minus one removes the limit.
	ConnectionLimit *int64 `json:"conn_limit,omitempty"`
	// ValidUntil is a UTC password expiration timestamp, infinity or -infinity.
	ValidUntil string `json:"valid_until,omitempty"`

	// DatabaseUser marks a SQL Server database user in the shared principal namespace.
	DatabaseUser bool
	// LoginName names the existing server login. An empty value selects WITHOUT LOGIN.
	LoginName string
	// Name is the name of the role to create
	Name string
	// Login indicates whether the role can login (default: false)
	Login bool
	// Password contains the role password (optional, should be encrypted)
	Password string
	// Superuser indicates whether the role is a superuser (default: false)
	Superuser bool
	// CreateDB indicates whether the role can create databases (default: false)
	CreateDB bool
	// CreateRole indicates whether the role can create other roles (default: false)
	CreateRole bool
	// Inherit indicates whether the role inherits privileges (default: true)
	Inherit bool
	// Replication indicates whether the role can initiate replication (default: false)
	Replication bool
	// Comment is an optional comment for the role
	Comment string
	// Group is YDB's: it creates a group rather than a role, with YDB's
	// CREATE GROUP, a principal that never logs in and is the only kind with
	// members. A target without capability.GroupPrincipals refuses it.
	Group bool
	// Facets carries settings interpreted by the selected feature owner, such
	// as the PostgreSQL configuration defaults the role declares. An owner
	// renders the statements they need after the CREATE ROLE; a target whose
	// owners render none refuses them.
	Facets schemaext.Facets
}

// NewCreateRole creates a new CREATE ROLE node with the specified name.
//
// The role is created with default attributes (no login, no special privileges).
// Use the fluent API methods to configure role attributes.
//
// Example:
//
//	role := NewCreateRole("app_user").
//		SetLogin(true).
//		SetPassword("encrypted_password").
//		SetComment("Application user role")
func NewCreateRole(name string) *CreateRoleNode {
	return &CreateRoleNode{
		Name:    name,
		Inherit: true, // Default to inherit privileges
	}
}

// SetLogin sets whether the role can login.
//
// Example:
//
//	role.SetLogin(true)
func (n *CreateRoleNode) SetLogin(login bool) *CreateRoleNode {
	n.Login = login
	return n
}

// SetPassword sets the role password.
//
// The password should be properly encrypted before setting.
//
// Example:
//
//	role.SetPassword("encrypted_password")
func (n *CreateRoleNode) SetPassword(password string) *CreateRoleNode {
	n.Password = password
	return n
}

// SetSuperuser sets whether the role is a superuser.
//
// Example:
//
//	role.SetSuperuser(true)
func (n *CreateRoleNode) SetSuperuser(superuser bool) *CreateRoleNode {
	n.Superuser = superuser
	return n
}

// SetCreateDB sets whether the role can create databases.
//
// Example:
//
//	role.SetCreateDB(true)
func (n *CreateRoleNode) SetCreateDB(createDB bool) *CreateRoleNode {
	n.CreateDB = createDB
	return n
}

// SetCreateRole sets whether the role can create other roles.
//
// Example:
//
//	role.SetCreateRole(true)
func (n *CreateRoleNode) SetCreateRole(createRole bool) *CreateRoleNode {
	n.CreateRole = createRole
	return n
}

// SetInherit sets whether the role inherits privileges.
//
// Example:
//
//	role.SetInherit(false)
func (n *CreateRoleNode) SetInherit(inherit bool) *CreateRoleNode {
	n.Inherit = inherit
	return n
}

// SetReplication sets whether the role can initiate replication.
//
// Example:
//
//	role.SetReplication(true)
func (n *CreateRoleNode) SetReplication(replication bool) *CreateRoleNode {
	n.Replication = replication
	return n
}

// SetComment sets a comment for the CREATE ROLE operation.
//
// Example:
//
//	role.SetComment("Application user role")
func (n *CreateRoleNode) SetComment(comment string) *CreateRoleNode {
	n.Comment = comment
	return n
}

// SetGroup sets whether the node creates a group rather than a role.
//
// Example:
//
//	role.SetGroup(true)
func (n *CreateRoleNode) SetGroup(group bool) *CreateRoleNode {
	n.Group = group
	return n
}

// Accept implements the Node interface for CreateRoleNode.
func (n *CreateRoleNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DropRoleNode represents a DROP ROLE statement for PostgreSQL role management.
//
// This node is used to remove PostgreSQL roles from the database.
// Role removal should be done carefully as other database objects may depend on the role.
type DropRoleNode struct {
	// DatabaseUser selects DROP USER for a SQL Server database user.
	DatabaseUser bool
	// Name is the name of the role to drop
	Name string
	// IfExists indicates whether to use IF EXISTS clause
	IfExists bool
	// Comment is an optional comment for the drop operation
	Comment string
	// Group is YDB's: it drops a group rather than a role, with YDB's DROP
	// GROUP, which a user's DROP USER does not reach (`User not found`).
	Group bool
}

// NewDropRole creates a new DROP ROLE node with the specified name.
//
// The node is created with IfExists=false by default.
// Use the fluent API methods to configure options.
//
// Example:
//
//	dropRole := NewDropRole("app_user").
//		SetIfExists().
//		SetComment("Remove unused application role")
func NewDropRole(name string) *DropRoleNode {
	return &DropRoleNode{
		Name:     name,
		IfExists: false,
	}
}

// SetIfExists marks the drop role to use IF EXISTS clause.
//
// This prevents errors if the role doesn't exist.
//
// Example:
//
//	dropRole.SetIfExists()
func (n *DropRoleNode) SetIfExists() *DropRoleNode {
	n.IfExists = true
	return n
}

// SetComment sets a comment for the DROP ROLE operation.
//
// This comment can be used for documentation or warnings.
//
// Example:
//
//	dropRole.SetComment("WARNING: Ensure no objects depend on this role")
func (n *DropRoleNode) SetComment(comment string) *DropRoleNode {
	n.Comment = comment
	return n
}

// SetGroup sets whether the node drops a group rather than a role.
//
// Example:
//
//	dropRole.SetGroup(true)
func (n *DropRoleNode) SetGroup(group bool) *DropRoleNode {
	n.Group = group
	return n
}

// Accept implements the Node interface for DropRoleNode.
func (n *DropRoleNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// GrantRoleMembershipNode makes Member a member of Role, holding every
// privilege Role holds: `GRANT role TO member` on PostgreSQL, MySQL and
// ClickHouse, and YDB's `ALTER GROUP role ADD USER member`, where Role is a
// group and Member a user or another group. A renderer of a target that does
// not plan memberships refuses it.
//
// On a membership that already exists the statement changes the options it
// states and leaves the others, as PostgreSQL 16, MySQL and ClickHouse do.
type GrantRoleMembershipNode struct {
	// Role is the role, on YDB the group, that gains a member.
	Role string
	// Member is the role that becomes a member.
	Member string
	// Admin states WITH ADMIN OPTION when true, and on a target that can
	// withdraw it states WITH ADMIN FALSE when false. Nil states nothing.
	Admin *bool
	// Inherit states the INHERIT option, PostgreSQL 16 and later. Nil states
	// nothing, and the member role's own attribute applies to a new
	// membership.
	Inherit *bool
	// Set states the SET option, PostgreSQL 16 and later. Nil states nothing.
	Set *bool
	// Comment is an optional comment for the statement.
	Comment string
}

// NewGrantRoleMembership creates a node that makes member a member of role.
func NewGrantRoleMembership(role, member string) *GrantRoleMembershipNode {
	return &GrantRoleMembershipNode{Role: role, Member: member}
}

// SetComment sets a comment for the statement.
func (n *GrantRoleMembershipNode) SetComment(comment string) *GrantRoleMembershipNode {
	n.Comment = comment
	return n
}

// SetOptions states the membership options the statement carries.
func (n *GrantRoleMembershipNode) SetOptions(admin, inherit, set *bool) *GrantRoleMembershipNode {
	n.Admin, n.Inherit, n.Set = admin, inherit, set
	return n
}

// Accept implements the Node interface for GrantRoleMembershipNode.
func (n *GrantRoleMembershipNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// RevokeRoleMembershipNode takes Member out of Role: `REVOKE role FROM member`
// on PostgreSQL, MySQL and ClickHouse, and YDB's `ALTER GROUP role DROP USER
// member`. With AdminOptionFor it takes the admin option away and keeps the
// membership. A renderer of a target that does not plan memberships refuses it.
type RevokeRoleMembershipNode struct {
	// Role is the role, on YDB the group, that loses a member.
	Role string
	// Member is the role that stops being a member.
	Member string
	// AdminOptionFor revokes only the admin option, which is `REVOKE ADMIN
	// OPTION FOR role FROM member`, and keeps the membership.
	AdminOptionFor bool
	// Comment is an optional comment for the statement.
	Comment string
}

// NewRevokeRoleMembership creates a node that takes member out of role.
func NewRevokeRoleMembership(role, member string) *RevokeRoleMembershipNode {
	return &RevokeRoleMembershipNode{Role: role, Member: member}
}

// SetComment sets a comment for the statement.
func (n *RevokeRoleMembershipNode) SetComment(comment string) *RevokeRoleMembershipNode {
	n.Comment = comment
	return n
}

// SetAdminOptionFor makes the statement revoke only the admin option.
func (n *RevokeRoleMembershipNode) SetAdminOptionFor(adminOptionFor bool) *RevokeRoleMembershipNode {
	n.AdminOptionFor = adminOptionFor
	return n
}

// Accept implements the Node interface for RevokeRoleMembershipNode.
func (n *RevokeRoleMembershipNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// AlterRoleNode represents an ALTER ROLE statement for PostgreSQL role management.
//
// This node is used to modify existing PostgreSQL roles, changing their attributes
// such as login capabilities, password, privileges, and other role properties.
// Role modifications are applied incrementally to existing roles.
type AlterRoleNode struct {
	// Name is the name of the role to alter
	Name string
	// Operations contains the list of operations to perform on the role
	Operations []RoleOperation
	// Comment is an optional comment for the alter operation
	Comment string
}

// NewAlterRole creates a new ALTER ROLE node with the specified name.
//
// The node is created with an empty operations list.
// Use AddOperation to add specific role modifications.
//
// Example:
//
//	alterRole := NewAlterRole("app_user").
//		AddOperation(NewSetPasswordOperation("new_encrypted_password")).
//		AddOperation(NewSetLoginOperation(false)).
//		SetComment("Update application user role")
func NewAlterRole(name string) *AlterRoleNode {
	return &AlterRoleNode{
		Name:       name,
		Operations: make([]RoleOperation, 0),
	}
}

// AddOperation adds a role operation and returns the alter role node for chaining.
//
// Example:
//
//	alterRole.AddOperation(NewSetPasswordOperation("new_password"))
func (n *AlterRoleNode) AddOperation(operation RoleOperation) *AlterRoleNode {
	n.Operations = append(n.Operations, operation)
	return n
}

// SetComment sets a comment for the ALTER ROLE operation.
//
// Example:
//
//	alterRole.SetComment("Update role privileges")
func (n *AlterRoleNode) SetComment(comment string) *AlterRoleNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for AlterRoleNode.
func (n *AlterRoleNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// GrantPrivilegeNode represents a PostgreSQL GRANT statement.
type GrantPrivilegeNode struct {
	// DatabasePattern is the exact MySQL database-level grant spelling
	// to preserve when it differs from an escaped literal identifier.
	DatabasePattern string
	// DatabasePath binds the target to the database captured by a live plan.
	// Empty means that rendering has no database binding.
	DatabasePath string
	// Role is the role receiving the privilege.
	Role string
	// Privileges contains one or more privileges, e.g. SELECT, INSERT, USAGE.
	Privileges []string
	// ObjectType is the target kind, such as TABLE, SCHEMA, SEQUENCE, or one of
	// the routine kinds FUNCTION, PROCEDURE and ROUTINE. PATH is an untyped
	// YDB path; only YDB can render it, and schema loading resolves its kind.
	ObjectType string
	// ObjectName is the target table, schema or routine name. For PATH it is
	// the decoded YDB path, with no SQL identifier quotes or dot qualification.
	ObjectName string
	// Arguments are a routine target's argument types, comma-separated, as the
	// statement wrote them between the parentheses. A routine's identity
	// includes them, because PostgreSQL overloads a name by its argument
	// types. Empty for every other target.
	Arguments string
	// Columns limits every privilege of the node to these columns of a table
	// target: GRANT UPDATE (a, b) ON t. Empty means the whole object.
	Columns []string
	// WithOption controls WITH GRANT OPTION.
	WithOption bool
	// Comment is an optional comment for the grant operation.
	Comment string
}

// NewGrantPrivilege creates a new GRANT node.
func NewGrantPrivilege(role, objectType, objectName string, privileges []string) *GrantPrivilegeNode {
	return &GrantPrivilegeNode{
		Role:       role,
		Privileges: slices.Clone(privileges),
		ObjectType: objectType,
		ObjectName: objectName,
	}
}

// SetArguments sets a routine target's argument types.
func (n *GrantPrivilegeNode) SetArguments(arguments string) *GrantPrivilegeNode {
	n.Arguments = arguments
	return n
}

// SetColumns limits the node's privileges to columns of its table target and
// returns the node for chaining.
func (n *GrantPrivilegeNode) SetColumns(columns []string) *GrantPrivilegeNode {
	n.Columns = slices.Clone(columns)
	return n
}

// SetWithOption enables or disables WITH GRANT OPTION.
func (n *GrantPrivilegeNode) SetWithOption(withOption bool) *GrantPrivilegeNode {
	n.WithOption = withOption
	return n
}

// SetComment sets a comment for the GRANT operation.
func (n *GrantPrivilegeNode) SetComment(comment string) *GrantPrivilegeNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for GrantPrivilegeNode.
func (n *GrantPrivilegeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// RevokePrivilegeNode represents a REVOKE statement.
type RevokePrivilegeNode struct {
	// DatabasePattern is the exact MySQL database-level grant spelling
	// to preserve when it differs from an escaped literal identifier.
	DatabasePattern string
	// DatabasePath is the captured target database; see [GrantPrivilegeNode.DatabasePath].
	DatabasePath string
	// Role is the role losing the privilege.
	Role string
	// Privileges contains one or more privileges, e.g. SELECT, INSERT, USAGE.
	Privileges []string
	// ObjectType is the target kind, such as TABLE, SCHEMA, SEQUENCE, or one of
	// the routine kinds FUNCTION, PROCEDURE and ROUTINE. PATH is an untyped
	// YDB path; only YDB can render it, and schema loading resolves its kind.
	ObjectType string
	// ObjectName is the target table, schema or routine name. For PATH it is
	// the decoded YDB path, with no SQL identifier quotes or dot qualification.
	ObjectName string
	// Arguments are a routine target's argument types; see
	// [GrantPrivilegeNode.Arguments].
	Arguments string
	// Columns limits every privilege of the node to these columns of a table
	// target; see [GrantPrivilegeNode.Columns].
	Columns []string
	// GrantOptionFor controls REVOKE GRANT OPTION FOR.
	GrantOptionFor bool
	// GrantedBy is the decoded catalog principal whose permission row a SQL
	// Server revoke removes. Empty uses the executing principal. Other
	// built-in dialects do not write this SQL Server-specific clause.
	GrantedBy string
	// Comment is an optional comment for the revoke operation.
	Comment string
}

// NewRevokePrivilege creates a new REVOKE node.
func NewRevokePrivilege(role, objectType, objectName string, privileges []string) *RevokePrivilegeNode {
	return &RevokePrivilegeNode{
		Role:       role,
		Privileges: slices.Clone(privileges),
		ObjectType: objectType,
		ObjectName: objectName,
	}
}

// SetArguments sets a routine target's argument types.
func (n *RevokePrivilegeNode) SetArguments(arguments string) *RevokePrivilegeNode {
	n.Arguments = arguments
	return n
}

// SetColumns limits the node's privileges to columns of its table target and
// returns the node for chaining.
func (n *RevokePrivilegeNode) SetColumns(columns []string) *RevokePrivilegeNode {
	n.Columns = slices.Clone(columns)
	return n
}

// SetGrantOptionFor enables or disables REVOKE GRANT OPTION FOR.
func (n *RevokePrivilegeNode) SetGrantOptionFor(grantOptionFor bool) *RevokePrivilegeNode {
	n.GrantOptionFor = grantOptionFor
	return n
}

// SetGrantedBy selects the catalog grantor of a SQL Server revoke and returns
// the node for chaining. The name is preserved verbatim, including spaces.
func (n *RevokePrivilegeNode) SetGrantedBy(grantor string) *RevokePrivilegeNode {
	n.GrantedBy = grantor
	return n
}

// SetComment sets a comment for the REVOKE operation.
func (n *RevokePrivilegeNode) SetComment(comment string) *RevokePrivilegeNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for RevokePrivilegeNode.
func (n *RevokePrivilegeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// DenyPrivilegeNode represents a SQL Server DENY statement, which withholds
// privileges from a grantee and from every member of it, whatever grant, schema
// permission or role membership gives them otherwise. A REVOKE of the same
// privilege takes a DENY away. Only the SQL Server renderer writes one; every
// other renderer refuses it.
type DenyPrivilegeNode struct {
	// DatabasePath is the captured target database; see [GrantPrivilegeNode.DatabasePath].
	DatabasePath string
	// Role is the grantee denied the privileges.
	Role string
	// Privileges contains one or more privileges, e.g. SELECT, VIEW DEFINITION.
	Privileges []string
	// ObjectType is the target kind: TABLE for an object or a column, or SCHEMA.
	ObjectType string
	// ObjectName is the target object or schema name.
	ObjectName string
	// Columns limits every privilege of the node to these columns of a table
	// target; see [GrantPrivilegeNode.Columns].
	Columns []string
	// Cascade denies the privileges to everyone the grantee granted them to as
	// well, as DENY ... CASCADE does. SQL Server requires it where the grantee
	// holds a privilege WITH GRANT OPTION.
	Cascade bool
	// Comment is an optional comment for the deny operation.
	Comment string
}

// NewDenyPrivilege creates a new DENY node.
func NewDenyPrivilege(role, objectType, objectName string, privileges []string) *DenyPrivilegeNode {
	return &DenyPrivilegeNode{
		Role:       role,
		Privileges: slices.Clone(privileges),
		ObjectType: objectType,
		ObjectName: objectName,
	}
}

// SetColumns limits the node's privileges to columns of its table target and
// returns the node for chaining.
func (n *DenyPrivilegeNode) SetColumns(columns []string) *DenyPrivilegeNode {
	n.Columns = slices.Clone(columns)
	return n
}

// SetCascade enables or disables DENY ... CASCADE.
func (n *DenyPrivilegeNode) SetCascade(cascade bool) *DenyPrivilegeNode {
	n.Cascade = cascade
	return n
}

// SetComment sets a comment for the DENY operation.
func (n *DenyPrivilegeNode) SetComment(comment string) *DenyPrivilegeNode {
	n.Comment = comment
	return n
}

// Accept implements the Node interface for DenyPrivilegeNode.
func (n *DenyPrivilegeNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// RoleOperation represents an operation that can be performed on a role during ALTER ROLE.
//
// This interface allows for different types of role modifications to be represented
// in a type-safe manner. Each operation type implements this interface to provide
// specific role modification behavior.
type RoleOperation interface {
	// GetOperationType returns a string identifier for the operation type
	GetOperationType() string
}

// SetPasswordOperation represents setting a new password for a role.
type SetPasswordOperation struct {
	Password string
}

// GetOperationType returns the operation type identifier.
func (op *SetPasswordOperation) GetOperationType() string {
	return "SET_PASSWORD"
}

// NewSetPasswordOperation creates a new password setting operation.
func NewSetPasswordOperation(password string) *SetPasswordOperation {
	return &SetPasswordOperation{Password: password}
}

// SetLoginOperation represents changing the login capability of a role.
type SetLoginOperation struct {
	Login bool
}

// GetOperationType returns the operation type identifier.
func (op *SetLoginOperation) GetOperationType() string {
	return "SET_LOGIN"
}

// NewSetLoginOperation creates a new login setting operation.
func NewSetLoginOperation(login bool) *SetLoginOperation {
	return &SetLoginOperation{Login: login}
}

// SetSuperuserOperation represents changing the superuser status of a role.
type SetSuperuserOperation struct {
	Superuser bool
}

// GetOperationType returns the operation type identifier.
func (op *SetSuperuserOperation) GetOperationType() string {
	return "SET_SUPERUSER"
}

// NewSetSuperuserOperation creates a new superuser setting operation.
func NewSetSuperuserOperation(superuser bool) *SetSuperuserOperation {
	return &SetSuperuserOperation{Superuser: superuser}
}

// SetCreateDBOperation represents changing the createdb capability of a role.
type SetCreateDBOperation struct {
	CreateDB bool
}

// GetOperationType returns the operation type identifier.
func (op *SetCreateDBOperation) GetOperationType() string {
	return "SET_CREATEDB"
}

// NewSetCreateDBOperation creates a new createdb setting operation.
func NewSetCreateDBOperation(createDB bool) *SetCreateDBOperation {
	return &SetCreateDBOperation{CreateDB: createDB}
}

// SetCreateRoleOperation represents changing the createrole capability of a role.
type SetCreateRoleOperation struct {
	CreateRole bool
}

// GetOperationType returns the operation type identifier.
func (op *SetCreateRoleOperation) GetOperationType() string {
	return "SET_CREATEROLE"
}

// NewSetCreateRoleOperation creates a new createrole setting operation.
func NewSetCreateRoleOperation(createRole bool) *SetCreateRoleOperation {
	return &SetCreateRoleOperation{CreateRole: createRole}
}

// SetInheritOperation represents changing the inherit capability of a role.
type SetInheritOperation struct {
	Inherit bool
}

// GetOperationType returns the operation type identifier.
func (op *SetInheritOperation) GetOperationType() string {
	return "SET_INHERIT"
}

// NewSetInheritOperation creates a new inherit setting operation.
func NewSetInheritOperation(inherit bool) *SetInheritOperation {
	return &SetInheritOperation{Inherit: inherit}
}

// SetReplicationOperation represents changing the replication capability of a role.
type SetReplicationOperation struct {
	Replication bool
}

// GetOperationType returns the operation type identifier.
func (op *SetReplicationOperation) GetOperationType() string {
	return "SET_REPLICATION"
}

// NewSetReplicationOperation creates a new replication setting operation.
func NewSetReplicationOperation(replication bool) *SetReplicationOperation {
	return &SetReplicationOperation{Replication: replication}
}

// StatementList represents a collection of SQL statements that should be executed together.
//
// This is typically used to represent a complete schema or migration script
// that contains multiple DDL statements. The visitor will process each
// statement in order.
type StatementList struct {
	// Statements contains the ordered list of SQL statements
	Statements []Node
}

// RawSQLNode wraps a literal SQL fragment that should be emitted verbatim
// during rendering, including its trailing semicolon if any. The planners use it
// for statements no structured node expresses, such as a guard block, a table
// copy, or a lock around a trigger change.
//
// Prefer a structured node where one exists: the renderer quotes and checks it
// for the target, and a raw statement reaches every target as written.
type RawSQLNode struct {
	// SQL is the literal SQL text to emit. The renderer writes it as a single
	// line; if multi-line output is needed include the newlines yourself.
	SQL string
}

// NewRawSQL creates a new RawSQLNode wrapping the given literal SQL.
func NewRawSQL(sql string) *RawSQLNode {
	return &RawSQLNode{SQL: sql}
}

// Accept implements the Node interface for RawSQLNode.
func (n *RawSQLNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// RoutineKind identifies which CREATE routine form an opaque routine wraps.
type RoutineKind string

const (
	// RoutineKindFunction marks an opaque routine wrapping a CREATE FUNCTION
	// statement.
	RoutineKindFunction RoutineKind = "function"
	// RoutineKindProcedure marks an opaque routine wrapping a CREATE PROCEDURE
	// statement.
	RoutineKindProcedure RoutineKind = "procedure"
)

// OpaqueRoutineNode wraps a dialect-specific routine whose outer boundary is
// understood but whose body is intentionally preserved verbatim until a
// dialect-specific routine-body AST exists.
type OpaqueRoutineNode struct {
	// SQL is the complete executable routine statement without client batch
	// separators such as GO or DELIMITER markers.
	SQL string
	// Dialect is the normalized SQL dialect that selected this opaque routine
	// path, for example mysql, mariadb, or sqlserver.
	Dialect string
	// Kind identifies whether this is a CREATE FUNCTION or CREATE PROCEDURE.
	Kind RoutineKind
}

// NewOpaqueRoutine creates a typed opaque routine wrapper.
func NewOpaqueRoutine(sql, dialect string, kind RoutineKind) *OpaqueRoutineNode {
	return &OpaqueRoutineNode{
		SQL:     strings.TrimSpace(sql),
		Dialect: dialect,
		Kind:    kind,
	}
}

// Accept hands the visitor this node.
//
// A routine is a complete statement, so a renderer reads the SQL out of this
// node rather than being handed a substitute carrying only the text.
func (n *OpaqueRoutineNode) Accept(visitor Visitor) error { return visitor.VisitNode(n) }

// Accept hands the visitor the list itself.
//
// It does not walk the statements. A renderer decides the order it emits them
// in and what it does between them -- the render path prepares every statement
// before it emits any, so a list whose last statement is unrenderable produces
// nothing rather than a prefix -- and a walk here would take that decision away
// from the only place that can make it.
func (sl *StatementList) Accept(visitor Visitor) error { return visitor.VisitNode(sl) }
