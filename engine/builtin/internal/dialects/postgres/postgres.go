// Package postgres implements the PostgreSQL SQL renderer, turning Ptah AST
// nodes into PostgreSQL DDL including enums, sequences, roles, row-level
// security policies, and check constraints.
package postgres

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/ddlparts"
	"ptah.run/engine/builtin/internal/dialects/internal/grantrefusal"
	"ptah.run/engine/builtin/internal/dialects/internal/nodedispatch"
	"ptah.run/engine/builtin/internal/dialects/internal/viewbody"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/notnullfill"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/pgidentity"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgprivilege"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/rlspolicy"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/routineproperties"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

// Renderer provides PostgreSQL-specific SQL rendering
type Renderer struct {
	// currentEnums stores enum names available in the current rendering context
	currentEnums []string
	dialect      string
	dialectUpper string
	caps         capability.Capabilities
	w            bufwriter.Writer
	// sink receives a record for each declaration this target does not emit.
	// It is nil unless a caller asked for the report, and a nil sink drops
	// what it is given, so rendering costs nothing when nobody is listening.
	sink *renderdiag.Sink
	// owners is what this target's feature owners render; see [Owners].
	owners Owners
}

// ReportOmissionsTo directs this renderer's omission records to sink.
//
// The ordered-render path builds a renderer per statement, so the sink outlives
// the renderer rather than the other way round; that is what lets one report
// span a schema without any state surviving a statement.
func (r *Renderer) ReportOmissionsTo(sink *renderdiag.Sink) {
	r.sink = sink
}

func (r *Renderer) renderUpsert(_ *ast.UpsertNode) error {
	return unsupportedFeaturef("upsert rendering is not implemented for %s", r.dialect)
}

func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	// Build DROP INDEX statement for PostgreSQL
	var parts []string
	parts = append(parts, "DROP INDEX")

	// CONCURRENTLY precedes IF EXISTS in PostgreSQL's grammar:
	// DROP INDEX CONCURRENTLY [ IF EXISTS ] name.
	if node.Concurrently && r.capabilities().Has(capability.DropIndexConcurrently) {
		parts = append(parts, "CONCURRENTLY")
	}

	if node.IfExists && r.capabilities().Has(capability.DropIndexIfExists) {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, r.qualifiedIndexTarget(node.Table, node.Name))

	if node.Cascade {
		parts = append(parts, "CASCADE")
	}

	sql := strings.Join(parts, " ") + ";"

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	r.w.WriteLine(sql)
	return nil
}

// renderAlterIndex writes ALTER INDEX ... RENAME TO or ATTACH PARTITION. Ptah
// plans neither, so the node comes from parsed SQL, and only PostgreSQL's
// reading of the statement is measured: the other engines this renderer serves
// refuse it.
func (r *Renderer) renderAlterIndex(node *ast.AlterIndexNode) error {
	action := "RENAME TO " + node.NewName
	if node.AttachPartition != "" {
		action = "ATTACH PARTITION " + node.AttachPartition
	}
	if r.dialect != platform.Postgres {
		return fmt.Errorf("%w: %s: ALTER INDEX %s %s is written for PostgreSQL only",
			ptaherr.ErrUnsupportedFeature, r.dialect, node.Name, action)
	}
	if node.AttachPartition != "" {
		r.w.WriteLinef("ALTER INDEX %s ATTACH PARTITION %s;",
			r.escapeQualifiedIdentifier(node.Name), r.escapeQualifiedIdentifier(node.AttachPartition))
		return nil
	}
	guard := ""
	if node.IfExists {
		guard = "IF EXISTS "
	}
	r.w.WriteLinef("ALTER INDEX %s%s RENAME TO %s;",
		guard, r.escapeQualifiedIdentifier(node.Name), r.escapeIdentifier(node.NewName))
	return nil
}

// qualifiedIndexTarget spells an index the way a statement that names the index
// itself -- DROP INDEX, COMMENT ON INDEX -- has to spell it.
//
// An index lives in its table's namespace, so the qualifier is borrowed from the
// table rather than taken from the index name. CockroachDB does not address an
// index by a schema-qualified name at all; it addresses it as table@index.
func (r *Renderer) qualifiedIndexTarget(table, name string) string {
	if r.dialect == platform.CockroachDB && table != "" {
		return r.escapeQualifiedIdentifier(table) + "@" + r.escapeIdentifier(name)
	}
	if table == "" {
		// Only a statement read from SQL names no table, and then the index
		// name is the only place a qualifier can be: `DROP INDEX app.idx` puts
		// one there. Escaping it whole would emit "app.idx" as a single
		// identifier and name an index nobody created. See
		// [ast.DropIndexNode.Name].
		return r.escapeQualifiedIdentifier(name)
	}
	tableParts := sqlident.SplitQualified(table)
	if len(tableParts) < 2 {
		return r.escapeIdentifier(name)
	}
	schemaParts := tableParts[:len(tableParts)-1]
	return r.escapeQualifiedIdentifier(strings.Join(schemaParts, ".")) + "." + r.escapeIdentifier(name)
}

// renderCreateSchema renders a CREATE SCHEMA statement.
func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	// Only the MySQL family has a schema-level character set and collation, so
	// a declared one reaches the output nowhere here.
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CharsetProperty, node.Charset)
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CollateProperty, node.Collate)
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}
	schemaName := r.escapeIdentifier(node.Name)
	r.w.WriteLinef("CREATE SCHEMA%s %s;", guard, schemaName)
	if node.Comment == "" {
		return nil
	}
	// The comment is gated where the schema is not. Spanner takes the
	// `CREATE SCHEMA` and refuses the statement after it, so emitting both
	// unconditionally makes a migration that creates the schema fail on the
	// line below (stokaro/ptah#2651).
	//
	// Skipped rather than refused, and SAID rather than dropped: the schema is
	// what the author asked for and the comment is metadata the target cannot
	// hold, so the DDL carries a line naming what was left out.
	if r.refuses(capability.SchemaComments, "schema comment", node.Name) {
		return nil
	}
	r.w.WriteLinef("COMMENT ON SCHEMA %s IS %s;", schemaName, r.escapeValue(node.Comment))
	return nil
}

// renderCreateDatabase renders a CREATE DATABASE statement.
func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	if node.IfNotExists {
		return fmt.Errorf("create database if not exists is not supported in PostgreSQL")
	}
	r.w.WriteLinef("CREATE DATABASE %s;", r.escapeIdentifier(node.Name))
	return nil
}

// refusesUserType reports whether this target declines the kind the node
// carries, writing the named skip when it does.
func (r *Renderer) refusesUserType(node *ast.CreateTypeNode) bool {
	switch node.TypeDef.(type) {
	case *ast.EnumTypeDef:
		return r.refuses(capability.EnumCustomType, "enum type", node.Name)
	default:
		return false
	}
}

func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	// The node's comment is the type's own, written after the statement that
	// creates it.

	// The enum decides against its own key: a target that cannot hold the kind
	// names the omission before SQL, as every other object kind does, rather
	// than learning it from the server mid-apply (stokaro/ptah#1717).
	if r.refusesUserType(node) {
		return nil
	}

	// Handle different type definitions
	switch typeDef := node.TypeDef.(type) {
	case *ast.EnumTypeDef:
		// CREATE TYPE name AS ENUM (value1, value2, ...)
		values := make([]string, len(typeDef.Values))
		for i, value := range typeDef.Values {
			values[i] = r.escapeValue(value)
		}
		target := r.escapeQualifiedIdentifier(node.Name)
		r.w.WriteLinef("CREATE TYPE %s AS ENUM (%s);", target, strings.Join(values, ", "))
		r.writeCreatedObjectComment(ast.CommentedType, target, node.Name, node.Comment)

	default:
		return fmt.Errorf("unsupported type definition: %T", typeDef)
	}

	return nil
}

func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	// Process each operation
	for _, operation := range node.Operations {
		switch op := operation.(type) {
		case *ast.AddEnumValueOperation:
			// ALTER TYPE name ADD VALUE [IF NOT EXISTS] 'new_value' [BEFORE 'existing_value' | AFTER 'existing_value']
			guard := ""
			if op.IfNotExists {
				guard = "IF NOT EXISTS "
			}
			sql := fmt.Sprintf("ALTER TYPE %s ADD VALUE %s%s", r.escapeQualifiedIdentifier(node.Name), guard, r.escapeValue(op.Value))

			if op.Before != "" {
				sql += fmt.Sprintf(" BEFORE %s", r.escapeValue(op.Before))
			} else if op.After != "" {
				sql += fmt.Sprintf(" AFTER %s", r.escapeValue(op.After))
			}

			r.w.WriteLinef("%s;", sql)

		case *ast.RenameEnumValueOperation:
			// ALTER TYPE name RENAME VALUE 'old_value' TO 'new_value'
			r.w.WriteLinef("ALTER TYPE %s RENAME VALUE %s TO %s;",
				r.escapeQualifiedIdentifier(node.Name), r.escapeValue(op.OldValue), r.escapeValue(op.NewValue))

		case *ast.RenameTypeOperation:
			// ALTER TYPE name RENAME TO new_name
			r.w.WriteLinef("ALTER TYPE %s RENAME TO %s;", r.escapeQualifiedIdentifier(node.Name), r.escapeIdentifier(op.NewName))

		default:
			return fmt.Errorf("unsupported alter type operation: %T", operation)
		}
	}

	return nil
}

// New creates a new PostgreSQL renderer
func New() *Renderer {
	return NewWithCapabilities(capability.Postgres17(), platform.Postgres)
}

// NewWithCapabilities creates a PostgreSQL-family renderer configured for a
// concrete target capability set. The dialect label controls diagnostics and
// GetDialect output; SQL emission is controlled by caps.
func NewWithCapabilities(caps capability.Capabilities, dialect string) *Renderer {
	normalized := platform.NormalizeDialect(dialect)
	if normalized == "" {
		normalized = platform.Postgres
	}
	return &Renderer{
		currentEnums: nil,
		dialect:      normalized,
		dialectUpper: strings.ToUpper(normalized),
		caps:         caps,
	}
}

func (r *Renderer) Dialect() string {
	return r.dialect
}

func (r *Renderer) capabilities() capability.Capabilities {
	return r.caps
}

func (r *Renderer) Reset() {
	r.w.Reset()
}

func (r *Renderer) Output() string {
	return r.w.Output()
}

// Render renders an AST node to SQL and returns the result
func (r *Renderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := node.Accept(r); err != nil {
		return "", err
	}
	return r.Output(), nil
}

// VisitNode renders node.
//
// The switch is the renderer's whole decision table, and every concrete node
// kind appears in it as a named case. A visitor interface with one method
// cannot ask which kinds a renderer answers, so
// [ptah.run/internal/astrouteguard] asks: it reads these cases and fails the
// build when a kind is missing from them. A bare default arm would answer that
// question with silence, so the default arm here names the concrete type and
// never returns nil -- a node that produces no output and no error cannot be
// told apart from one this target skips on purpose.
//
// The table says which handler owns a kind, never what a target does with it.
// One Renderer serves PostgreSQL, CockroachDB and YugabyteDB, and where they
// differ the handler reads the capability set, writes the skip comment and
// records the omission. Lifting that decision into the switch would give one
// kind three answers and leave the table unable
// to state any of them.
//
// The last case is the fragments. An alter operation, a type definition and a
// type operation have no object of their own: the ALTER or CREATE that carries
// one names the table or the type, and that statement's handler renders the
// fragment inside it, so a fragment arriving alone is a caller error. A nil
// node and a non-nil interface holding a nil pointer are the same mistake and
// get the same error ahead of the switch, because a handler reached with either
// dereferences it.
//
//nolint:gocyclo // One arm per node kind is the point: astrouteguard reads the arms out of this function body, so moving them into helpers would hide what the gate measures.
func (r *Renderer) VisitNode(node ast.Node) error {
	if nodedispatch.IsAbsent(node) {
		return fmt.Errorf("%w: %s: cannot render a nil AST node",
			ptaherr.ErrInvalidSchemaDiff, r.dialect)
	}

	switch n := node.(type) {
	// Schemas, tables and what a table is made of.
	case *ast.CreateSchemaNode:
		return r.renderCreateSchema(n)
	case *ast.CreateDatabaseNode:
		return r.renderCreateDatabase(n)
	case *ast.CreateTableNode:
		return r.renderCreateTable(n)
	case *ast.AlterTableNode:
		if err := r.prepareAlterExtensions(n); err != nil {
			return err
		}
		return r.renderAlterTable(n)
	case *ast.DropTableNode:
		return r.renderDropTable(n)
	case *ast.ColumnNode:
		return r.renderColumnNode(n)
	case *ast.ConstraintNode:
		return r.renderConstraintNode(n)
	case *ast.IndexNode:
		return r.renderIndex(n)
	case *ast.DropIndexNode:
		return r.renderDropIndex(n)
	case *ast.AlterIndexNode:
		return r.renderAlterIndex(n)
	case *ast.CommentNode:
		return r.renderComment(n)
	case *ast.ObjectCommentNode:
		return r.renderObjectComment(n)

	// User-defined types.
	case *ast.EnumNode:
		return r.renderEnum(n)
	case *ast.CreateTypeNode:
		return r.renderCreateType(n)
	case *ast.AlterTypeNode:
		return r.renderAlterType(n)
	case *ast.DropTypeNode:
		return r.renderDropType(n)

	// Views and materialized views.
	case *ast.CreateViewNode:
		return r.renderCreateView(n)
	case *ast.DropViewNode:
		return r.renderDropView(n)
	case *ast.CreateMaterializedViewNode:
		return r.renderCreateMaterializedView(n)
	case *ast.DropMaterializedViewNode:
		return r.renderDropMaterializedView(n)
	case *ast.RefreshMaterializedViewNode:
		return r.renderRefreshMaterializedView(n)
	case *ast.AlterViewOptionsNode:
		return r.renderAlterViewOptions(n)
	case *ast.AlterOwnerNode:
		return r.renderAlterOwner(n)

	// Functions and triggers.
	case *ast.CreateFunctionNode:
		return r.renderCreateFunction(n)
	case *ast.DropFunctionNode:
		return r.renderDropFunction(n)
	case *ast.CreateTriggerNode:
		return r.renderCreateTrigger(n)
	case *ast.DropTriggerNode:
		return r.renderDropTrigger(n)

	// Sequences.
	case *ast.CreateSequenceNode:
		return r.renderCreateSequence(n)
	case *ast.AlterSequenceNode:
		return r.renderAlterSequence(n)
	case *ast.DropSequenceNode:
		return r.renderDropSequence(n)
	case *ast.AlterSerialSequenceNode:
		return nodedispatch.RefuseSerialSequence(r.dialect, n)
	// Roles, privileges and row-level security.
	case *ast.CreateRoleNode:
		return r.renderCreateRole(n)
	case *ast.AlterRoleNode:
		return r.renderAlterRole(n)
	case *ast.DropRoleNode:
		return r.renderDropRole(n)
	case *ast.GrantPrivilegeNode:
		return r.renderGrantPrivilege(n)
	case *ast.RevokePrivilegeNode:
		return r.renderRevokePrivilege(n)
	case *ast.DenyPrivilegeNode:
		return nodedispatch.RefuseDeny(r.dialect, n)
	case *ast.GrantRoleMembershipNode:
		return r.renderGrantRoleMembership(n)
	case *ast.RevokeRoleMembershipNode:
		return r.renderRevokeRoleMembership(n)
	case *ast.CreatePolicyNode:
		return r.renderCreatePolicy(n)
	case *ast.DropPolicyNode:
		return r.renderDropPolicy(n)
	case *ast.AlterTableEnableRLSNode:
		return r.renderAlterTableEnableRLS(n)
	case *ast.AlterTableDisableRLSNode:
		return r.renderAlterTableDisableRLS(n)
	case *ast.AlterTableForceRLSNode:
		return r.renderAlterTableForceRLS(n)

	// Objects another engine owns. Each handler writes the skip comment and
	// records the omission rather than failing, so the declaration is reported
	// instead of dropped.

	// Statements carried as text. A routine node holds the whole executable
	// statement beside the metadata the SQL parser recovered from it, and the
	// renderer has no structured spelling for a routine body, so the text is
	// what it emits.
	case *ast.RawSQLNode:
		return r.renderRawSQL(n)
	case *ast.RoutineNode:
		return r.renderRoutineSQL(n.SQL)
	case *ast.OpaqueRoutineNode:
		return r.renderRoutineSQL(n.SQL)
	case *ast.DoBlockNode:
		return r.renderRoutineSQL(n.SQL)

	// Data manipulation, which this renderer does not generate.
	case *ast.UpsertNode:
		return r.renderUpsert(n)

	// A list of statements.
	case *ast.ExtensionStatement, *ast.ExtensionAlterOperation:
		return r.renderExtensionNode(node)
	case *ast.StatementList:
		return r.renderStatementList(n)

	// The fragments. An alter operation, a type definition and a type
	// operation have no table or type name of their own: the ALTER or CREATE
	// that carries one names the object, and that statement's handler renders
	// the fragment inside it.
	case *ast.AddColumnOperation,
		*ast.AddConstraintOperation,
		*ast.ValidateConstraintOperation,
		*ast.AlterConstraintOperation,
		*ast.DisableConstraintOperation,
		*ast.AddEnumValueOperation,
		*ast.AddIndexOperation,
		*ast.AlterGeneratedColumnExpressionOperation,
		*ast.AlterColumnOperation,
		*ast.DropColumnOperation,
		*ast.DropConstraintOperation,
		*ast.EnumTypeDef,
		*ast.ModifyColumnOperation,
		*ast.RenameColumnOperation,
		*ast.RenameConstraintOperation,
		*ast.RenameIndexOperation,
		*ast.AlterIndexVisibilityOperation,
		*ast.ReplaceIndexOperation,
		*ast.RenameEnumValueOperation,
		*ast.RenameTableOperation,
		*ast.RenameTypeOperation,
		*ast.SetCommentOperation,
		*ast.SetTableCollationOperation,
		*ast.SetConstraintCommentOperation:
		return r.nodeNeedsParent(node)

	default:
		return r.unknownNode(node)
	}
}

// renderRoutineSQL emits a routine statement the SQL parser produced.
//
// The parser keeps a routine's name, parameters and body as fields on the node,
// and it keeps the statement it read alongside them. A caller that wants the
// structure reads the node; a caller that wants DDL gets the statement back
// unchanged, which is the only spelling that survives every routine language a
// PostgreSQL server accepts.
func (r *Renderer) renderRoutineSQL(sql string) error {
	return r.renderRawSQL(&ast.RawSQLNode{SQL: sql})
}

// renderStatementList renders every statement in the list, in order.
//
// The first failure stops the walk, so a list whose last statement is
// unrenderable leaves a prefix in the buffer; every entry point returns the
// error and no output, which is what keeps that prefix from reaching a caller.
// The renderer core prepares and splits a top-level list before it reaches a
// dialect, so what arrives here is a list another node holds.
func (r *Renderer) renderStatementList(list *ast.StatementList) error {
	for index, statement := range list.Statements {
		if err := r.VisitNode(statement); err != nil {
			return fmt.Errorf("rendering statement %d of %d: %w", index+1, len(list.Statements), err)
		}
	}
	return nil
}

// nodeNeedsParent refuses a node that is part of a statement rather than one.
//
// Rendering nothing would be the wrong answer twice over: the caller asked for
// DDL and would receive an empty string, and the renderer would be unable to
// tell that outcome apart from an object it skipped on purpose.
func (r *Renderer) nodeNeedsParent(node ast.Node) error {
	return fmt.Errorf("%w: %s: %T is rendered by the statement that carries it, not on its own",
		ptaherr.ErrInvalidSchemaDiff, r.dialect, node)
}

// unknownNode refuses a node kind this renderer has no arm for.
//
// It names the concrete type, because a reader has to know which kind went
// unanswered, and [ptah.run/internal/astrouteguard] is what keeps this arm
// unreachable for a kind that exists.
func (r *Renderer) unknownNode(node ast.Node) error {
	return fmt.Errorf("%w: %s: no rendering rule for %T",
		ptaherr.ErrInvalidSchemaDiff, r.dialect, node)
}

// escapeValue properly escapes a string value for use in SQL
func (r *Renderer) escapeValue(value string) string {
	// Escape single quotes by doubling them (PostgreSQL standard)
	escaped := strings.ReplaceAll(value, "'", "''")
	return "'" + escaped + "'"
}

// renderDefaultLiteral quotes value only when it is not already written as a
// literal. A default reaches the renderer either bare, the way a struct tag
// supplies it, or already quoted, the way the SQL parser read it; escaping the
// second form a second time changes the value it stands for. See the defaultlit
// package.
func (r *Renderer) renderDefaultLiteral(value string) string {
	return defaultlit.Render(value, r.escapeValue)
}

// renderTypedDefaultLiteral renders a default in the form the column's own type
// takes, which for a number or a boolean is no quotes at all; see
// [defaultlit.Typed], which a feature owner rendering a default calls too.
func (r *Renderer) renderTypedDefaultLiteral(columnType, value string) string {
	return defaultlit.Typed(columnType, value, r.escapeValue)
}

// escapeIdentifier quotes one stored name. A quote character the name holds is
// part of the name and is doubled, never removed (stokaro/ptah#7752).
func (r *Renderer) escapeIdentifier(identifier string) string {
	return sqlident.Quote(r.dialect, identifier)
}

// escapeQualifiedIdentifier is [sqlident.QuotePostgresQualified], which an
// owner rendering a statement about the same table calls too, so the two
// cannot spell one name two ways.
func (r *Renderer) escapeQualifiedIdentifier(identifier string) string {
	return sqlident.QuotePostgresQualified(identifier)
}

func (r *Renderer) escapeIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = r.escapeIdentifier(identifier)
	}
	return escaped
}

func (r *Renderer) escapeQualifiedIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = r.escapeQualifiedIdentifier(identifier)
	}
	return escaped
}

func (r *Renderer) escapeFunctionSignature(name, parameters string) string {
	signature := r.escapeQualifiedIdentifier(name)
	if parameters == "" {
		return signature + "()"
	}
	return signature + "(" + parameters + ")"
}

func (r *Renderer) escapeRoleTarget(role string) string {
	if pgprivilege.RoleKeyword(role) {
		return role
	}
	return r.escapeIdentifier(role)
}

func (r *Renderer) escapeRoleTargetList(roles string) string {
	parts := strings.Split(roles, ",")
	for i, role := range parts {
		parts[i] = r.escapeRoleTarget(strings.TrimSpace(role))
	}
	return strings.Join(parts, ", ")
}

// GetDialect returns the database dialect (alias for Dialect for compatibility)
func (r *Renderer) GetDialect() string {
	return r.Dialect()
}

// GetOutput returns the current generated SQL output (alias for Output for compatibility)
func (r *Renderer) GetOutput() string {
	return r.Output()
}

// renderCreateTable renders CREATE TABLE with PostgreSQL-specific handling
func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	prefix, facets, err := r.tablePrefix(node)
	if err != nil {
		return err
	}
	local := *node
	local.Facets = facets
	// A clause that takes the place of the column list leaves the columns nothing
	// to say: a declaration read from a database still holds the ones the catalog
	// listed, and they belong to what defines the table.
	definition, err := r.renderOwnedTableDefinition(&local)
	if err != nil {
		return err
	}
	if definition != "" {
		local.Columns, local.Elements = nil, nil
	}
	node = &local
	r.recordLostColumnProperties(node)
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}

	if node.SelectBody != "" {
		return r.visitCreateTableAsSelect(node, guard, prefix)
	}

	// The lines are rendered before the CREATE TABLE header so that a foreign
	// key this target cannot host is named on its own line rather than left as
	// a hole in the column list.
	source, sourceComments, err := r.renderSourceTableConstraints(node)
	if err != nil {
		return err
	}
	lines, refused, err := r.renderCreateTableLines(node, source)
	if err != nil {
		return err
	}
	owned, err := r.renderOwnedTableObjects(node)
	if err != nil {
		return err
	}
	for _, name := range refused {
		r.writeObjectSkipped(foreignKeyConstraintKind, name)
	}
	r.writeTableOptionsSkipped(node.Name, node.Options)

	if definition != "" {
		r.w.Writef("CREATE%s TABLE%s %s%s", prefix, guard, r.escapeQualifiedIdentifier(node.Name), definition)
	} else {
		r.w.WriteLinef("CREATE%s TABLE%s %s (", prefix, guard, r.escapeQualifiedIdentifier(node.Name))
		for i, line := range lines {
			if i == len(lines)-1 {
				r.w.WriteLine(line) // Last line without comma
			} else {
				r.w.WriteLinef("%s,", line)
			}
		}

		r.w.Write(")")
	}

	// An owned table clause takes this position: CockroachDB row-level TTL as
	// a WITH clause of storage parameters. The table options the node carries
	// are named above the statement instead, because this target renders none
	// of them (see writeTableOptionsSkipped). The owner refuses a target
	// without the capability rather than letting the clause drop
	// (stokaro/ptah#1027, stokaro/ptah#2236).
	following, storageFacets, err := r.lowerTableFacets(node)
	if err != nil {
		return err
	}
	storage, err := r.renderOwnedTableStorage(node, storageFacets)
	if err != nil {
		return err
	}
	r.w.Write(storage)

	// The author's own raw tail closes the statement. It goes last because it
	// is unparsed text: nothing here knows which clause it is, so there is no
	// position to interleave it with (stokaro/ptah#2590).
	ddlparts.CustomSQL(&r.w, node)

	r.w.WriteLine(";")
	r.w.WriteLine("")
	// With no column list to hold them, a partition's own check or key is a statement
	// of its own, as a document declares one.
	if definition != "" {
		for _, line := range lines {
			r.w.WriteLinef("ALTER TABLE %s ADD %s;", r.escapeQualifiedIdentifier(node.Name), strings.TrimSpace(line))
		}
	}
	r.renderTableComments(node)
	for _, statement := range append(owned, sourceComments...) {
		r.w.WriteLine(statement)
	}

	return r.renderFacetStatements(following)
}

// renderTableComments writes the comments a table and its columns carry.
//
// PostgreSQL has no inline COMMENT clause -- MySQL does, which is why the
// MySQL renderer needs none of this -- so a comment is its own statement and
// has to follow the table that owns it.
//
// Without them `schema inspect` describes a commented database, the document
// carries the comment, and applying it produces a database with no comments on
// it -- silently, because the comparison reads both sides the same way and
// answers `Schema is synced` (stokaro/ptah#2101).
func (r *Renderer) renderTableComments(node *ast.CreateTableNode) {
	table := r.escapeQualifiedIdentifier(node.Name)
	if node.Comment != "" {
		r.w.WriteLinef("COMMENT ON TABLE %s IS %s;", table, r.escapeValue(node.Comment))
	}
	for _, column := range node.Columns {
		if column.Comment == "" {
			continue
		}
		r.w.WriteLinef("COMMENT ON COLUMN %s.%s IS %s;",
			table, r.escapeIdentifier(column.Name), r.escapeValue(column.Comment))
	}
	for _, constraint := range node.Constraints {
		r.writeConstraintComment(node.Name, constraint)
	}
	if node.Comment != "" ||
		slices.ContainsFunc(node.Columns, columnHasComment) ||
		slices.ContainsFunc(node.Constraints, constraintHasComment) {
		r.w.WriteLine("")
	}
}

// columnHasComment reports whether a column carries one, for the blank line the
// block above ends with.
func columnHasComment(column *ast.ColumnNode) bool {
	return column.Comment != ""
}

// writeConstraintComment writes COMMENT ON CONSTRAINT for a constraint that
// carries one, and nothing for a constraint that does not.
func (r *Renderer) writeConstraintComment(table string, constraint *ast.ConstraintNode) {
	if constraint == nil || !constraintHasComment(constraint) {
		return
	}
	r.writeSetConstraintComment(table, constraint.Name, constraint.Comment)
}

// writeSetConstraintComment sets the comment of one constraint of table, with
// NULL for none, or names the comment it left out where the target does not
// store a constraint's comment. The Spanner interface answers `Unknown
// statement` to COMMENT ON CONSTRAINT, so writing it there would fail the
// whole plan for a comment (stokaro/ptah#3678).
func (r *Renderer) writeSetConstraintComment(table, constraint, comment string) {
	if r.refuses(capability.ConstraintComments, "constraint comment", constraint+" on "+table) {
		return
	}
	r.w.WriteLinef("COMMENT ON CONSTRAINT %s ON %s IS %s;",
		r.escapeIdentifier(constraint),
		r.escapeQualifiedIdentifier(table),
		r.commentLiteral(comment))
}

// constraintHasComment reports whether a constraint carries one that can be
// addressed.
//
// COMMENT ON CONSTRAINT names the constraint, so an unnamed one has nothing to
// address and is skipped rather than guessed at: the server's generated name is
// not knowable from here, and a comment written onto the wrong constraint is
// worse than one not written at all.
func constraintHasComment(constraint *ast.ConstraintNode) bool {
	return constraint.Comment != "" && constraint.Name != ""
}

func (r *Renderer) visitCreateTableAsSelect(node *ast.CreateTableNode, guard, prefix string) error {
	if len(node.Columns) > 0 || len(node.Constraints) > 0 {
		return fmt.Errorf("postgres: create table as select with explicit column definitions is not supported")
	}

	r.w.Writef("CREATE%s TABLE%s %s", prefix, guard, r.escapeQualifiedIdentifier(node.Name))
	// A raw tail belongs to the table, so it precedes the AS the query hangs
	// off. No producer builds a node carrying both today, and writing it here
	// is what keeps that from becoming a silent drop if one does.
	ddlparts.CustomSQL(&r.w, node)
	r.w.WriteLine(" AS")
	r.w.WriteLine(strings.TrimSpace(node.SelectBody))
	r.w.WriteLine(";")
	r.w.WriteLine("")
	return nil
}

// renderCreateTableLines renders the body of a CREATE TABLE and, separately,
// the identities of the foreign keys this target cannot host. The caller names
// those on their own lines; returning them rather than writing them keeps the
// skip comments out of the parenthesized column list.
func (r *Renderer) renderCreateTableLines(node *ast.CreateTableNode, owned []string) (lines, refused []string, err error) {
	positions := make(map[any]int)
	lines = make([]string, 0, len(node.Columns)+len(node.Constraints)+len(owned))
	for _, column := range node.Columns {
		line, err := r.renderColumn(r.withoutDefaultNotNullName(node.Name, column))
		if err != nil {
			return nil, nil, fmt.Errorf("error rendering column %s: %w", column.Name, err)
		}
		positions[column] = len(lines)
		lines = append(lines, line)
	}

	for _, constraint := range node.Constraints {
		line, err := r.renderConstraint(constraint)
		if err != nil {
			return nil, nil, fmt.Errorf("error rendering constraint: %w", err)
		}
		if line == "" {
			refused = append(refused, foreignKeyIdentity(constraint))
			continue
		}
		positions[constraint] = len(lines)
		lines = append(lines, line)
	}

	for i, line := range owned {
		positions[node.OwnedConstraints[i]] = len(lines)
		lines = append(lines, line)
	}
	return r.appendColumnForeignKeyLines(orderedTableBody(node.Elements, lines, positions), refused, node.Columns)
}

func (r *Renderer) appendColumnForeignKeyLines(
	lines, refused []string,
	columns []*ast.ColumnNode,
) (outLines, outRefused []string, err error) {
	for _, column := range columns {
		if column.ForeignKey == nil {
			continue
		}
		constraint := columnForeignKeyConstraint(column)
		line, err := r.renderConstraint(constraint)
		if err != nil {
			return nil, nil, fmt.Errorf("error rendering foreign key constraint: %w", err)
		}
		// Appending an empty line here anyway puts a blank entry between two
		// commas inside the column list of a target that cannot host foreign
		// keys.
		if line == "" {
			refused = append(refused, foreignKeyIdentity(constraint))
			continue
		}
		lines = append(lines, line)
	}
	return lines, refused, nil
}

// columnForeignKeyConstraint is the table constraint a column's foreign key is
// written as. The whole reference is carried: a copy that picked fields left
// the MATCH type, enforcement and deferral behind, and the key was built
// without them.
func columnForeignKeyConstraint(column *ast.ColumnNode) *ast.ConstraintNode {
	reference := *column.ForeignKey
	reference.Columns = slices.Clone(column.ForeignKey.Columns)
	return &ast.ConstraintNode{
		Type:      ast.ForeignKeyConstraint,
		Name:      reference.Name,
		Columns:   []string{column.Name},
		Reference: &reference,
		Facets:    reference.Facets,
	}
}

// notEnforcedClauses is the clause that follows a constraint, keyed by whether it is
// NOT ENFORCED: kept by the server and not checked.
var notEnforcedClauses = map[bool]string{true: " NOT ENFORCED", false: ""}

// writeAddConstraint writes one ALTER TABLE ... ADD CONSTRAINT and the comment
// that belongs to it.
func (r *Renderer) writeAddConstraint(table string, constraint *ast.ConstraintNode) error {
	return r.writeAddConstraintAfter(table, "", constraint)
}

// writeAddConstraintAfter is [Renderer.writeAddConstraint] with the clauses ahead
// of ADD in the same statement.
func (r *Renderer) writeAddConstraintAfter(table, ahead string, constraint *ast.ConstraintNode) error {
	constraintLine, err := r.renderConstraint(constraint)
	if err != nil {
		return fmt.Errorf("error rendering add constraint: %w", err)
	}
	if constraintLine == "" {
		r.writeObjectSkipped(foreignKeyConstraintKind, foreignKeyIdentity(constraint))
		return nil
	}
	// Remove the leading spaces from constraint rendering for ALTER
	constraintLine = strings.TrimPrefix(constraintLine, "  ")
	separator := " "
	if constraint.Reference != nil && constraint.Reference.CatalogOrder {
		separator = "\n"
	}
	r.w.WriteLinef("ALTER TABLE %s %sADD%s%s%s;",
		r.escapeQualifiedIdentifier(table), ahead, separator, constraintLine, r.notValidClause(constraint))
	// The comment is a separate statement here for the same reason it is after
	// CREATE TABLE, and it has to be written on BOTH paths. Measured on
	// PostgreSQL 18: `schema apply` reaches an existing table through ALTER
	// rather than CREATE, so a fix that taught only the CREATE path left the
	// comment out of every applied database while `schema render` printed it.
	r.writeConstraintComment(table, constraint)
	return nil
}

// notValidClause renders the ` NOT VALID` suffix an added constraint asks for,
// and is empty when it asks for nothing.
//
// Adding a constraint NOT VALID leaves the rows already in the table
// unchecked, so it is half of a pair: the other half is a
// [ast.ValidateConstraintOperation] in a later transaction, whose scan takes a
// weaker lock than the one the plain ADD CONSTRAINT holds. A target without
// the grammar records the loss and writes the plain form, which is correct and
// takes the stronger lock.
func (r *Renderer) notValidClause(constraint *ast.ConstraintNode) string {
	if constraint == nil || !constraint.NotValid {
		return ""
	}
	if !r.capabilities().Has(capability.AddConstraintNotValid) {
		r.sink.RecordLostUnvalidatedConstraint(constraint.Name)
		return ""
	}
	return " NOT VALID"
}

// addColumnClause is the ADD COLUMN keyword pair, guarded when the operation
// asks for IF NOT EXISTS.
func addColumnClause(op *ast.AddColumnOperation) string {
	if op.IfNotExists {
		return "ADD COLUMN IF NOT EXISTS"
	}
	return "ADD COLUMN"
}

// primaryKeyReplacement is the two operations of a node that replaces a primary
// key in one statement: a constraint's drop and the key's addition. Every other node
// writes a statement for each operation. CockroachDB takes a key's drop only in the
// statement that adds the next one.
func primaryKeyReplacement(node *ast.AlterTableNode) (*ast.DropConstraintOperation, *ast.AddConstraintOperation, bool) {
	if len(node.Operations) != 2 {
		return nil, nil, false
	}
	drop, drops := node.Operations[0].(*ast.DropConstraintOperation)
	add, adds := node.Operations[1].(*ast.AddConstraintOperation)
	return drop, add, drops && adds && add.Constraint != nil && add.Constraint.Type == ast.PrimaryKeyConstraint
}

// addedColumnPrimaryKey is the PostgreSQL planner's column followed by its
// single-column key. Both clauses belong to one ALTER TABLE statement.
func addedColumnPrimaryKey(node *ast.AlterTableNode) (*ast.AddColumnOperation, *ast.ConstraintNode, bool) {
	if len(node.Operations) != 2 {
		return nil, nil, false
	}
	column, addsColumn := node.Operations[0].(*ast.AddColumnOperation)
	add, addsKey := node.Operations[1].(*ast.AddConstraintOperation)
	if !addsColumn || !addsKey || column.Column == nil || column.IfNotExists || column.Column.Primary || add.Constraint == nil ||
		add.Constraint.Type != ast.PrimaryKeyConstraint || len(add.Constraint.Columns) != 1 ||
		add.Constraint.Columns[0] != column.Column.Name {
		return nil, nil, false
	}
	return column, add.Constraint, true
}

// renderAlterTable renders PostgreSQL-specific ALTER TABLE statements
func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	if drop, add, replaces := primaryKeyReplacement(node); replaces {
		if err := r.writeAddConstraintAfter(node.Name, fmt.Sprintf("DROP CONSTRAINT %s, ", r.escapeIdentifier(drop.ConstraintName)), add.Constraint); err != nil {
			return err
		}
		r.w.WriteLine("")
		return nil
	}
	if column, key, addsKey := addedColumnPrimaryKey(node); addsKey && r.dialect == platform.Postgres {
		r.recordColumnOmissions(node.Name, column.Column)
		if err := r.writeAddColumnWithPrimaryKey(node.Name, column, key); err != nil {
			return err
		}
		r.w.WriteLine("")
		return nil
	}
	prefix := "ALTER TABLE " + r.escapeQualifiedIdentifier(node.Name) + " "
	return r.w.WriteAlterTable(node, prefix, r.dialect, r.capabilities(), func(operations []ast.AlterOperation) error {
		return r.renderAlterTableStatements(node, operations)
	})
}

// renderAlterTableStatements writes a statement for each of operations.
func (r *Renderer) renderAlterTableStatements(node *ast.AlterTableNode, operations []ast.AlterOperation) error {
	for _, operation := range operations {
		switch op := operation.(type) {
		case *ast.AddColumnOperation:
			r.recordColumnOmissions(node.Name, op.Column)
			if err := r.writeAddColumn(node.Name, op); err != nil {
				return err
			}
		case *ast.AddConstraintOperation:
			if err := r.writeAddConstraint(node.Name, op.Constraint); err != nil {
				return err
			}
		case *ast.ValidateConstraintOperation:
			r.w.WriteLinef("ALTER TABLE %s VALIDATE CONSTRAINT %s;",
				r.escapeQualifiedIdentifier(node.Name), r.escapeIdentifier(op.ConstraintName))
		case *ast.AlterConstraintOperation:
			r.w.WriteLinef("%s;", alterConstraintSQL(r, node.Name, op))
		case *ast.DropConstraintOperation:
			dropSQL := fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT", r.escapeQualifiedIdentifier(node.Name))
			if op.IfExists {
				dropSQL += " IF EXISTS"
			}
			dropSQL += fmt.Sprintf(" %s", r.escapeIdentifier(op.ConstraintName))
			r.w.WriteLinef("%s;", dropSQL)
		case *ast.DropColumnOperation, *ast.AlterColumnOperation, *ast.ModifyColumnOperation:
			// One arm for the three, so this switch keeps its complexity
			// budget; writeColumnOperation re-selects between them.
			if err := r.writeColumnOperation(node.Name, operation); err != nil {
				return err
			}
		case *ast.AlterGeneratedColumnExpressionOperation:
			if !r.capabilities().Has(capability.AlterGeneratedColumnExpression) {
				// Name the capability, not the version. The gate is the
				// capability set, and the set says no on targets whose version
				// number says nothing about it: a PostgreSQL-compatible engine,
				// a managed provider that withholds the statement, a preset
				// composed with .With(..., false). The release that added it
				// stays in the sentence as the reason, not as the verdict.
				r.w.WriteLinef(
					"-- %s: ALTER COLUMN SET EXPRESSION requires target capability %s, unavailable on this target (PostgreSQL added it in 17); generated column %q was not changed.",
					r.dialectUpper,
					capability.AlterGeneratedColumnExpression,
					op.ColumnName,
				)
				continue
			}
			expression := strings.TrimSpace(op.Expression)
			if expression == "" {
				return fmt.Errorf("postgres: generated column %q has empty expression", op.ColumnName)
			}
			r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s SET EXPRESSION AS (%s);",
				r.escapeQualifiedIdentifier(node.Name),
				r.escapeIdentifier(op.ColumnName),
				expression,
			)
		case *ast.RenameColumnOperation, *ast.RenameTableOperation:
			// Both renames share one arm so this switch keeps its complexity
			// budget; writeRename re-selects between them.
			r.writeRename(node, operation)
		case *ast.ExtensionAlterOperation:
			// An owned operation, such as CockroachDB row-level TTL, is
			// rendered by its owner
			// (stokaro/ptah#1027, stokaro/ptah#2236).
			if err := r.writeExtensionOperation(node, op); err != nil {
				return err
			}
		case *ast.SetCommentOperation, *ast.SetConstraintCommentOperation, *ast.RenameConstraintOperation,
			*ast.AlterIndexVisibilityOperation:
			// Each renders a complete statement of its own rather than an
			// ALTER TABLE clause, and they share one branch for the same reason
			// the row-expiry operations above do: this switch has a complexity
			// budget, and writeStandaloneOperation re-selects between them
			// (stokaro/ptah#2161).
			if err := r.writeStandaloneOperation(node.Name, operation); err != nil {
				return err
			}
		default:
			return unsupportedFeaturef("%s: this renderer has no ALTER TABLE spelling for %T", r.dialect, operation)
		}
	}

	r.w.WriteLine("")

	return nil
}

// writeColumnOperation renders a DROP COLUMN, one ALTER COLUMN action, or a
// MODIFY COLUMN in PostgreSQL's spelling.
func (r *Renderer) writeColumnOperation(tableName string, operation ast.AlterOperation) error {
	table := r.escapeQualifiedIdentifier(tableName)
	switch op := operation.(type) {
	case *ast.ModifyColumnOperation:
		// PostgreSQL uses different syntax for modifying columns
		return r.renderPostgreSQLModifyColumn(tableName, op)
	case *ast.DropColumnOperation:
		dropSQL := fmt.Sprintf("ALTER TABLE %s DROP COLUMN", table)
		if op.IfExists {
			dropSQL += " IF EXISTS"
		}
		dropSQL += " " + r.escapeIdentifier(op.ColumnName)
		if op.Cascade {
			dropSQL += " CASCADE"
		}
		r.w.WriteLinef("%s;", dropSQL)
	case *ast.AlterColumnOperation:
		if op.NotNullConstraintName != "" {
			r.w.WriteLinef("ALTER TABLE %s ADD CONSTRAINT %s NOT NULL %s;", table,
				r.escapeIdentifier(op.NotNullConstraintName), r.escapeIdentifier(op.ColumnName))
			return nil
		}
		if op.Action == ast.AlterColumnAddIdentity {
			return r.writeAddIdentity(table, op)
		}
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s %s;", table, r.escapeIdentifier(op.ColumnName), r.alterColumnAction(op))
	}
	return nil
}

// writeAddIdentity renders ADD GENERATED ... AS IDENTITY with the identity
// clause a column definition carries, its options as the operation holds them.
func (r *Renderer) writeAddIdentity(table string, op *ast.AlterColumnOperation) error {
	identity, err := r.renderIdentity(&ast.ColumnNode{
		IdentityGeneration: op.IdentityGeneration,
		IdentityStart:      op.IdentityStart,
		IdentityIncrement:  op.IdentityIncrement,
		IdentityOptions:    op.IdentityOptions,
	})
	if err != nil {
		return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s: %w", table, op.ColumnName, err)
	}
	r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s ADD %s;", table, r.escapeIdentifier(op.ColumnName), identity)
	return nil
}

// alterColumnAction spells the action of one ALTER COLUMN clause.
func (r *Renderer) alterColumnAction(op *ast.AlterColumnOperation) string {
	switch op.Action {
	case ast.AlterColumnSetDefault:
		if op.Default != nil && op.Default.HasLiteral() {
			return "SET DEFAULT " + r.renderDefaultLiteral(op.Default.Value)
		}
		if op.Default != nil {
			return "SET DEFAULT " + op.Default.Expression
		}
		return "DROP DEFAULT"
	case ast.AlterColumnSetType:
		clause := "TYPE " + op.Type
		if op.Using != "" {
			clause += " USING " + op.Using
		}
		return clause
	default:
		return string(op.Action)
	}
}

// writeRename renders either rename PostgreSQL accepts on ALTER TABLE.
//
// PostgreSQL has supported `ALTER TABLE x RENAME COLUMN old TO new` for a long
// time, so both forms are emitted unconditionally.
func (r *Renderer) writeRename(node *ast.AlterTableNode, operation ast.AlterOperation) {
	table := r.escapeQualifiedIdentifier(node.Name)
	switch op := operation.(type) {
	case *ast.RenameColumnOperation:
		r.w.WriteLinef("ALTER TABLE %s RENAME COLUMN %s TO %s;",
			table, r.escapeIdentifier(op.OldName), r.escapeIdentifier(op.NewName))
	case *ast.RenameTableOperation:
		r.w.WriteLinef("ALTER TABLE %s RENAME TO %s;", table, r.escapeIdentifier(op.NewName))
	}
}

// writeSetComment renders a comment transition as PostgreSQL spells it: a
// statement of its own, outside ALTER TABLE.
//
// An empty comment becomes `IS NULL` rather than `IS ”`. PostgreSQL stores
// them the same way, but only NULL is what the catalog reports for an object
// with no comment, so writing the empty string would leave a comment the
// reader brings back as absent and the comparison plans again on every run
// (stokaro/ptah#2168).
func (r *Renderer) writeSetComment(table string, op *ast.SetCommentOperation) {
	target := r.escapeQualifiedIdentifier(table)
	kind := "TABLE"
	if op.Column != "" {
		kind = "COLUMN"
		target += "." + r.escapeIdentifier(op.Column)
	}
	r.w.WriteLinef("COMMENT ON %s %s IS %s;", kind, target, r.commentLiteral(op.Comment))
}

// writeStandaloneOperation renders an operation that is a statement in its own
// right rather than a clause of the surrounding ALTER TABLE.
func (r *Renderer) writeStandaloneOperation(table string, operation ast.AlterOperation) error {
	switch op := operation.(type) {
	case *ast.SetCommentOperation:
		r.writeSetComment(table, op)
	case *ast.SetConstraintCommentOperation:
		r.writeSetConstraintComment(table, op.Constraint, op.Comment)
	case *ast.RenameConstraintOperation:
		r.writeRenameConstraint(table, op)
	case *ast.AlterIndexVisibilityOperation:
		return r.writeIndexVisibility(table, op)
	}
	return nil
}

// writeIndexVisibility shows or hides an index from the optimizer in place.
//
// CockroachDB is the one engine of this family with such an index, and it
// changes one with ALTER INDEX; `ALTER TABLE t ALTER INDEX k NOT VISIBLE`, the
// MySQL spelling, is a syntax error there. Measured on v26.3.2, `ALTER INDEX
// t@k NOT VISIBLE` and `ALTER INDEX t@k VISIBLE` each flip
// information_schema.statistics.is_visible. The renderer refuses the operation
// by [capability.InvisibleIndexes] before it reaches here on any other target.
func (r *Renderer) writeIndexVisibility(table string, op *ast.AlterIndexVisibilityOperation) error {
	if r.dialect != platform.CockroachDB {
		return fmt.Errorf("%w: %s: index %q cannot be shown or hidden from the optimizer on this engine",
			ptaherr.ErrUnsupportedFeature, r.dialect, op.IndexName)
	}
	r.w.WriteLinef("ALTER INDEX %s %s;", r.qualifiedIndexTarget(table, op.IndexName), indexVisibilityClauses[op.Invisible])
	return nil
}

// indexVisibilityClauses spell an index's visibility the way CockroachDB
// prints it back in SHOW CREATE TABLE and pg_get_indexdef, keyed by whether
// the index is hidden.
var indexVisibilityClauses = map[bool]string{true: "NOT VISIBLE", false: "VISIBLE"}

// writeRenameConstraint renames a constraint in place.
//
// One statement rather than a drop and an add, because for a NOT NULL the two
// are not equivalent: PostgreSQL generates a name for an unnamed one, so the
// re-add would land on the generated name rather than the declared one, and the
// column is momentarily nullable in between (stokaro/ptah#2161).
func (r *Renderer) writeRenameConstraint(table string, op *ast.RenameConstraintOperation) {
	r.w.WriteLinef("ALTER TABLE %s RENAME CONSTRAINT %s TO %s;",
		r.escapeQualifiedIdentifier(table),
		r.escapeIdentifier(op.From),
		r.escapeIdentifier(op.To))
}

// commentLiteral spells a comment for a COMMENT ON statement, with NULL for
// none.
func (r *Renderer) commentLiteral(comment string) string {
	if comment == "" {
		return "NULL"
	}
	return r.escapeValue(comment)
}

func (r *Renderer) renderColumnNode(node *ast.ColumnNode) error {
	// This is typically called from within other visitors
	// The actual rendering is done by RenderColumn
	return nil
}

func (r *Renderer) renderConstraintNode(node *ast.ConstraintNode) error {
	// This is typically called from within other visitors
	// The actual rendering is done by RenderConstraint
	return nil
}

func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	var parts []string

	parts = append(parts, "CREATE")

	if node.Unique {
		parts = append(parts, "UNIQUE")
	}
	if node.NullsDistinct != nil && !node.Unique {
		return fmt.Errorf("postgresql NULLS DISTINCT is only valid for unique indexes")
	}

	parts = append(parts, "INDEX")

	// CONCURRENTLY precedes IF NOT EXISTS in the PostgreSQL grammar:
	// CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] name ...
	//
	// CockroachDB is in this family and has neither capability,
	// so the declaration is recorded rather than dropped in silence: the
	// statement below is an ordinary CREATE INDEX whichever way this goes.
	if node.Concurrently {
		if r.capabilities().Has(capability.CreateIndexConcurrently) {
			parts = append(parts, "CONCURRENTLY")
		} else {
			r.sink.RecordLostConcurrentBuild(node.Name)
		}
	}

	if node.IfNotExists {
		parts = append(parts, "IF NOT EXISTS")
	}

	parts = append(parts, r.escapeIdentifier(node.Name))
	parts = append(parts, "ON")
	parts = append(parts, r.escapeQualifiedIdentifier(node.Table))

	// Add index type (USING clause) for PostgreSQL.
	//
	// The btree comparison is case-insensitive because the access method now
	// has two sources with different conventions: an annotation or HCL source
	// spells it BTREE/GIN, while the live-database reader reports pg_am.amname
	// verbatim, which PostgreSQL spells btree/gin. Both mean the default
	// method, and emitting "USING btree" for every introspected index would be
	// a gratuitous divergence from the pinned binary's output.
	if node.Type != "" && !strings.EqualFold(node.Type, "BTREE") {
		parts = append(parts, "USING")
		parts = append(parts, node.Type)
	}

	// Add columns with optional operator class
	columnSpecs, err := r.renderIndexKeys(node)
	if err != nil {
		return err
	}
	parts = append(parts, fmt.Sprintf("(%s)", strings.Join(columnSpecs, ", ")))

	if len(node.IncludeColumns) > 0 {
		parts = append(parts, fmt.Sprintf("INCLUDE (%s)", strings.Join(r.escapeIdentifierList(node.IncludeColumns), ", ")))
	}

	if node.NullsDistinct != nil {
		parts = append(parts, renderNullsDistinctClause(node.NullsDistinct))
	}

	if len(node.StorageParams) > 0 {
		storageParams, err := r.renderIndexStorageParams(node.StorageParams)
		if err != nil {
			return err
		}
		parts = append(parts, storageParams)
	}

	// Add WHERE condition for partial indexes
	if node.Condition != "" {
		parts = append(parts, "WHERE")
		parts = append(parts, node.Condition)
	}

	// CockroachDB takes the visibility last, after WHERE: v26.3.2 refuses
	// `NOT VISIBLE WHERE ...` with a syntax error. The renderer refuses an
	// invisible index by [capability.InvisibleIndexes] before it reaches here
	// on a target without one.
	if node.Invisible {
		parts = append(parts, indexVisibilityClauses[true])
	}

	r.w.WriteLinef("%s;", strings.Join(parts, " "))

	// An index comment is a separate statement: CREATE INDEX has no COMMENT
	// clause in PostgreSQL's grammar, unlike MySQL's index definition. Writing
	// it here is what keeps the comment attached to the index the statement
	// above just created. A target that does not store it gets the named skip.
	r.writeCreatedObjectComment(ast.CommentedIndex, r.qualifiedIndexTarget(node.Table, node.Name), node.Name, node.Comment)

	return nil
}

// renderIndexKeys renders the key list of CREATE INDEX.
//
// YugabyteDB hashes several leading columns together, `(a, b) HASH`, and has no
// other place for a hash: a key after an ordered one, or a hashed expression
// beside another hashed key, is refused.
func (r *Renderer) renderIndexKeys(node *ast.IndexNode) ([]string, error) {
	parts := node.EffectiveParts()
	hashed := 0
	for position, part := range parts {
		if part.Sharding == ast.IndexShardingHash {
			hashed = position + 1
		}
	}
	specs := make([]string, 0, len(parts))
	if hashed > 1 {
		names := make([]string, 0, hashed)
		for _, part := range parts[:hashed] {
			ordered := part.Desc || part.Sharding == ast.IndexShardingRange || part.NullsOrder != ""
			if ordered || part.Expr != "" || part.Operator != "" || part.Collation != "" {
				return nil, fmt.Errorf("index %s: YugabyteDB hashes the first keys of an index together, "+
					"as plain columns with no direction, operator class or collation of their own", node.Name)
			}
			names = append(names, r.escapeIdentifier(part.Name))
		}
		specs = append(specs, "("+strings.Join(names, ", ")+") HASH")
		parts = parts[hashed:]
	}
	for _, part := range parts {
		key, err := r.renderIndexKey(part, node.Operator)
		if err != nil {
			return nil, fmt.Errorf("index %s: %w", node.Name, err)
		}
		specs = append(specs, key)
	}
	return specs, nil
}

// renderIndexKey renders one key of CREATE INDEX: what it indexes, its
// collation, its operator class, or the index's where it has none, its
// direction and its NULLS ordering.
func (r *Renderer) renderIndexKey(part ast.IndexPart, indexOperator string) (string, error) {
	key := r.renderIndexPart(part)
	if part.Desc && part.Sharding == ast.IndexShardingHash {
		return "", fmt.Errorf("the key %s is a HASH key, which has no direction", key)
	}
	if part.Collation != "" {
		collation, err := pgcollation.Read(part.Collation)
		if err != nil {
			return "", err
		}
		key += " COLLATE " + collation.SQL()
	}
	if part.Operator != "" {
		key = fmt.Sprintf("%s %s", key, part.Operator)
	} else if indexOperator != "" {
		key = fmt.Sprintf("%s %s", key, indexOperator)
	}
	switch {
	case part.Desc:
		key += " DESC"
	case part.Sharding == ast.IndexShardingHash:
		// The server ignores a NULLS ordering on a hash key.
		return key + " HASH", nil
	case part.Sharding == ast.IndexShardingRange, r.dialect == platform.YugabyteDB && part.NullsOrder != "":
		// YugabyteDB builds a key that names no direction as a HASH key when
		// it comes first, and a HASH key has no NULLS ordering: 2026.1.2
		// answers `(b NULLS FIRST)` with "nulls sort ordering option is
		// ignored" and builds `(b HASH)`. ASC makes it a range key, which
		// keeps the ordering the key declares.
		key += " ASC"
	}
	return key + renderIndexPartNullsOrder(part), nil
}

// renderIndexPartNullsOrder renders the NULLS clause for one index part.
//
// It renders whatever the part carries rather than second-guessing it. Deciding
// that a clause is redundant belongs to whoever produced the part: PostgreSQL's
// defaults are NULLS LAST for ASC and NULLS FIRST for DESC, and the live-
// database reader already declines to record an ordering that matches its
// direction's default, so nothing introspected reaches here with a redundant
// value. A source that spelled one out explicitly gets it back.
func renderIndexPartNullsOrder(part ast.IndexPart) string {
	switch strings.ToUpper(part.NullsOrder) {
	case ast.NullsOrderFirst:
		return " NULLS FIRST"
	case ast.NullsOrderLast:
		return " NULLS LAST"
	default:
		return ""
	}
}

func (r *Renderer) renderIndexStorageParams(params map[string]string) (string, error) {
	keys := make([]string, 0, len(params))
	for key := range params {
		if !validIndexStorageParamName(key) {
			return "", fmt.Errorf("invalid PostgreSQL index storage parameter %q", key)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)

	rendered := make([]string, 0, len(keys))
	for _, key := range keys {
		rendered = append(rendered, fmt.Sprintf("%s=%s", key, r.escapeValue(params[key])))
	}
	return fmt.Sprintf("WITH (%s)", strings.Join(rendered, ", ")), nil
}

func validIndexStorageParamName(name string) bool {
	if name == "" {
		return false
	}
	for i, ch := range name {
		switch {
		case ch >= 'a' && ch <= 'z':
		case ch == '_':
		case i > 0 && ch >= '0' && ch <= '9':
		default:
			return false
		}
	}
	return true
}

func (r *Renderer) renderIndexPart(part ast.IndexPart) string {
	if part.Expr != "" {
		return fmt.Sprintf("(%s)", part.Expr)
	}
	return r.escapeIdentifier(part.Name)
}

// renderEnum renders CREATE TYPE ... AS ENUM for PostgreSQL
func (r *Renderer) renderEnum(node *ast.EnumNode) error {
	if r.refuses(capability.EnumCustomType, "enum type", node.Name) {
		return nil
	}

	values := make([]string, len(node.Values))
	for i, value := range node.Values {
		values[i] = r.escapeValue(value)
	}

	target := r.escapeQualifiedIdentifier(node.Name)
	r.w.WriteLinef("CREATE TYPE %s AS ENUM (%s);", target, strings.Join(values, ", "))
	r.writeCreatedObjectComment(ast.CommentedType, target, node.Name, node.Comment)
	return nil
}

// renderComment renders a comment
// renderComment writes a comment node -- a planner's note or warning -- as a
// plain line comment. It is not closed with a trailing marker the way a table
// banner is: a script writer may put a semicolon after a statement, and a note
// that ends in " --" then reads as "--;" (stokaro/ptah#3903). An empty comment
// is a separator line.
func (r *Renderer) renderComment(node *ast.CommentNode) error {
	return ddlparts.Comment(&r.w, node)
}

func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	// Build DROP TABLE statement with PostgreSQL-specific features
	var parts []string
	parts = append(parts, "DROP TABLE")

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, strings.Join(r.escapeQualifiedIdentifierList(node.TableNames()), ", "))

	if node.Cascade {
		parts = append(parts, "CASCADE")
	}

	sql := strings.Join(parts, " ") + ";"

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	r.w.WriteLine(sql)
	return nil
}

// renderDropType renders PostgreSQL-specific DROP TYPE statements
func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	parts := []string{"DROP TYPE"}

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, r.escapeQualifiedIdentifier(node.Name))

	if node.Cascade {
		parts = append(parts, "CASCADE")
	}

	sql := strings.Join(parts, " ") + ";"

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	r.w.WriteLine(sql)
	return nil
}

// renderColumn overrides base column rendering with PostgreSQL-specific handling
// columnKeyAndNullability spells the primary key, uniqueness and nullability of
// one column, in the order PostgreSQL takes them.
//
// Extracted so each branch reads as one decision. It returns an error rather
// than dropping anything, because every failure here is a declaration naming a
// constraint that will not exist, and a silent drop is the failure this path
// exists to prevent (stokaro/ptah#2161).
func (r *Renderer) columnKeyAndNullability(column *ast.ColumnNode) ([]string, error) {
	if column.Primary {
		// Primary keys are always NOT NULL in PostgreSQL, show it explicitly for
		// schema comparison. PostgreSQL 18 keeps a name on this NOT NULL as on any
		// other, measured on 18.6, and a column renamed on the server holds the name
		// of the column it was.
		clause, err := r.notNullClause(column)
		if err != nil {
			return nil, err
		}
		return []string{"PRIMARY KEY", clause}, nil
	}

	var parts []string
	if column.Unique {
		if !r.capabilities().Has(capability.UniqueConstraints) {
			return nil, r.uniqueConstraintUnsupported("", []string{column.Name})
		}
		parts = append(parts, "UNIQUE")
	}
	if column.Nullable {
		if column.NotNullConstraintName != "" {
			// A name describes a constraint that is not there. Dropping it
			// would render a nullable column and report success.
			return nil, fmt.Errorf(
				"postgres column %s: a NOT NULL constraint name (%s) is set on a nullable "+
					"column, which names no constraint",
				column.Name, column.NotNullConstraintName)
		}
		if column.ExplicitNull {
			parts = append(parts, "NULL")
		}
		return parts, nil
	}
	clause, err := r.notNullClause(column)
	if err != nil {
		return nil, err
	}
	return append(parts, clause), nil
}

// notNullClause spells the column's NOT NULL, named when the declaration named
// it and the target can keep the name.
//
// The gate is [capability.NamedNotNullConstraints], and it is about the target
// PERSISTING the name rather than accepting the syntax. PostgreSQL 17 accepts
// `CONSTRAINT c NOT NULL` and stores nothing, so rendering the name there would
// produce DDL that applies, reads back bare, and leaves every later comparison
// reporting a difference no apply can settle. PostgreSQL 18 records the name in
// pg_constraint with contype 'n' and answers to it (stokaro/ptah#2161).
//
// A target that cannot keep it REFUSES rather than dropping the name, because
// dropping it silently is the failure this whole path exists to prevent. The
// default renderer resolves Postgres17(), so a caller that pinned no server
// version is refused here and pins one.
func (r *Renderer) notNullClause(column *ast.ColumnNode) (string, error) {
	if column.NotNullConstraintName == "" {
		return "NOT NULL", nil
	}
	if !r.capabilities().Has(capability.NamedNotNullConstraints) {
		return "", fmt.Errorf(
			"postgres column %s: this target does not keep a NOT NULL constraint name (%s); "+
				"it accepts the syntax and records nothing, so the name would be lost on the "+
				"way in. Write the constraint without a name, or target a server that persists "+
				"one (PostgreSQL 18 and later)",
			column.Name, column.NotNullConstraintName)
	}
	return fmt.Sprintf("CONSTRAINT %s NOT NULL", r.escapeIdentifier(column.NotNullConstraintName)), nil
}

// withoutDefaultNotNullName leaves out the NOT NULL name of column where the
// target keeps no such name and the name is the one PostgreSQL 18 gives a NOT
// NULL nobody named.
//
// A read of PostgreSQL 18 names every NOT NULL, so a plan from PostgreSQL 17
// toward such a database carries that name on every column it adds. Nothing is
// lost by leaving it out: a server that keeps names gives the column the same
// one. [Renderer.notNullClause] still refuses any other name, which this target
// would lose. No catalog says who wrote a name, so the spelling decides, as it
// does in the comparison, and a name the server numbered counts as written.
//
// A nullable column keeps its name here, and the refusal that answers it.
func (r *Renderer) withoutDefaultNotNullName(table string, column *ast.ColumnNode) *ast.ColumnNode {
	if column == nil || column.NotNullConstraintName == "" || (column.Nullable && !column.Primary) ||
		r.capabilities().Has(capability.NamedNotNullConstraints) ||
		column.NotNullConstraintName != pgname.NotNull(unqualifiedTable(table), column.Name) {
		return column
	}
	bare := *column
	bare.NotNullConstraintName = ""
	return &bare
}

func (r *Renderer) renderColumn(column *ast.ColumnNode) (string, error) {
	var parts []string

	// Handle PostgreSQL-specific type conversions using current enum context
	columnType, err := r.processFieldType(r.columnCreationType(column), r.currentEnums)
	if err != nil {
		return "", err
	}

	// Column name and type
	parts = append(parts, fmt.Sprintf("  %s %s", r.escapeIdentifier(column.Name), columnType))
	collation, err := r.columnCollationClause(column)
	if err != nil {
		return "", err
	}
	if collation != "" {
		parts = append(parts, collation)
	}

	// Column constraints - PostgreSQL order: PRIMARY KEY, then NOT NULL, then UNIQUE
	keyParts, err := r.columnKeyAndNullability(column)
	if err != nil {
		return "", err
	}
	parts = append(parts, keyParts...)

	if column.IdentityGeneration != "" {
		if column.GeneratedExpression != "" {
			return "", fmt.Errorf("postgres column %s cannot be both identity and generated", column.Name)
		}
		identity, err := r.renderIdentity(column)
		if err != nil {
			return "", err
		}
		parts = append(parts, identity)
	}

	// Default value
	switch {
	case column.Default == nil:
		// No default value
	case column.Default.HasLiteral():
		parts = append(parts, fmt.Sprintf("DEFAULT %s",
			r.renderTypedDefaultLiteral(column.Type, column.Default.Value)))
	case column.Default.Expression != "":
		parts = append(parts, fmt.Sprintf("DEFAULT %s", column.Default.Expression))
	}
	if column.GeneratedExpression != "" {
		kind, err := r.generatedKind(column)
		if err != nil {
			return "", err
		}
		parts = append(parts, fmt.Sprintf("GENERATED ALWAYS AS (%s) %s", column.GeneratedExpression, kind))
	}

	// Check constraint. Emit `CONSTRAINT <name> CHECK (...)` only when an
	// explicit name was provided via `check_name=` on the field annotation.
	// The unnamed form is named by the server, and the comparison looks for
	// the name the server gives it (schemaprep.ColumnCheckNames), so no name
	// is written on every column.
	if column.Check != "" {
		if column.CheckName != "" {
			parts = append(parts, fmt.Sprintf("CONSTRAINT %s CHECK (%s)", r.escapeIdentifier(column.CheckName), column.Check))
		} else {
			parts = append(parts, fmt.Sprintf("CHECK (%s)", column.Check))
		}
		// The shared renderer has refused the clause on a target without it.
		if column.CheckNotEnforced {
			parts = append(parts, "NOT ENFORCED")
		}
	}

	return strings.Join(parts, " "), nil
}

// writeAddColumn writes ALTER TABLE ... ADD COLUMN for op.
func (r *Renderer) writeAddColumn(table string, op *ast.AddColumnOperation) error {
	clause, err := r.renderAddColumnClause(table, op)
	if err != nil {
		return err
	}
	r.w.WriteLinef("ALTER TABLE %s %s;", r.escapeQualifiedIdentifier(table), clause)
	return nil
}

func (r *Renderer) renderAddColumnClause(table string, op *ast.AddColumnOperation) (string, error) {
	column := r.withoutDefaultNotNullName(table, op.Column)
	line, err := r.renderColumn(column)
	if err != nil {
		return "", fmt.Errorf("error rendering add column: %w", err)
	}
	// Remove the leading spaces from column rendering for ALTER
	line = strings.TrimPrefix(line, "  ")
	if r.addColumnNeedsRowValue(column) {
		name, relation := commentFragment(r.escapeIdentifier(column.Name)), commentFragment(r.escapeQualifiedIdentifier(table))
		if column.EnumType || pgtypename.BuiltIn(column.Type) {
			r.w.WriteLinef("-- %s: ADD COLUMN %s fails if %s holds any row; the column is NOT NULL and declares no default to fill it with.",
				r.dialectUpper, name, relation)
		} else {
			r.w.WriteLinef("-- %s: ADD COLUMN %s fails if %s holds any row and its type supplies no non-NULL default; the column is NOT NULL and declares no default of its own.",
				r.dialectUpper, name, relation)
		}
	}
	return addColumnClause(op) + " " + line, nil
}

func (r *Renderer) writeAddColumnWithPrimaryKey(table string, op *ast.AddColumnOperation, key *ast.ConstraintNode) error {
	columnClause, err := r.renderAddColumnClause(table, op)
	if err != nil {
		return err
	}
	keyClause, err := r.renderConstraint(key)
	if err != nil {
		return fmt.Errorf("error rendering add constraint: %w", err)
	}
	if keyClause == "" {
		return fmt.Errorf("primary key on added column %s rendered no clause", op.Column.Name)
	}
	r.w.WriteLinef("ALTER TABLE %s %s, ADD %s;", r.escapeQualifiedIdentifier(table), columnClause, strings.TrimPrefix(keyClause, "  "))
	r.writeConstraintComment(table, key)
	return nil
}

// addColumnNeedsRowValue reports whether a NOT NULL column has no value from
// its own declaration for an existing row. A domain may still supply a default,
// which the renderer cannot read, so the comment names that condition.
//
// Measured on PostgreSQL 17.11 and 18.6 and CockroachDB 26.1.8 over a table with one
// row, a declared default, an identity and a generated column fill it, and on
// PostgreSQL a serial too. A primary key column is NOT NULL whatever its flag says.
func (r *Renderer) addColumnNeedsRowValue(column *ast.ColumnNode) bool {
	if column == nil || (column.Nullable && !column.Primary) {
		return false
	}
	if notnullfill.DeclaresDefault(column) || column.GeneratedExpression != "" || r.generatesItsOwnValues(column) {
		return false
	}
	return true
}

// unqualifiedTable is table without its schema.
func unqualifiedTable(table string) string {
	if dot := strings.LastIndexByte(table, '.'); dot >= 0 {
		return table[dot+1:]
	}
	return table
}

func (r *Renderer) renderIdentity(column *ast.ColumnNode) (string, error) {
	generation, err := renderIdentityGeneration(column.IdentityGeneration)
	if err != nil {
		return "", err
	}
	if column.IdentityOptions != "" {
		return fmt.Sprintf("GENERATED %s AS IDENTITY (%s)", generation, column.IdentityOptions), nil
	}
	options := make([]string, 0, 2)
	if column.IdentityStart != "" {
		options = append(options, fmt.Sprintf("START WITH %s", column.IdentityStart))
	}
	if column.IdentityIncrement != "" {
		options = append(options, fmt.Sprintf("INCREMENT BY %s", column.IdentityIncrement))
	}
	if len(options) == 0 {
		return fmt.Sprintf("GENERATED %s AS IDENTITY", generation), nil
	}
	return fmt.Sprintf("GENERATED %s AS IDENTITY (%s)", generation, strings.Join(options, " ")), nil
}

func renderIdentityGeneration(generation string) (string, error) {
	switch strings.ToUpper(strings.ReplaceAll(generation, " ", "_")) {
	case "ALWAYS":
		return "ALWAYS", nil
	case "BY_DEFAULT":
		return "BY DEFAULT", nil
	default:
		return "", fmt.Errorf("postgres does not support %s identity generation", generation)
	}
}

// processFieldType processes field type for PostgreSQL, handling enums appropriately
func (r *Renderer) processFieldType(fieldType string, enums []string) (string, error) {
	// For PostgreSQL, enum types are used directly (they're defined separately)
	// Check if this type is an enum using the helper method
	if r.isEnumType(fieldType, enums) {
		return fieldType, nil // Use enum type directly
	}

	if strings.EqualFold(fieldType, "XML") && !r.capabilities().Has(capability.XMLType) {
		return "", unsupportedFeaturef("%s does not support XML columns; use a platform-specific type override", r.dialect)
	}
	// A sequence-backed column is a narrower claim than a standalone sequence,
	// and the two part company on a start-counter-only target. Spanner's
	// PostgreSQL interface writes, reads and drops a standalone sequence -- all
	// measured -- while a serial column is the one thing its reference gates
	// behind the database option default_sequence_kind, which Ptah can neither
	// set nor read from a schema. The emulator accepts a serial column without
	// it, and that difference between the emulator and the reference is exactly
	// what makes it the wrong thing to claim from an emulator measurement. So
	// the standalone object is supported here and the shorthand keeps its
	// refusal, which names itself (stokaro/ptah#1856, stokaro/ptah#1808).
	if sequenceBackedType(fieldType) &&
		(!r.capabilities().Has(capability.Sequences) || r.capabilities().Has(capability.SequenceStartCounterOnly)) {
		return "", unsupportedFeaturef("%s does not support sequence-backed type %s; use a platform-specific type override", r.dialect, fieldType)
	}

	// Handle other PostgreSQL-specific type mappings if needed
	switch fieldType {
	case "AUTO_INCREMENT":
		return "SERIAL", nil
	case "BIGINT AUTO_INCREMENT":
		return "BIGSERIAL", nil
	default:
		return fieldType, nil
	}
}

// serialStorageType is the integer type a serial column stores its values in, and
// any other type as it stands. A serial is a shorthand of CREATE TABLE and ADD COLUMN
// and no type of its own: `ALTER COLUMN c TYPE bigserial` answers `type "bigserial"
// does not exist`. The column keeps the sequence it has.
func serialStorageType(typeName string) string {
	return cmp.Or(pgtypename.SerialInteger(typeName), typeName)
}

// columnCreationType selects the serial spelling when the flag requests
// generation on an integer. CREATE and ADD use it, as do the warnings
// about omitted generation and missing values for existing rows.
// ALTER COLUMN TYPE takes the storage type even for serial columns.
func (r *Renderer) columnCreationType(column *ast.ColumnNode) string {
	if !column.AutoInc || column.IdentityGeneration != "" || column.GeneratedExpression != "" ||
		notnullfill.DeclaresDefault(column) || !r.capabilities().Has(capability.SerialColumns) || sequenceBackedType(column.Type) {
		return column.Type
	}
	// Only infer a serial type where comparison also plans the sequence
	// for a plain integer. YugabyteDB accepts an explicit SERIAL, but its
	// comparison does not infer a sequence from the flag.
	described, _ := platform.Lookup(r.dialect)
	if !described.Comparison.SerialOwnsSequence {
		return column.Type
	}
	switch pgtypename.Format(column.Type) {
	case "smallint":
		return "SMALLSERIAL"
	case "integer":
		return "SERIAL"
	case "bigint":
		return "BIGSERIAL"
	default:
		return column.Type
	}
}

func (r *Renderer) generatesItsOwnValues(column *ast.ColumnNode) bool {
	return sequenceBackedType(r.columnCreationType(column)) || column.IdentityGeneration != ""
}

func sequenceBackedType(fieldType string) bool {
	return pgtypename.SerialInteger(fieldType) != "" || strings.Contains(strings.ToUpper(fieldType), "AUTO_INCREMENT")
}

// Helper method to check if a type is an enum
func (r *Renderer) isEnumType(fieldType string, enums []string) bool {
	return slices.Contains(enums, fieldType)
}

// RenderConstraint renders a table-level constraint
func (r *Renderer) renderConstraint(constraint *ast.ConstraintNode) (string, error) {
	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		line := "  "
		if constraint.Name != "" {
			line += fmt.Sprintf("CONSTRAINT %s ", r.escapeIdentifier(constraint.Name))
		}
		line += fmt.Sprintf("PRIMARY KEY (%s)", r.keyColumnList(constraint))
		if len(constraint.IncludeColumns) > 0 {
			line += fmt.Sprintf(" INCLUDE (%s)", strings.Join(r.escapeIdentifierList(constraint.IncludeColumns), ", "))
		}
		return r.withKeyDeferral(line, constraint)
	case ast.UniqueConstraint:
		if !r.capabilities().Has(capability.UniqueConstraints) {
			return "", r.uniqueConstraintUnsupported(constraint.Name, constraint.Columns)
		}
		clause := "UNIQUE"
		if constraint.NullsDistinct != nil {
			clause += " " + renderNullsDistinctClause(constraint.NullsDistinct)
		}
		columns := fmt.Sprintf("(%s)", r.keyColumnList(constraint))
		if len(constraint.IncludeColumns) > 0 {
			columns += fmt.Sprintf(" INCLUDE (%s)", strings.Join(r.escapeIdentifierList(constraint.IncludeColumns), ", "))
		}
		if constraint.Name != "" {
			return r.withKeyDeferral(fmt.Sprintf("  CONSTRAINT %s %s %s", r.escapeIdentifier(constraint.Name), clause, columns), constraint)
		}
		return r.withKeyDeferral(fmt.Sprintf("  %s %s", clause, columns), constraint)
	case ast.ForeignKeyConstraint:
		// The empty string is this function's ONLY "the target cannot host
		// it" answer, and a foreign key is the only constraint kind that can
		// produce it: every other branch either renders text or returns an
		// error. Callers turn it into one named skip comment via
		// foreignKeyIdentity, so all three routes to a refused key -- table
		// constraint, column reference, ALTER TABLE ADD -- say the same
		// sentence (stokaro/ptah#929).
		if !r.capabilities().Has(capability.ForeignKeys) {
			return "", nil
		}
		return r.renderForeignKeyConstraint(constraint)
	case ast.CheckConstraint:
		check := fmt.Sprintf("  CHECK (%s)", constraint.Expression)
		if constraint.Name != "" {
			check = fmt.Sprintf("  CONSTRAINT %s CHECK (%s)", r.escapeIdentifier(constraint.Name), constraint.Expression)
		}
		return check + notEnforcedClauses[constraint.NotEnforced], nil
	default:
		return "", fmt.Errorf("unknown constraint type: %v", constraint.Type)
	}
}

// foreignKeyConstraintKind is the object kind a refused foreign key is named
// with. It is a table constraint rather than a schema object, so it says
// "foreign key constraint" and not "foreign key".
const foreignKeyConstraintKind = "foreign key constraint"

// foreignKeyIdentity names a foreign key in a skip comment.
//
// A schema author need not name a foreign key, and `constraint ""` would tell
// a reader nothing about what was dropped, so an unnamed key falls back to the
// local columns and the referenced table -- the pair that identifies it.
func foreignKeyIdentity(constraint *ast.ConstraintNode) string {
	if constraint.Name != "" {
		return constraint.Name
	}
	table := ""
	if constraint.Reference != nil {
		table = constraint.Reference.Table
	}
	return fmt.Sprintf("on (%s) references %s", strings.Join(constraint.Columns, ", "), table)
}

// keyColumnList writes the columns of a PRIMARY KEY or UNIQUE constraint, with
// WITHOUT OVERLAPS after the last one when the key is temporal. The shared
// renderer has refused a temporal key on a target without
// [capability.TemporalKeys], so one that reaches here is written.
func (r *Renderer) keyColumnList(constraint *ast.ConstraintNode) string {
	list := r.escapeIdentifierList(constraint.Columns)
	if constraint.WithoutOverlaps && len(list) > 0 {
		list[len(list)-1] += " WITHOUT OVERLAPS"
	}
	return strings.Join(list, ", ")
}

// foreignKeyColumnList writes the columns of one side of a foreign key, with
// PERIOD before the last one when the reference is temporal.
func (r *Renderer) foreignKeyColumnList(columns []string, ref *ast.ForeignKeyRef) string {
	list := r.escapeIdentifierList(columns)
	if ref.Period && len(list) > 0 {
		list[len(list)-1] = "PERIOD " + list[len(list)-1]
	}
	return strings.Join(list, ", ")
}

func renderNullsDistinctClause(nullsDistinct *bool) string {
	if nullsDistinct != nil && *nullsDistinct {
		return "NULLS DISTINCT"
	}
	return "NULLS NOT DISTINCT"
}

// renderForeignKeyConstraint renders a foreign key constraint
func (r *Renderer) renderForeignKeyConstraint(constraint *ast.ConstraintNode) (string, error) {
	if constraint.Reference == nil {
		return "", fmt.Errorf("foreign key constraint missing reference")
	}

	ref := constraint.Reference
	var result string
	referenced := "%s(%s)"
	if ref.CatalogOrder {
		referenced = "%s (%s)"
	}
	foreignKey := fmt.Sprintf("FOREIGN KEY (%s) REFERENCES "+referenced,
		r.foreignKeyColumnList(constraint.Columns, ref),
		r.escapeQualifiedIdentifier(ref.Table),
		r.foreignKeyColumnList(ref.ReferencedColumns(), ref))
	// PostgreSQL takes the MATCH type right after the referenced columns.
	if ref.Match != "" {
		foreignKey += " MATCH " + ref.Match
	}
	if constraint.Name != "" {
		result = fmt.Sprintf("  CONSTRAINT %s %s", r.escapeIdentifier(constraint.Name), foreignKey)
	} else {
		result = "  " + foreignKey
	}

	if ref.CatalogOrder && ref.OnUpdate != "" {
		result += fmt.Sprintf(" ON UPDATE %s", ref.OnUpdate)
	}
	if ref.OnDelete != "" {
		result += fmt.Sprintf(" ON DELETE %s", ref.OnDelete)
	}

	suffix, err := r.foreignKeyDeleteSuffix(constraint)
	if err != nil {
		return "", err
	}
	result += suffix

	if !ref.CatalogOrder && ref.OnUpdate != "" {
		result += fmt.Sprintf(" ON UPDATE %s", ref.OnUpdate)
	}
	deferrable, err := r.deferrableClause(ref, constraint.Name)
	if err != nil {
		return "", err
	}
	result += deferrable
	// NOT ENFORCED follows the deferral clauses, where pg_get_constraintdef
	// prints it on PostgreSQL 18.6.
	result += notEnforcedClauses[ref.NotEnforced]

	return result, nil
}

// deferrableClause renders DEFERRABLE and its timing, or refuses when the
// target cannot host one.
//
// The refusal is an error rather than a dropped clause. A deferred check is the
// reason a schema declares a circular reference or a bulk load that transiently
// violates a constraint, so emitting the same foreign key without it produces a
// constraint that rejects exactly the writes the author arranged for -- at
// apply time, on data, rather than at plan time on a line of DDL
// (stokaro/ptah#1624).
func (r *Renderer) deferrableClause(ref *ast.ForeignKeyRef, name string) (string, error) {
	if !ref.Deferrable && ref.Initially == "" {
		return "", nil
	}
	if !r.capabilities().Has(capability.DeferrableConstraints) {
		return "", unsupportedFeaturef(
			"%s does not support DEFERRABLE foreign keys; constraint %q declares one",
			r.dialect, name)
	}
	clause := " DEFERRABLE"
	switch strings.ToLower(strings.TrimSpace(ref.Initially)) {
	case "":
		return clause, nil
	case "deferred":
		return clause + " INITIALLY DEFERRED", nil
	case "immediate":
		return clause + " INITIALLY IMMEDIATE", nil
	default:
		return "", fmt.Errorf(
			"foreign key %q declares initially %q, which is neither deferred nor immediate", name, ref.Initially)
	}
}

// withKeyDeferral appends the deferral of a PRIMARY KEY or UNIQUE to
// line. A key that is not deferrable gets no clause, which is what the server
// assumes. The shared renderer has refused a deferrable key on a target
// without deferrable keys, so one that reaches here is written.
func (r *Renderer) withKeyDeferral(line string, constraint *ast.ConstraintNode) (string, error) {
	if !constraint.Deferrable {
		return line, nil
	}
	switch strings.ToLower(strings.TrimSpace(constraint.Initially)) {
	case "":
		return line + " DEFERRABLE", nil
	case "deferred":
		return line + " DEFERRABLE INITIALLY DEFERRED", nil
	case "immediate":
		return line + " DEFERRABLE INITIALLY IMMEDIATE", nil
	default:
		return "", fmt.Errorf(
			"constraint %q declares initially %q, which is neither deferred nor immediate", constraint.Name, constraint.Initially)
	}
}

const (
	tableOptionKind = renderdiag.TableOptionProperty
	// autoIncrementOption is the one table option carrying a value the author
	// would miss, so it is the one with a remedy on this family.
	autoIncrementOption = "AUTO_INCREMENT"
)

// writeTableOptionsSkipped names every table option the node carries on a
// skip line above the statement, in key order.
//
// The PostgreSQL family renders none of them. The four the MySQL family owns
// -- ENGINE, AUTO_INCREMENT, CHARSET and COLLATE -- have no counterpart here,
// and anything else in the map is a platform override this renderer has no
// clause for: PostgreSQL's own table-level storage parameters are not
// modeled, and the `KEY=value` spelling written after the column list is a
// syntax error on every server of the family
// (stokaro/ptah#2969). SQLite, SQL Server and Oracle leave the same options
// out without a word; this target says so, the way it names a foreign key it
// cannot host, so a render never loses a declaration in silence. The one
// option that carries a value the author would miss, AUTO_INCREMENT, gets the
// line that says where the value goes on this family. The order is sorted
// because the options are a map, and a walk in map order produces a different
// render on every run (stokaro/ptah#2968).
func (r *Renderer) writeTableOptionsSkipped(table string, options map[string]string) {
	for _, key := range slices.Sorted(maps.Keys(options)) {
		r.writeObjectSkippedLine(tableOptionKind, key+"="+options[key])
		remedy := ""
		if key == autoIncrementOption {
			remedy = "declare the start on the key column with identity_start"
			r.w.WriteLinef("-- %s: %s to keep it.", r.dialectUpper, remedy)
		}
		omission := renderdiag.TableOptionOmission(table, key, options[key], remedy)
		omission.Commented = true
		r.sink.Record(omission)
	}
}

// renderPostgreSQLModifyColumn renders a column modification as PostgreSQL
// spells it: one ALTER COLUMN statement per property.
//
// Only the properties the operation names are written. A clause for a property
// that did not change is not harmless: a TYPE clause naming the type the column
// already has takes an ACCESS EXCLUSIVE lock on the table, and SET NOT NULL on
// a column that is NOT NULL brings the NULL backfill with it, a DO block a
// confined dev replay refuses. Atlas CE writes one SET DEFAULT for a
// default-only change, and so does this (stokaro/ptah#3645). An operation that
// does not say which properties changed restates every one, which is what a
// parsed `ALTER TABLE ... MODIFY` asks for.
func (r *Renderer) renderPostgreSQLModifyColumn(tableName string, op *ast.ModifyColumnOperation) error {
	column := op.Column
	changed := ast.ColumnProperties{Type: true, Nullability: true, Default: true}
	if op.HasChanged {
		changed = op.Changed
	}
	enumDefault := movesDefaultAroundTheCast(op, changed)
	if enumDefault {
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name))
	}
	// A column with an identity takes no default, so the identity leaves ahead of
	// the default that replaces it and arrives after the default it replaces.
	identityLeaves := changed.Identity && column.IdentityGeneration == ""
	if identityLeaves {
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s DROP IDENTITY;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name))
	}
	if changesTypeClause(changed) {
		if err := r.writeColumnTypeChange(tableName, column, op.PreviousType); err != nil {
			return err
		}
	}
	if changed.Nullability {
		r.writeColumnNullabilityChange(tableName, op)
	}
	switch {
	case enumDefault && column.Default != nil:
		r.writeColumnDefaultChange(tableName, column)
	case changed.Default && !enumDefault:
		r.writeColumnDefaultChange(tableName, column)
	}
	if op.SeedsSequence != "" && !op.OmitNullBackfill {
		r.writeSequenceSeed(tableName, op)
	}
	if op.DropsSequence != "" {
		r.w.WriteLinef("DROP SEQUENCE %s;", r.escapeQualifiedIdentifier(op.DropsSequence))
	}
	if changed.Identity && !identityLeaves {
		return r.writeColumnIdentityChange(tableName, op)
	}
	return nil
}

// movesDefaultAroundTheCast reports whether a column modification drops the
// column's default before the TYPE clause and takes it back after. No
// assignment cast reaches an enum from the old default, so a column that keeps
// or gains a default fails with `default for column "s" cannot be cast
// automatically to type status` otherwise. A string column cast to a type
// outside the string category is in the same place: no assignment cast
// converts its default ([castsFromString]).
func movesDefaultAroundTheCast(op *ast.ModifyColumnOperation, changed ast.ColumnProperties) bool {
	column := op.Column
	return changed.Type && (column.EnumType || castsFromString(op.PreviousType, column.Type)) &&
		(column.Default != nil || changed.Default)
}

// writeColumnIdentityChange writes the clause that gives a column its identity. A
// column that gains one draws from a sequence that starts at the beginning, and the
// next row would collide with one the table holds, so the statement after it moves
// the sequence past them. A table with no row at or past the start has nothing to
// collide with, and an identity that counts down starts below the values it holds.
func (r *Renderer) writeColumnIdentityChange(tableName string, op *ast.ModifyColumnOperation) error {
	column := op.Column
	table, name := r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name)
	if op.PreviousIdentity != "" {
		clauses, err := identityAlterClauses(op)
		if err != nil {
			return err
		}
		if len(clauses) > 0 {
			r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s %s;", table, name, strings.Join(clauses, " "))
		}
		return nil
	}
	identity, err := r.renderIdentity(column)
	if err != nil {
		return err
	}
	r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s ADD %s;", table, name, identity)
	if op.OmitNullBackfill || strings.HasPrefix(strings.TrimSpace(column.IdentityIncrement), "-") {
		return nil
	}
	start := strings.TrimSpace(column.IdentityStart)
	if start == "" {
		start = "1"
	}
	r.w.WriteLinef("SELECT setval(pg_get_serial_sequence(%s, %s), max(%s)) FROM %s HAVING max(%s) >= %s;",
		r.escapeValue(table), r.escapeValue(column.Name), name, table, name, start)
	return nil
}

// identityAlterClauses changes the generation mode and sequence options
// together so the sequence keeps its current value.
func identityAlterClauses(op *ast.ModifyColumnOperation) ([]string, error) {
	column := op.Column
	generation, err := renderIdentityGeneration(column.IdentityGeneration)
	if err != nil {
		return nil, err
	}
	var clauses []string
	previous, err := renderIdentityGeneration(op.PreviousIdentity)
	if err != nil {
		return nil, err
	}
	if previous != generation {
		clauses = append(clauses, "SET GENERATED "+generation)
	}
	if op.PreviousIdentityOptions != "" {
		held, err := pgidentity.Parse(cmp.Or(op.PreviousType, column.Type), op.PreviousIdentityOptions, "", "")
		if err != nil {
			return nil, err
		}
		desired, err := pgidentity.Parse(column.Type, column.IdentityOptions, column.IdentityStart, column.IdentityIncrement)
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, desired.Changes(held)...)
	}
	return clauses, nil
}

// writeSequenceSeed moves a column's new sequence past the values the column holds. A
// sequence starts at the beginning, and the next insert would collide with a row the
// table holds. A table with no row at or past the first value has nothing to collide
// with, and takes no statement's effect. A sequence another column of the plan
// seeds too keeps the higher of its value and this column's.
func (r *Renderer) writeSequenceSeed(tableName string, op *ast.ModifyColumnOperation) {
	name := r.escapeIdentifier(op.Column.Name)
	path := r.escapeQualifiedIdentifier(op.SeedsSequence)
	value := "max(" + name + ")"
	if op.SharesSeededSequence {
		value = "GREATEST(" + value + ", (SELECT last_value FROM " + path + "))"
	}
	r.w.WriteLinef("SELECT setval(%s, %s) FROM %s HAVING max(%s) >= 1;",
		r.escapeValue(path), value, r.escapeQualifiedIdentifier(tableName), name)
}

// recordLostColumnProperties reports the column properties of node this
// target has no clause for.
//
// This target writes the identity clauses, UNIQUE, and -- where the server
// persists one -- the name on a NOT NULL, refusing the name rather than
// dropping it where it does not. What it has no clause for is the MySQL
// family's ON UPDATE and a per-column character set. It writes a column's
// COLLATE where the descriptor states Columns.Collations, and reports it lost
// on the other engines it serves.
func (r *Renderer) recordLostColumnProperties(node *ast.CreateTableNode) {
	for _, column := range node.Columns {
		r.recordColumnOmissions(node.Name, column)
	}
}

// writesColumnCollations reports whether the engine this renderer writes for
// takes a column's COLLATE from it: the descriptor's Columns.Collations, which
// the comparison reads too, so a collation is compared exactly where it is
// written.
func (r *Renderer) writesColumnCollations() bool {
	described, _ := platform.Lookup(r.dialect)
	return described.Columns.Collations
}

// columnCollationClause is the COLLATE clause of column, empty for a column
// that names no collation or an engine that is not handed one.
func (r *Renderer) columnCollationClause(column *ast.ColumnNode) (string, error) {
	if column.Collate == "" || !r.writesColumnCollations() {
		return "", nil
	}
	name, err := pgcollation.Read(column.Collate)
	if err != nil {
		return "", fmt.Errorf("column %s: %w", column.Name, err)
	}
	return "COLLATE " + name.SQL(), nil
}

// changesTypeClause reports whether changed is made with ALTER COLUMN ...
// TYPE: a type change, or a collation change, since the TYPE clause writes the
// column's COLLATE and without one the column takes its type's collation.
func changesTypeClause(changed ast.ColumnProperties) bool {
	return changed.Type || changed.Collation
}

// writeColumnTypeChange writes the TYPE clause of a column modification, and
// reports whether the type could be rendered at all. previousType is the type
// the column holds, where the plan knows it.
func (r *Renderer) writeColumnTypeChange(tableName string, column *ast.ColumnNode, previousType string) error {
	// Process the column type with enum support
	columnType, err := r.processFieldType(column.Type, r.currentEnums)
	if err != nil {
		return err
	}

	// Change the column type. An enum target needs an explicit USING cast:
	// PostgreSQL has no assignment cast from varchar (or anything else) to an
	// enum, so a bare `ALTER COLUMN ... TYPE <enum>` aborts the migration with
	// `column "s" cannot be cast automatically to type ...` (SQLSTATE 42804).
	//
	// Whether the target is an enum comes from the schema declaration carried on
	// the node, not from the type name. Testing
	// strings.HasPrefix(type, "enum_") instead leaves an enum named
	// "status_kind" with no cast and its migration dying at execution, while an
	// otherwise identical one named "enum_status" applies cleanly
	// (stokaro/ptah#931 item 1).
	targetType := column.Type
	if columnType != column.Type {
		// Type was transformed (e.g., enum handling), use the processed type
		targetType = columnType
	}
	targetType = serialStorageType(targetType)
	castType := targetType
	collation, err := r.columnCollationClause(column)
	if err != nil {
		return err
	}
	if collation != "" {
		targetType += " " + collation
	}
	r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s TYPE %s%s;",
		r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name), targetType,
		r.typeChangeUsing(column, previousType, targetType, castType))
	return nil
}

// typeChangeUsing is the USING clause of an ALTER COLUMN ... TYPE that gives
// column targetType, with the space before it, and empty where the server
// converts the values by its own assignment cast. castType is targetType
// without its collation.
func (r *Renderer) typeChangeUsing(column *ast.ColumnNode, previousType, targetType, castType string) string {
	switch {
	case column.EnumType:
		// Through text: no cast reaches an enum from another enum, and every
		// type a column can leave casts to text. An array goes through text[].
		via := "text"
		if strings.HasSuffix(strings.TrimSpace(targetType), "[]") {
			via = "text[]"
		}
		return fmt.Sprintf(" USING %s::%s::%s", r.escapeIdentifier(column.Name), via, targetType)
	case castsFromString(previousType, column.Type):
		return fmt.Sprintf(" USING %s::%s", r.escapeIdentifier(column.Name), castType)
	default:
		return ""
	}
}

// castsFromString reports a change from a type of PostgreSQL's string category
// to a type outside it, which ALTER COLUMN ... TYPE takes only with a USING
// cast. A conversion from a string type is an explicit cast, never an
// assignment one, so `ALTER COLUMN a TYPE real` on a text column fails with
// SQLSTATE 42804 even when every value is NULL: the rollback of every change
// to text. A change between two string types keeps its assignment cast, since
// an explicit cast to varchar(5) cuts a longer value where the assignment
// refuses it. An array changes with its element.
func castsFromString(previousType, newType string) bool {
	return previousType != "" && stringCategory(previousType) && !stringCategory(newType)
}

// stringCategory reports a type of PostgreSQL's string category, or an array
// of one.
func stringCategory(typ string) bool {
	name := strings.ToLower(strings.TrimSpace(typ))
	name = strings.TrimSpace(strings.TrimSuffix(name, "[]"))
	if open := strings.IndexByte(name, '('); open >= 0 {
		name = strings.TrimSpace(name[:open])
	}
	switch name {
	case "text", "varchar", "character varying", "char", "character", "bpchar", "name", "citext":
		return true
	default:
		return false
	}
}

// writeColumnNullabilityChange writes the NOT NULL clause of a column
// modification, with the NULL backfill that has to run before SET NOT NULL.
func (r *Renderer) writeColumnNullabilityChange(tableName string, op *ast.ModifyColumnOperation) {
	column := op.Column
	// Change nullability.
	//
	// A primary key column is NOT NULL on every engine this renderer serves --
	// PostgreSQL, CockroachDB and YugabyteDB -- and PostgreSQL refuses
	// to take that away: `ALTER TABLE "users" ALTER COLUMN "id" DROP NOT NULL`
	// on a key column fails with `column "id" is in a primary key`
	// (SQLSTATE 42P16), so emitting it makes the whole plan unappliable rather
	// than merely verbose. ast.ColumnNode.Nullable does not carry the rule for
	// the AST, because SQLite does not have it (stokaro/ptah#1235), so the
	// dialects that do have it apply it where the dialect is known. The
	// CREATE TABLE path above writes PRIMARY KEY and NOT NULL together for the
	// same reason.
	if column.Nullable && !column.Primary {
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name))
	} else {
		r.updateNullValuesBeforeNotNull(tableName, op)
		if op.NotNullProof != "" {
			table, name := r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(op.NotNullProof)
			r.w.WriteLinef("ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s IS NOT NULL) NOT VALID;", table, name, r.escapeIdentifier(column.Name))
			r.w.WriteLinef("ALTER TABLE %s VALIDATE CONSTRAINT %s;", table, name)
			defer r.w.WriteLinef("ALTER TABLE %s DROP CONSTRAINT %s;", table, name)
		}
		if op.NotNullConstraintName != "" {
			r.w.WriteLinef("ALTER TABLE %s ADD CONSTRAINT %s NOT NULL %s;", r.escapeQualifiedIdentifier(tableName),
				r.escapeIdentifier(op.NotNullConstraintName), r.escapeIdentifier(column.Name))
			return
		}
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s SET NOT NULL;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name))
	}
}

// writeColumnDefaultChange writes the SET DEFAULT or DROP DEFAULT clause of a
// column modification.
func (r *Renderer) writeColumnDefaultChange(tableName string, column *ast.ColumnNode) {
	switch {
	case column.Default == nil:
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name))
	case column.Default.HasLiteral():
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s;",
			r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name),
			r.renderTypedDefaultLiteral(column.Type, column.Default.Value))
	case column.Default.Expression != "":
		r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s;", r.escapeQualifiedIdentifier(tableName), r.escapeIdentifier(column.Name), column.Default.Expression)
	}
}

// updateNullValuesBeforeNotNull fills a column's NULL rows with its declared
// default before SET NOT NULL, the value the author wrote for a row that
// states none.
//
// A column with no declared default is not filled. A value chosen by the
// column's type, such as 0, false, CURRENT_TIMESTAMP or the empty string, is
// data nobody wrote: filled with it, a change the server refuses reports
// success and leaves the rows rewritten. Atlas CE lets the statement
// fail with SQLSTATE 23502, and so does this (stokaro/ptah#3648). Nor is a
// column whose operation asks to omit the fill, which is how ptah-compat plans
// under PTAH_ATLAS_STRICT_COMPAT=1: Atlas CE writes no fill even where the
// column declares a default. Either way the plan says so in a comment beside
// the statement.
//
// Whether to fill is [notnullfill.FillsNullRows], the answer migration/safety
// judges the rendered statements by.
func (r *Renderer) updateNullValuesBeforeNotNull(tableName string, op *ast.ModifyColumnOperation) {
	column := op.Column
	if !notnullfill.FillsNullRows(op) {
		reason := "the column declares no default to fill it with"
		if notnullfill.DeclaresDefault(column) {
			reason = "this plan does not fill it with the column's default"
		}
		statement := "SET NOT NULL"
		if op.NotNullConstraintName != "" {
			statement = "ADD CONSTRAINT " + commentFragment(r.escapeIdentifier(op.NotNullConstraintName)) + " NOT NULL"
		}
		r.w.WriteLinef("-- %s: %s fails if any row of %s holds NULL in %s; %s.",
			r.dialectUpper, statement, commentFragment(r.escapeQualifiedIdentifier(tableName)), commentFragment(r.escapeIdentifier(column.Name)), reason)
		return
	}
	value := r.nullBackfillValue(column)
	columnIdentifier := r.escapeIdentifier(column.Name)
	// A plain UPDATE, not a DO block: an UPDATE that matches no row changes
	// nothing, and a DO block is a sublanguage whose effects a rehearsal on a
	// shared dev database cannot confine, so the replay guard refuses it.
	r.w.WriteLinef("UPDATE %s SET %s = %s WHERE %s IS NULL;",
		r.escapeQualifiedIdentifier(tableName), columnIdentifier, value, columnIdentifier)
}

// nullBackfillValue is the value updateNullValuesBeforeNotNull writes into a
// NULL row: the column's declared default, or empty when it declares none.
func (r *Renderer) nullBackfillValue(column *ast.ColumnNode) string {
	if column.Default == nil {
		return ""
	}
	if column.Default.Expression != "" {
		return column.Default.Expression
	}
	if column.Default.HasLiteral() {
		return r.renderDefaultLiteral(column.Default.Value)
	}
	return ""
}

// renderRoutineSetting spells one setting as a SET clause.
//
// The stored form is the catalog's, `name=value`; `FROM CURRENT` keeps its own
// words because the server resolved it and there is no value to write.
func renderRoutineSetting(setting string) string {
	name, value, found := strings.Cut(setting, "=")
	if !found {
		return "SET " + setting
	}
	return fmt.Sprintf("SET %s = %s", name, value)
}

// renderCreateFunction renders a CREATE FUNCTION statement for PostgreSQL
// routineAttributes assembles the clauses that follow a routine's signature,
// in the order PostgreSQL prints them back.
//
// Three of them are refused inside a procedure -- VOLATILE, LEAKPROOF and
// PARALLEL. Measured on PostgreSQL, a procedure carrying any of them answers
// `ERROR: invalid attribute in procedure definition`, while SECURITY is
// accepted on both kinds (stokaro/ptah#2435).
//
// A clause the routine does not state is not written. UNSAFE is the server's
// default PARALLEL level, so emitting it would change the DDL of every routine
// that never asked about parallelism. LANGUAGE is the exception: the server
// refuses a routine without one ("no language specified"), so a routine that
// declares none is written in plpgsql, the language PostgreSQL routines are in.
func routineAttributes(node *ast.CreateFunctionNode) ([]string, error) {
	properties, found, err := pgroutine.PropertiesOf(node.Facets)
	if err != nil {
		return nil, err
	}
	if found && node.IsProcedure() {
		return nil, fmt.Errorf("procedure %s cannot declare LEAKPROOF, STRICT or PARALLEL", node.Name)
	}
	language := node.Language
	if language == "" {
		language = pgroutine.Language
	}
	attributes := []string{"LANGUAGE " + routineLanguage(language)}
	if node.Security != "" {
		attributes = append(attributes, fmt.Sprintf("SECURITY %s", node.Security))
	}
	if node.IsProcedure() {
		return append(attributes, routineSettingClauses(node)...), nil
	}
	if node.Volatility != "" {
		attributes = append(attributes, node.Volatility)
	}
	attributes = append(attributes, properties.Clauses()...)
	return append(attributes, routineSettingClauses(node)...), nil
}

// routineSettingClauses renders the routine's own configuration settings.
//
// Without them Ptah emitted SECURITY DEFINER routines that no author could pin
// a search_path on (stokaro/ptah#2356).
func routineSettingClauses(node *ast.CreateFunctionNode) []string {
	clauses := make([]string, 0, len(node.Settings))
	for _, setting := range node.Settings {
		clauses = append(clauses, renderRoutineSetting(setting))
	}
	return clauses
}

func (r *Renderer) renderCreateFunction(node *ast.CreateFunctionNode) error {
	// A procedure decides against its own key. The two kinds are one catalog
	// object and one node, and they are still two different claims: SQL Server
	// hosts functions and no Ptah path reads a procedure back there
	// (stokaro/ptah#1722).
	if node.IsProcedure() {
		if r.refuses(capability.Procedures, "procedure", node.Name) {
			return nil
		}
	} else if r.refuses(capability.Functions, "function", node.Name) {
		return nil
	}
	// The comment follows the statement, whichever of the endings below
	// writes it.
	defer r.writeCreatedRoutineComment(node)

	// A plain CREATE for a routine the database does not have, and CREATE OR
	// REPLACE for one it has, so a plan says which of the two it does. CREATE
	// OR REPLACE also creates a routine that does not exist, so written for
	// both it hides whether the plan rewrites code that policies, triggers and
	// other roles already call. And a plain CREATE of a routine that does exist
	// fails with SQLSTATE 42723 instead of overwriting a definition the plan did
	// not know about. Measured on PostgreSQL 18.6.
	create := "CREATE"
	if node.Replace {
		create = "CREATE OR REPLACE"
	}
	parts := []string{create + " " + routineWord(node)}

	// Function parameters are raw SQL fragments; only the function identifier
	// is quoted here.
	parts = append(parts, r.escapeFunctionSignature(node.Name, node.Parameters))

	// Return type. A procedure has none: `CREATE PROCEDURE ... RETURNS` does
	// not parse, which is the property that separates the two statements.
	if node.Returns != "" && !node.IsProcedure() {
		parts = append(parts, "RETURNS", node.Returns)
	}

	routineproperties.Report(r.sink, r.dialect, node)
	attributes, err := routineAttributes(node)
	if err != nil {
		return err
	}

	if node.BodyKind == ast.FunctionBodyReturn || node.BodyKind == ast.FunctionBodyAtomic {
		parts = append(parts, attributes...)
		switch node.BodyKind {
		case ast.FunctionBodyReturn:
			r.w.WriteLinef("%s RETURN %s;", strings.Join(parts, " "), node.Body)
		case ast.FunctionBodyAtomic:
			r.w.WriteLinef("%s %s;", strings.Join(parts, " "), node.Body)
		}
		return nil
	}

	// Function body with dollar quoting
	quote := dollarQuote(node.Body)
	r.w.WriteLinef("%s AS %s", strings.Join(parts, " "), quote)
	r.w.WriteLinef("%s", node.Body)

	// Close the function with attributes
	if len(attributes) > 0 {
		r.w.WriteLinef("%s", quote)
		r.w.WriteLinef("%s;", strings.Join(attributes, " "))
		return nil
	}
	r.w.WriteLinef("%s;", quote)

	return nil
}

// dollarQuote answers a dollar quote that does not occur in body: `$$` where
// it can, and otherwise the first of `$ptah$`, `$ptah1$`, `$ptah2$`, ... that
// the body does not hold.
//
// The body is written between two of them and the server ends the literal at
// the first one it meets, so a body holding the quote is cut there and the
// rest is read as SQL. A body declared as `$f$SELECT $$x$$$f$`, or as the
// string `'SELECT $$x$$'`, holds `$$` (stokaro/ptah#3691).
func dollarQuote(body string) string {
	if !strings.Contains(body, "$$") {
		return "$$"
	}
	for index := 0; ; index++ {
		quote := "$ptah$"
		if index > 0 {
			quote = fmt.Sprintf("$ptah%d$", index)
		}
		if !strings.Contains(body, quote) {
			return quote
		}
	}
}

// renderCreatePolicy renders a CREATE POLICY statement for PostgreSQL RLS
func (r *Renderer) renderCreatePolicy(node *ast.CreatePolicyNode) error {
	if r.refuses(capability.RowLevelSecurity, "policy", policyIdentity(node.Name, node.Table)) {
		return nil
	}

	// If Replace is true, drop the policy first to avoid conflicts
	if node.Replace {
		r.w.WriteLinef("DROP POLICY IF EXISTS %s ON %s;", r.escapeIdentifier(node.Name), r.escapeQualifiedIdentifier(node.Table))
	}

	// Build CREATE POLICY statement
	var parts []string
	parts = append(parts, "CREATE POLICY", r.escapeIdentifier(node.Name), "ON", r.escapeQualifiedIdentifier(node.Table))

	// AS clause. PERMISSIVE is the server default and is left unwritten, so a
	// policy that never asked for restrictive renders exactly as before.
	if node.Restrictive {
		parts = append(parts, "AS", rlspolicy.AsClause(node.Restrictive))
	}

	// FOR clause
	if node.PolicyFor != "" {
		parts = append(parts, "FOR", node.PolicyFor)
	}

	// TO clause
	if node.ToRoles != "" {
		parts = append(parts, "TO", r.escapeRoleTargetList(node.ToRoles))
	}

	r.w.WriteLinef("%s", strings.Join(parts, " "))

	// USING clause
	if node.UsingExpression != "" {
		r.w.WriteLinef("    USING (%s)", sqlscript.Enclosed(node.UsingExpression))
	}

	// WITH CHECK clause
	if node.WithCheckExpression != "" {
		r.w.WriteLinef("    WITH CHECK (%s)", sqlscript.Enclosed(node.WithCheckExpression))
	}

	r.w.WriteLinef(";")
	r.writeCreatedObjectComment(ast.CommentedPolicy, r.scopedCommentTarget(node.Name, node.Table),
		policyIdentity(node.Name, node.Table), node.Comment)
	return nil
}

// renderAlterTableEnableRLS renders an ALTER TABLE ENABLE ROW LEVEL SECURITY statement
func (r *Renderer) renderAlterTableEnableRLS(node *ast.AlterTableEnableRLSNode) error {
	if r.refuses(capability.RowLevelSecurity, "row-level security", "on "+node.Table) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Build ALTER TABLE ENABLE ROW LEVEL SECURITY statement
	r.w.WriteLinef("ALTER TABLE %s ENABLE ROW LEVEL SECURITY;", r.escapeQualifiedIdentifier(node.Table))

	// FORCE is a second flag on the same relation rather than a stronger
	// ENABLE, so it is a second statement. Without it the table's owner reads
	// and writes past every policy.
	if node.Force {
		r.w.WriteLinef("ALTER TABLE %s FORCE ROW LEVEL SECURITY;", r.escapeQualifiedIdentifier(node.Table))
	}

	return nil
}

// renderDropFunction renders a DROP FUNCTION statement
func (r *Renderer) renderDropFunction(node *ast.DropFunctionNode) error {
	if node.IsProcedure() {
		if r.refuses(capability.Procedures, "procedure", node.Name) {
			return nil
		}
	} else if r.refuses(capability.Functions, "function", node.Name) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Build DROP FUNCTION statement. The verb has to match the object: a
	// server answers `DROP FUNCTION` aimed at a procedure with
	// `could not find a function named ...`, so the kind travels on the drop
	// as well as on the create (stokaro/ptah#1722).
	var parts []string
	if node.IsProcedure() {
		parts = append(parts, "DROP PROCEDURE")
	} else {
		parts = append(parts, "DROP FUNCTION")
	}

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	// Function parameters are raw SQL fragments; only the function identifier
	// is quoted here.
	//
	// A node that carries no argument list is dropped by its bare name rather
	// than with `()`. The two are different targets: `f()` names the
	// zero-argument overload specifically, so a drop of a routine that takes
	// arguments matched nothing and -- with IF EXISTS in front of it -- reported
	// success having removed nothing. PostgreSQL 10 and later accept the bare
	// name and refuse it only when it is ambiguous, which is a louder failure
	// than the silent one it replaces (stokaro/ptah#1722).
	//
	// An EMPTY argument list is the other case, and it renders `()`. That is
	// how a routine taking no arguments is addressed where its name is
	// overloaded; the bare name is refused there with `function name "f" is not
	// unique`, and IF EXISTS does not help, because the refusal is about
	// ambiguity rather than existence.
	targets := make([]string, 0, len(node.Others)+1)
	for _, target := range node.Targets() {
		if target.Parameters == nil {
			targets = append(targets, r.escapeQualifiedIdentifier(target.Name))
		} else {
			targets = append(targets, r.escapeFunctionSignature(target.Name, *target.Parameters))
		}
	}
	parts = append(parts, strings.Join(targets, ", "))

	if node.Cascade {
		parts = append(parts, "CASCADE")
	}

	r.w.WriteLinef("%s;", strings.Join(parts, " "))

	return nil
}

// sequenceIdentifier returns the escaped, optionally schema-qualified sequence
// identifier for name and schema.
func (r *Renderer) sequenceIdentifier(name, schema string) string {
	return r.escapeQualifiedIdentifier(schemamodel.QualifyTableName(schema, name))
}

// sequenceOwnedByClause renders the OWNED BY target of a sequence in schema:
// either NONE or a table.column reference.
//
// PostgreSQL requires the owning table to be in the sequence's schema, and a
// description writes the owner without a schema when it is there, so an owner
// written as table.column is rendered in schema. Rendered bare, the server
// resolves the table along the session's search path, which finds another
// table or none when schema is not its first schema.
func (r *Renderer) sequenceOwnedByClause(ownedBy, schema string) string {
	if strings.EqualFold(strings.TrimSpace(ownedBy), "NONE") {
		return "NONE"
	}
	if ref, ok := tableref.ParseColumn(ownedBy); ok && ref.Schema == "" && strings.TrimSpace(schema) != "" {
		ownedBy = tableref.Column(schema, ref.Table, ref.Column)
	}
	return r.escapeQualifiedIdentifier(ownedBy)
}

// sequenceOptions renders the shared CREATE/ALTER SEQUENCE option clauses in a
// stable order. Only set options are emitted; cache is the clause
// [Renderer.sequenceCache] renders, empty for none.
func sequenceOptions(asType string, start, increment, minValue, maxValue *int64, cache string, cycle *bool) []string {
	var parts []string
	if asType != "" {
		parts = append(parts, "AS "+asType)
	}
	if increment != nil {
		parts = append(parts, fmt.Sprintf("INCREMENT BY %d", *increment))
	}
	if minValue != nil {
		parts = append(parts, fmt.Sprintf("MINVALUE %d", *minValue))
	}
	if maxValue != nil {
		parts = append(parts, fmt.Sprintf("MAXVALUE %d", *maxValue))
	}
	if start != nil {
		parts = append(parts, fmt.Sprintf("START WITH %d", *start))
	}
	if cache != "" {
		parts = append(parts, cache)
	}
	if cycle != nil {
		if *cycle {
			parts = append(parts, "CYCLE")
		} else {
			parts = append(parts, "NO CYCLE")
		}
	}
	return parts
}

// sequenceCache renders a sequence's cache of cache values, or nothing for a
// nil cache. On CockroachDB a cache kept per session is PER SESSION CACHE n;
// CACHE n there is the cache each node keeps, and v26.4.1 keeps the two apart.
// PostgreSQL and YugabyteDB know no scope, so CACHE n is the cache everywhere
// else.
//
// A session cache of 1 sets the node cache to 1 too. PER SESSION CACHE 1
// turns the session cache off, and the node cache behind it takes effect: on
// v26.4.1 a sequence with PER NODE CACHE 10 behind PER SESSION CACHE 5 reads
// 10 after PER SESSION CACHE 1, and the next comparison plans the cache
// again. With both clauses it reads 1, the cache a cache of 1 means.
func (r *Renderer) sequenceCache(cache *int64, perSession bool) string {
	switch {
	case cache == nil:
		return ""
	case perSession && r.dialect == platform.CockroachDB && *cache > 1:
		return fmt.Sprintf("PER SESSION CACHE %d", *cache)
	case perSession && r.dialect == platform.CockroachDB:
		return fmt.Sprintf("PER SESSION CACHE %d PER NODE CACHE %d", *cache, *cache)
	default:
		return fmt.Sprintf("CACHE %d", *cache)
	}
}

// writeObjectSkipped records that a declared object is not emitted for this
// target, naming both the object kind and the object.
//
// Both the offline renderer and the migration planner pass through this
// renderer, so the skip diagnostic is the shared answer shape for a target that
// cannot host an object kind (stokaro/ptah#929).
func (r *Renderer) writeObjectSkipped(kind, name string) {
	r.writeObjectSkippedLine(kind, name)
	r.sink.Record(renderdiag.Omission{
		Reason:    renderdiag.ReasonUnsupported,
		Commented: true,
		Kind:      kind,
		Name:      name,
	})
}

// writeObjectSkippedLine writes the skip comment without recording anything.
//
// A caller that has more identity in hand than this line carries -- a table
// option knows the table it was declared on -- writes the line here and records
// the fuller record itself, so one skip never arrives as two records.
func (r *Renderer) writeObjectSkippedLine(kind, name string) {
	r.w.WriteLinef("-- %s: %s %s is not supported by this target; skipped.",
		r.dialectUpper, commentFragment(kind), commentFragment(name))
}

// commentFragment keeps diagnostic-only text inside one SQL line comment.
func commentFragment(value string) string {
	return strings.Join(strings.Fields(value), " ")
}

// refuses reports whether this target cannot host the named object, and writes
// a skip comment when it cannot. Capability-gated visitors use this helper so
// `schema render` and `schema apply --dry-run` cannot disagree by returning an
// error on one path and silently dropping the same object on the other.
func (r *Renderer) refuses(key capability.Capability, kind, name string) bool {
	if r.capabilities().Has(key) {
		return false
	}
	r.writeObjectSkipped(kind, name)
	return true
}

// objectCommentKeys names the capability that says a target stores a comment
// of each kind and reports it back. The statements are separate, and the
// engines take different subsets of them (stokaro/ptah#3627).
var objectCommentKeys = map[ast.CommentedObject]capability.Capability{
	ast.CommentedView:             capability.ViewComments,
	ast.CommentedSequence:         capability.SequenceComments,
	ast.CommentedDomain:           capability.DomainComments,
	ast.CommentedType:             capability.TypeComments,
	ast.CommentedExtension:        capability.ExtensionComments,
	ast.CommentedFunction:         capability.FunctionComments,
	ast.CommentedProcedure:        capability.ProcedureComments,
	ast.CommentedMaterializedView: capability.MaterializedViewComments,
	ast.CommentedTrigger:          capability.TriggerComments,
	ast.CommentedPolicy:           capability.PolicyComments,
	ast.CommentedIndex:            capability.IndexComments,
	ast.CommentedSchema:           capability.SchemaComments,
	ast.CommentedRole:             capability.RoleComments,
}

// renderObjectComment sets the comment of an object that already exists.
//
// A target that does not store the comment gets the named skip rather than
// the statement, as a create node's comment does: the comparison does not ask
// for a comment there, so a node that reaches this point was built by hand.
func (r *Renderer) renderObjectComment(node *ast.ObjectCommentNode) error {
	switch node.Object {
	case ast.CommentedExtension, ast.CommentedSchema, ast.CommentedRole:
		// An extension's and a role's name is database-wide, and a schema's
		// is its own namespace, so splitting one on a dot would name an
		// object that does not exist, for the reason renderExtension gives.
		return r.writeObjectComment(node.Object, r.escapeIdentifier(node.Name), node.Name, node.Comment)
	case ast.CommentedIndex:
		// An index is spelled the way DROP INDEX spells it: in its table's
		// schema, or as table@index on CockroachDB.
		return r.writeObjectComment(node.Object, r.qualifiedIndexTarget(node.Table, node.Name), node.Name, node.Comment)
	case ast.CommentedTrigger, ast.CommentedPolicy:
		if node.Table == "" {
			return fmt.Errorf("%w: %s: COMMENT ON %s %s names no table, and the statement addresses one ON its table",
				ptaherr.ErrInvalidSchemaDiff, r.dialect, node.Object, node.Name)
		}
		return r.writeObjectComment(node.Object, r.scopedCommentTarget(node.Name, node.Table),
			node.Name+" on "+node.Table, node.Comment)
	case ast.CommentedFunction, ast.CommentedProcedure:
		return r.writeObjectComment(node.Object, r.routineCommentTarget(node.Name, node.Arguments), node.Name, node.Comment)
	default:
		return r.writeObjectComment(node.Object, r.escapeQualifiedIdentifier(node.Name), node.Name, node.Comment)
	}
}

// scopedCommentTarget spells a trigger or a policy for COMMENT ON: the object's
// own name, which is scoped to its table, and the table after ON.
func (r *Renderer) scopedCommentTarget(name, table string) string {
	return r.escapeIdentifier(name) + " ON " + r.escapeQualifiedIdentifier(table)
}

// routineCommentTarget spells a function or a procedure for COMMENT ON. A
// routine may be overloaded, so the argument list is what selects one; nil
// leaves only the name, which a server resolves when the name has one
// overload and refuses when it has several.
func (r *Renderer) routineCommentTarget(name string, arguments *string) string {
	if arguments == nil {
		return r.escapeQualifiedIdentifier(name)
	}
	return r.escapeFunctionSignature(name, *arguments)
}

// writeCreatedRoutineComment writes the comment a function or a procedure is
// created with. The declared parameters are reduced to the routine's identity
// -- names, modes and types, without the defaults COMMENT ON refuses -- so the
// statement addresses the overload the CREATE just wrote.
func (r *Renderer) writeCreatedRoutineComment(node *ast.CreateFunctionNode) {
	object := ast.CommentedFunction
	if node.IsProcedure() {
		object = ast.CommentedProcedure
	}
	arguments := routineargs.Signature(node.Parameters)
	r.writeCreatedObjectComment(object, r.routineCommentTarget(node.Name, &arguments), node.Name, node.Comment)
}

// writeCreatedObjectComment writes the comment an object is created with,
// right after the statement that creates it. PostgreSQL has no comment clause
// on any of these statements, so the comment is a statement of its own; with
// no comment there is nothing to write, since a new object has none.
func (r *Renderer) writeCreatedObjectComment(object ast.CommentedObject, target, name, comment string) {
	if comment == "" {
		return
	}
	// The kinds passed here are the keys of objectCommentKeys, so the error
	// an unknown kind would produce cannot arise.
	_ = r.writeObjectComment(object, target, name, comment)
}

// writeObjectComment writes COMMENT ON for target, an escaped spelling of the
// object name names, or the named skip where the target does not store the
// kind's comment.
func (r *Renderer) writeObjectComment(object ast.CommentedObject, target, name, comment string) error {
	key, known := objectCommentKeys[object]
	if !known {
		return fmt.Errorf("%w: %s: COMMENT ON %q names no object kind this renderer comments",
			ptaherr.ErrUnsupportedFeature, r.dialect, string(object))
	}
	if r.refuses(key, strings.ToLower(string(object))+" comment", name) {
		return nil
	}
	r.w.WriteLinef("COMMENT ON %s %s IS %s;", object, target, r.commentLiteral(comment))
	return nil
}

// renderCreateSequence renders a CREATE SEQUENCE statement for PostgreSQL.
func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}

	parts := []string{"CREATE SEQUENCE"}
	if node.IfNotExists {
		parts = append(parts, "IF NOT EXISTS")
	}
	target := r.sequenceIdentifier(node.Name, node.Schema)
	parts = append(parts, target)

	var cycle *bool
	if node.Cycle {
		cycle = &node.Cycle
	}

	if r.capabilities().Has(capability.SequenceStartCounterOnly) {
		refused := refusedSequenceClauses(node.AsType, node.Increment, node.MinValue, node.MaxValue, node.Cache, cycle, node.OwnedBy)
		if len(refused) > 0 {
			r.writeSequenceClausesSkipped(node.Name, refused)
			return nil
		}
		if node.Start != nil {
			parts = append(parts, fmt.Sprintf("START COUNTER WITH %d", *node.Start))
		}
		r.w.WriteLinef("%s;", strings.Join(parts, " "))
		r.writeCreatedObjectComment(ast.CommentedSequence, target, node.Name, node.Comment)
		return nil
	}

	parts = append(parts, sequenceOptions(node.AsType, node.Start, node.Increment, node.MinValue, node.MaxValue,
		r.sequenceCache(node.Cache, node.CachePerSession), cycle)...)

	if node.OwnedBy != "" {
		parts = append(parts, "OWNED BY "+r.sequenceOwnedByClause(node.OwnedBy, node.Schema))
	}

	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	r.writeCreatedObjectComment(ast.CommentedSequence, target, node.Name, node.Comment)
	return nil
}

// refusedSequenceClauses lists the option clauses a node states that a
// start-counter-only grammar has no room for.
//
// Measured 2026-08-21 against the Cloud Spanner emulator behind PGAdapter
// 0.55.2, each on its own CREATE SEQUENCE: `INCREMENT BY` and `CACHE` and `AS`
// answer `Optional clause <name> is not supported in <CREATE SEQUENCE>
// statement`, `MINVALUE` answers the same for its clause, `CYCLE` answers
// `Optional clause <cycle> only support ` + "`NO CYCLE`" + ` as the value`, and
// `OWNED BY` answers the same shape for `NONE`. A bare sequence and
// `START COUNTER WITH n` are accepted (stokaro/ptah#1856).
//
// They are named rather than dropped. Emitting the sequence without a clause
// the declaration states would apply something the author did not write, and
// silently: the object would exist with different behavior and nothing would
// say so.
func refusedSequenceClauses(asType string, increment, minValue, maxValue, cache *int64, cycle *bool, ownedBy string) []string {
	var refused []string
	// A declared type that names the one type this grammar produces is
	// satisfied by leaving the clause off: the target's sequence is a 64-bit
	// integer and its catalog says so, which is what the reader normalizes to
	// bigint. Any other type is a different request and is named.
	if asType != "" && !isBigintSpelling(asType) {
		refused = append(refused, "AS")
	}
	if increment != nil {
		refused = append(refused, "INCREMENT BY")
	}
	if minValue != nil {
		refused = append(refused, "MINVALUE")
	}
	if maxValue != nil {
		refused = append(refused, "MAXVALUE")
	}
	if cache != nil {
		refused = append(refused, "CACHE")
	}
	if cycle != nil && *cycle {
		refused = append(refused, "CYCLE")
	}
	if ownedBy != "" {
		refused = append(refused, "OWNED BY")
	}
	return refused
}

// isBigintSpelling reports whether a declared sequence type names the 64-bit
// integer a start-counter-only target produces, under any of the spellings Ptah
// accepts for it.
func isBigintSpelling(asType string) bool {
	switch strings.ToLower(strings.TrimSpace(asType)) {
	case "bigint", "int8", "int64":
		return true
	default:
		return false
	}
}

// writeSequenceClausesSkipped names the clauses that kept a sequence from being
// rendered, in the shape writeObjectSkipped uses for a whole object.
func (r *Renderer) writeSequenceClausesSkipped(name string, clauses []string) {
	r.w.WriteLinef("-- %s: sequence %s states %s, which this target's CREATE SEQUENCE does not take; skipped.",
		r.dialectUpper, commentFragment(name), commentFragment(strings.Join(clauses, ", ")))
}

// renderAlterSequence renders an ALTER SEQUENCE statement for PostgreSQL. Only
// the set options are emitted; a node with no set options renders nothing.
func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}

	if r.capabilities().Has(capability.SequenceStartCounterOnly) {
		return r.renderStartCounterAlter(node)
	}

	options := sequenceOptions(node.AsType, node.Start, node.Increment, node.MinValue, node.MaxValue,
		r.sequenceCache(node.Cache, node.CachePerSession), node.Cycle)
	if node.OwnedBy != "" {
		options = append(options, "OWNED BY "+r.sequenceOwnedByClause(node.OwnedBy, node.Schema))
	}
	if len(options) == 0 {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("ALTER SEQUENCE %s %s;", r.sequenceIdentifier(node.Name, node.Schema), strings.Join(options, " "))
	return nil
}

// renderStartCounterAlter renders an ALTER SEQUENCE for a start-counter-only
// grammar, where the one accepted option moves the counter.
//
// Measured on the same endpoint: `ALTER SEQUENCE s RESTART COUNTER WITH 42` is
// accepted and the catalog then reports `counter_start_value` as 42, while
// `START COUNTER WITH` answers `Optional clause <start_counter> is not
// supported in <ALTER SEQUENCE> statement`. So a changed start is applicable
// and the comparison converges after it; every other option is named and
// skipped rather than rewritten into something with a different meaning.
func (r *Renderer) renderStartCounterAlter(node *ast.AlterSequenceNode) error {
	if refused := refusedSequenceClauses(
		node.AsType, node.Increment, node.MinValue, node.MaxValue, node.Cache, node.Cycle, node.OwnedBy,
	); len(refused) > 0 {
		r.writeSequenceClausesSkipped(node.Name, refused)
		return nil
	}
	if node.Start == nil {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("ALTER SEQUENCE %s RESTART COUNTER WITH %d;",
		r.sequenceIdentifier(node.Name, node.Schema), *node.Start)
	return nil
}

// renderDropSequence renders a DROP SEQUENCE statement for PostgreSQL.
func (r *Renderer) renderDropSequence(node *ast.DropSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"DROP SEQUENCE"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, r.sequenceIdentifier(node.Name, node.Schema))
	// A start-counter-only target takes RESTRICT alone: measured, CASCADE
	// answers `Only <RESTRICT> behavior is supported by <DROP> statement`
	// (SQLSTATE 0A000). Dropping the keyword silently would widen a drop the
	// author asked to cascade, so it is named instead (stokaro/ptah#1856).
	if node.Cascade && r.capabilities().Has(capability.SequenceStartCounterOnly) {
		r.writeSequenceClausesSkipped(node.Name, []string{"CASCADE"})
		return nil
	}
	if node.Cascade {
		parts = append(parts, "CASCADE")
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateView renders a CREATE VIEW statement.
func (r *Renderer) renderCreateView(node *ast.CreateViewNode) error {
	if r.refuses(capability.Views, "view", node.Name) {
		return nil
	}
	if err := viewrefusal.IfNotExists(r.dialect, node); err != nil {
		return err
	}
	if err := viewrefusal.Security(r.dialect, node); err != nil {
		return err
	}
	if err := viewrefusal.Definer(r.dialect, node); err != nil {
		return err
	}
	if err := viewrefusal.Attributes(r.dialect, node.Name, node.Attributes); err != nil {
		return err
	}

	create := "CREATE VIEW"
	if node.Replace {
		create = "CREATE OR REPLACE VIEW"
	}
	options, err := r.relationOptionsClause(capability.ViewOptions, "view", node.Name, node.Options)
	if err != nil {
		return err
	}
	target := r.escapeQualifiedIdentifier(node.Name)
	r.w.WriteLinef("%s %s%s AS", create, target, options)
	r.w.WriteLine(viewbody.Text(node.Body, node, r.dialect))
	r.w.WriteLine(";")
	r.writeCreatedObjectComment(ast.CommentedView, target, node.Name, node.Comment)
	return r.writeOwner(objectowner.View, node.Name, node.Owner)
}

// relationOptionsClause is the WITH clause that gives a view or a materialized
// view the options it carries, each `name=value` as pg_class.reloptions holds
// it, or empty for none. A target without key refuses options rather than
// writing the object without them.
func (r *Renderer) relationOptionsClause(key capability.Capability, kind, name string, options []string) (string, error) {
	if len(options) == 0 {
		return "", nil
	}
	written, err := r.relationOptionList(key, kind, name, options)
	if err != nil {
		return "", err
	}
	return " WITH (" + written + ")", nil
}

// relationOptionList spells options for a WITH clause or an ALTER ... SET,
// each `name=value` with the value written by [relationOptionValue].
//
// A name that is not a plain option name is refused rather than written into
// the statement, and so is every option on a target without key: the object
// written without them is not the one declared, and a comparison would find
// the option missing on every run.
func (r *Renderer) relationOptionList(key capability.Capability, kind, name string, options []string) (string, error) {
	if err := r.requireRelationOptions(key, kind, name, options); err != nil {
		return "", err
	}
	written := make([]string, 0, len(options))
	for _, option := range options {
		optionName, value, found := strings.Cut(option, "=")
		if !found || !isRelationOptionName(optionName) {
			return "", fmt.Errorf("%w: postgres: %s %s carries the option %q, which is not name=value",
				ptaherr.ErrInvalidSchemaDiff, kind, name, option)
		}
		written = append(written, optionName+"="+r.relationOptionValue(value))
	}
	return strings.Join(written, ", "), nil
}

// requireRelationOptions refuses options on a target without key.
func (r *Renderer) requireRelationOptions(key capability.Capability, kind, name string, options []string) error {
	if r.capabilities().Has(key) {
		return nil
	}
	return &ptaherr.CapabilityError{Dialect: r.dialect, Feature: string(key), Err: ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("%s: %s %s carries the options %s, which require target capability %s, unavailable on this %s target",
			r.dialect, kind, name, strings.Join(options, ", "), key, r.dialect)}
}

// relationOptionValue spells one option value: bare when it is a number in the
// spelling PostgreSQL stores for it or a word, and as a string literal
// otherwise.
//
// PostgreSQL stores a string literal as written, so `security_barrier='on'`
// and `fillfactor='070'` come back unchanged, and a bare number as the number
// it reads, so a bare 070 would come back as 70. CockroachDB takes only the
// bare spelling: measured on v26.2.11 and v26.3.2, `security_invoker='true'`
// is a syntax error where `security_invoker=true` is accepted.
func (r *Renderer) relationOptionValue(value string) string {
	if isBareOptionValue(value) {
		return value
	}
	return r.escapeValue(value)
}

// isBareOptionValue reports whether value can be written without quotes and
// read back as written: an unsigned decimal number without a leading zero
// before its digits, or a word of letters, digits and underscores that starts
// with a letter.
func isBareOptionValue(value string) bool {
	if value == "" {
		return false
	}
	if whole, fraction, decimal := strings.Cut(value, "."); isDigits(whole) && (!decimal || isDigits(fraction)) {
		return whole == "0" || !strings.HasPrefix(whole, "0")
	}
	for i, c := range value {
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// isDigits reports whether text is one or more decimal digits.
func isDigits(text string) bool {
	return text != "" && strings.Trim(text, "0123456789") == ""
}

// isRelationOptionName reports whether name is spelled like a relation option:
// lower-case letters, digits and underscores, and a dot before the option of
// a TOAST table.
func isRelationOptionName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

// renderAlterViewOptions changes the options a view or a materialized view
// holds in place: one ALTER ... SET for the options it sets and one ALTER ...
// RESET for the ones it removes. A RESET of an option the view does not hold
// is accepted and does nothing, so the statement does not depend on the
// options the view holds when it runs.
func (r *Renderer) renderAlterViewOptions(node *ast.AlterViewOptionsNode) error {
	kind, key, statement := "view", capability.ViewOptions, "ALTER VIEW"
	if node.Materialized {
		kind, key, statement = "materialized view", capability.MaterializedViewOptions, "ALTER MATERIALIZED VIEW"
	}
	if len(node.Set) == 0 && len(node.Reset) == 0 {
		return fmt.Errorf("%w: postgres: the option change of %s %s sets and resets nothing", ptaherr.ErrInvalidSchemaDiff, kind, node.Name)
	}
	target := r.escapeQualifiedIdentifier(node.Name)
	if len(node.Set) > 0 {
		set, err := r.relationOptionList(key, kind, node.Name, node.Set)
		if err != nil {
			return err
		}
		r.w.WriteLinef("%s %s SET (%s);", statement, target, set)
	}
	if len(node.Reset) > 0 {
		if err := r.requireRelationOptions(key, kind, node.Name, node.Reset); err != nil {
			return err
		}
		for _, option := range node.Reset {
			if !isRelationOptionName(option) {
				return fmt.Errorf("%w: postgres: %s %s resets %q, which is not an option name",
					ptaherr.ErrInvalidSchemaDiff, kind, node.Name, option)
			}
		}
		r.w.WriteLinef("%s %s RESET (%s);", statement, target, strings.Join(node.Reset, ", "))
	}
	return nil
}

// renderDropView renders a DROP VIEW statement.
func (r *Renderer) renderDropView(node *ast.DropViewNode) error {
	if r.refuses(capability.Views, "view", node.Name) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"DROP VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, r.escapeQualifiedIdentifier(node.Name))
	if node.Cascade {
		parts = append(parts, "CASCADE")
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateMaterializedView renders a CREATE MATERIALIZED VIEW statement.
func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	if r.refuses(capability.MaterializedViews, "materialized view", node.Name) {
		return nil
	}

	if node.SwapIndexes != nil {
		return r.renderMaterializedSwap(node)
	}
	options, err := r.relationOptionsClause(capability.MaterializedViewOptions, "materialized view", node.Name, node.Options)
	if err != nil {
		return err
	}
	target := r.escapeQualifiedIdentifier(node.Name)
	r.w.WriteLinef("CREATE MATERIALIZED VIEW %s%s AS", target, options)
	r.w.WriteLine(strings.TrimSpace(node.Body))
	r.w.WriteLine(";")
	r.writeCreatedObjectComment(ast.CommentedMaterializedView, target, node.Name, node.Comment)
	return r.writeOwner(objectowner.MaterializedView, node.Name, node.Owner)
}

// renderAlterOwner gives an existing view or materialized view to a role, or
// gives a routine a plan creates again back to the role that owned it. Ptah
// manages the owner of no routine, so any other change of one is refused.
func (r *Renderer) renderAlterOwner(node *ast.AlterOwnerNode) error {
	kind := objectowner.Kind(node.Kind)
	if node.Restored && (node.Kind == descriptor.OwnerKindFunction || node.Kind == descriptor.OwnerKindProcedure) {
		if err := objectowner.ValidateRole(node.Owner); err != nil {
			return fmt.Errorf("%s %s: %w", kind.Label(), node.Name, err)
		}
		r.w.WriteLinef("ALTER %s %s OWNER TO %s;", node.Kind, r.routineCommentTarget(node.Name, &node.Arguments), r.escapeIdentifier(node.Owner))
		return nil
	}
	if !slices.Contains(objectowner.Kinds(), kind) {
		return fmt.Errorf("%w: %s: giving a %s to a role, which Ptah does not manage",
			ptaherr.ErrUnsupportedFeature, r.dialect, strings.ToLower(node.Kind))
	}
	// A change of owner names the role it gives the object to, where a view
	// that names none is simply unmanaged.
	if err := objectowner.ValidateRole(node.Owner); err != nil {
		return fmt.Errorf("%s %s: %w", kind.Label(), node.Name, err)
	}
	return r.writeOwner(kind, node.Name, node.Owner)
}

// writeOwner writes the ALTER ... OWNER TO that gives the object of kind named
// name to owner, and nothing for an empty owner. A target whose descriptor
// does not list the kind among its managed owner kinds refuses it, so an
// owner is never written to a server whose read would not report it back.
func (r *Renderer) writeOwner(kind objectowner.Kind, name, owner string) error {
	if owner == "" {
		return nil
	}
	if !objectowner.Manages(r.dialect, kind) {
		return &ptaherr.CapabilityError{
			Dialect: r.dialect, Feature: kind.Label() + " owner", Err: ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("%s %s declares owner %q, and Ptah does not manage the owner of a %s on %s",
				kind.Label(), name, owner, kind.Label(), r.dialect),
		}
	}
	if err := objectowner.ValidateRole(owner); err != nil {
		return fmt.Errorf("%s %s: %w", kind.Label(), name, err)
	}
	r.w.WriteLinef("ALTER %s %s OWNER TO %s;", kind, r.escapeQualifiedIdentifier(name), r.escapeIdentifier(owner))
	return nil
}

// renderDropMaterializedView renders a DROP MATERIALIZED VIEW statement.
func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	if r.refuses(capability.MaterializedViews, "materialized view", node.Name) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"DROP MATERIALIZED VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, r.escapeQualifiedIdentifier(node.Name))
	if node.Cascade {
		parts = append(parts, "CASCADE")
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	if r.refuses(capability.MaterializedViews, "materialized view", node.Name) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"REFRESH MATERIALIZED VIEW"}
	if node.Concurrently {
		parts = append(parts, "CONCURRENTLY")
	}
	parts = append(parts, r.escapeQualifiedIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// routineWord is the keyword that names the routine a node creates.
func routineWord(node *ast.CreateFunctionNode) string {
	if node.IsProcedure() {
		return "PROCEDURE"
	}
	return "FUNCTION"
}

// renderCreateTrigger renders PostgreSQL trigger creation plus its linked
// trigger function.
func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	// The linked trigger function below is part of the trigger rather than a
	// function the schema declared, so one key answers for the pair and one
	// comment names the object the author actually wrote.
	if r.refuses(capability.Triggers, "trigger", node.Name) {
		return nil
	}
	// PostgreSQL disables a trigger with ALTER TABLE and has no row aliases.
	// Rendering the trigger without them
	// would create one that fires where the declaration says it does not.
	if node.StatesRowAliasesOrStatus() {
		return unsupportedFeaturef("trigger %q names Oracle row aliases or a trigger status, which Ptah does not render for PostgreSQL", node.Name)
	}

	functionName := node.FunctionName
	if functionName == "" {
		functionName = schemamodel.Trigger{Table: node.Table, Name: node.Name}.FunctionName()
	}

	// An external function is referenced, never defined: emitting a body for it
	// would overwrite whatever it already contains.
	if !node.ExternalFunction {
		body := triggerdef.Block(node.Body, r.dialect)
		quote := dollarQuote(body)
		// The function is the trigger's own, so it exists exactly when the
		// trigger does: a replaced trigger replaces it, and a new one creates
		// it, for the reason renderCreateFunction gives.
		create := "CREATE FUNCTION"
		if node.Replace {
			create = "CREATE OR REPLACE FUNCTION"
		}
		r.w.WriteLinef("%s %s()", create, r.escapeQualifiedIdentifier(functionName))
		r.w.WriteLinef("RETURNS trigger AS %s", quote)
		r.w.WriteLine(body)
		r.w.WriteLinef("%s LANGUAGE plpgsql;", quote)
	}

	if node.Replace && !r.capabilities().Has(capability.CreateOrReplaceTrigger) {
		r.w.WriteLinef("DROP TRIGGER IF EXISTS %s ON %s;", r.escapeIdentifier(node.Name), r.escapeQualifiedIdentifier(node.Table))
	}

	create := "CREATE TRIGGER"
	if node.Replace && r.capabilities().Has(capability.CreateOrReplaceTrigger) {
		create = "CREATE OR REPLACE TRIGGER"
	}

	forEach := node.ForEach
	if forEach == "" {
		forEach = "ROW"
	}
	functionArguments := node.FunctionArguments()
	arguments := make([]string, len(functionArguments))
	for i, value := range functionArguments {
		quoted := strings.ReplaceAll(value, "'", "''")
		if strings.Contains(value, `\`) {
			quoted = strings.ReplaceAll(quoted, `\`, `\\`)
			arguments[i] = "E'" + quoted + "'"
		} else {
			arguments[i] = "'" + quoted + "'"
		}
	}
	r.w.WriteLinef("%s %s %s %s ON %s%s FOR EACH %s%s EXECUTE FUNCTION %s(%s);",
		create,
		r.escapeIdentifier(node.Name),
		node.Timing,
		node.Event,
		r.escapeQualifiedIdentifier(node.Table),
		r.triggerReferencingClause(node),
		forEach,
		triggerWhenClause(node),
		r.escapeQualifiedIdentifier(functionName), strings.Join(arguments, ", "))
	r.writeCreatedObjectComment(ast.CommentedTrigger, r.scopedCommentTarget(node.Name, node.Table),
		node.Name+" on "+node.Table, node.Comment)
	return nil
}

// triggerReferencingClause is the REFERENCING clause naming a trigger's
// transition tables, with a leading space, or "" when it declares none.
func (r *Renderer) triggerReferencingClause(node *ast.CreateTriggerNode) string {
	var tables []string
	if node.OldTable != "" {
		tables = append(tables, "OLD TABLE AS "+r.escapeIdentifier(node.OldTable))
	}
	if node.NewTable != "" {
		tables = append(tables, "NEW TABLE AS "+r.escapeIdentifier(node.NewTable))
	}
	if len(tables) == 0 {
		return ""
	}
	return " REFERENCING " + strings.Join(tables, " ")
}

// triggerWhenClause is a trigger's WHEN clause, with a leading space, or ""
// when it fires unconditionally.
func triggerWhenClause(node *ast.CreateTriggerNode) string {
	if strings.TrimSpace(node.When) == "" {
		return ""
	}
	return " WHEN (" + strings.TrimSpace(node.When) + ")"
}

// routineLanguage receives a catalog name, never a SQL fragment.
func routineLanguage(name string) string {
	// SQL and PLPGSQL are also accepted as keywords in declarations.
	if strings.EqualFold(name, "sql") || strings.EqualFold(name, "plpgsql") {
		return name
	}
	for i, c := range name {
		if c >= 'a' && c <= 'z' || c == '_' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return sqlident.Quote(platform.Postgres, name)
	}
	return name
}

func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	if r.refuses(capability.Triggers, "trigger", node.Name) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"DROP TRIGGER"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, r.escapeIdentifier(node.Name), "ON", r.escapeQualifiedIdentifier(node.Table))
	if node.Cascade {
		parts = append(parts, "CASCADE")
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	if node.ExternalFunction {
		return nil
	}

	functionName := node.FunctionName
	if functionName == "" {
		functionName = schemamodel.Trigger{Table: node.Table, Name: node.Name}.FunctionName()
	}
	// The function is the trigger's own, so it exists exactly when the
	// trigger does, and the trigger's guard speaks for both.
	guard := ""
	if node.IfExists {
		guard = "IF EXISTS "
	}
	r.w.WriteLinef("DROP FUNCTION %s%s();", guard, r.escapeQualifiedIdentifier(functionName))
	return nil
}

// renderDropPolicy renders a DROP POLICY statement
func (r *Renderer) renderDropPolicy(node *ast.DropPolicyNode) error {
	if r.refuses(capability.RowLevelSecurity, "policy", policyIdentity(node.Name, node.Table)) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Build DROP POLICY statement
	var parts []string
	parts = append(parts, "DROP POLICY")

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, r.escapeIdentifier(node.Name), "ON", r.escapeQualifiedIdentifier(node.Table))

	r.w.WriteLinef("%s;", strings.Join(parts, " "))

	return nil
}

// renderAlterTableForceRLS renders ALTER TABLE ... [NO] FORCE ROW LEVEL SECURITY.
func (r *Renderer) renderAlterTableForceRLS(node *ast.AlterTableForceRLSNode) error {
	if r.refuses(capability.RowLevelSecurity, "row-level security", "on "+node.Table) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	keyword := "FORCE"
	if node.NoForce {
		keyword = "NO FORCE"
	}
	r.w.WriteLinef("ALTER TABLE %s %s ROW LEVEL SECURITY;", r.escapeQualifiedIdentifier(node.Table), keyword)
	return nil
}

// renderAlterTableDisableRLS renders an ALTER TABLE DISABLE ROW LEVEL SECURITY statement
func (r *Renderer) renderAlterTableDisableRLS(node *ast.AlterTableDisableRLSNode) error {
	if r.refuses(capability.RowLevelSecurity, "row-level security", "on "+node.Table) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Build ALTER TABLE DISABLE ROW LEVEL SECURITY statement
	r.w.WriteLinef("ALTER TABLE %s DISABLE ROW LEVEL SECURITY;", r.escapeQualifiedIdentifier(node.Table))

	return nil
}

// renderCreateRole renders a CREATE ROLE statement for PostgreSQL
func (r *Renderer) renderCreateRole(node *ast.CreateRoleNode) error {
	if r.refuses(capability.RoleManagement, "role", node.Name) {
		return nil
	}
	cockroach := r.dialect == platform.CockroachDB
	if cockroach {
		attributes := roleAttributes{superuser: node.Superuser, inherit: node.Inherit}
		if err := attributes.cockroachError("CREATE ROLE", node.Name); err != nil {
			return err
		}
	}
	settings, err := r.lowerRoleFacets(node)
	if err != nil {
		return err
	}

	// Build CREATE ROLE statement
	var parts []string
	parts = append(parts, "CREATE ROLE", r.escapeIdentifier(node.Name))

	// Add role attributes
	var attributes []string

	if node.Login {
		attributes = append(attributes, "LOGIN")
	} else {
		attributes = append(attributes, "NOLOGIN")
	}

	if node.Password != "" {
		attributes = append(attributes, r.passwordClause(node.Name, node.Password))
	}

	// CockroachDB has neither SUPERUSER nor INHERIT; see cockroach_roles.go.
	// What it cannot express was refused above, so leaving the words out
	// keeps what the role declared.
	if !cockroach {
		if node.Superuser {
			attributes = append(attributes, "SUPERUSER")
		} else {
			attributes = append(attributes, "NOSUPERUSER")
		}
	}

	if node.CreateDB {
		attributes = append(attributes, "CREATEDB")
	} else {
		attributes = append(attributes, "NOCREATEDB")
	}

	if node.CreateRole {
		attributes = append(attributes, "CREATEROLE")
	} else {
		attributes = append(attributes, "NOCREATEROLE")
	}

	if !cockroach {
		if node.Inherit {
			attributes = append(attributes, "INHERIT")
		} else {
			attributes = append(attributes, "NOINHERIT")
		}
	}

	access := ast.SetRoleAccessOperation{ConnectionLimit: node.ConnectionLimit, ValidUntil: node.ValidUntil}
	if node.BypassRLS {
		access.BypassRLS = &node.BypassRLS
	}
	extra, err := r.roleAccess(access)
	if err != nil {
		return err
	}
	attributes = append(attributes, extra...)
	if node.Replication {
		attributes = append(attributes, "REPLICATION")
	} else {
		attributes = append(attributes, "NOREPLICATION")
	}

	// Combine role name and attributes
	if len(attributes) > 0 {
		parts = append(parts, "WITH", strings.Join(attributes, " "))
	}

	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	r.writeCreatedObjectComment(ast.CommentedRole, r.escapeIdentifier(node.Name), node.Name, node.Comment)

	return r.renderFacetStatements(settings)
}

// renderDropRole renders a DROP ROLE statement for PostgreSQL
func (r *Renderer) renderDropRole(node *ast.DropRoleNode) error {
	if r.refuses(capability.RoleManagement, "role", node.Name) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Build DROP ROLE statement
	var parts []string
	parts = append(parts, "DROP ROLE")

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, r.escapeIdentifier(node.Name))

	r.w.WriteLinef("%s;", strings.Join(parts, " "))

	return nil
}

// renderGrantPrivilege renders a GRANT statement for PostgreSQL.
func (r *Renderer) renderGrantPrivilege(node *ast.GrantPrivilegeNode) error {
	if err := grantrefusal.Path(r.dialect, "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	privileges := r.privilegeList(node.Privileges, node.Columns)
	if privileges == "" {
		return fmt.Errorf("GRANT requires at least one privilege")
	}
	if node.Role == "" {
		return fmt.Errorf("GRANT requires a role")
	}
	if node.ObjectType == "" || node.ObjectName == "" {
		return fmt.Errorf("GRANT requires an object type and object name")
	}
	if r.refuses(capability.RoleManagement, "grant", grantIdentity("on", node.ObjectName, "to", node.Role)) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	grantOption := ""
	if node.WithOption {
		grantOption = " WITH GRANT OPTION"
	}
	r.w.WriteLinef("GRANT %s ON %s %s TO %s%s;",
		privileges, node.ObjectType, r.grantTarget(node.ObjectType, node.ObjectName, node.Arguments),
		r.escapeRoleTarget(node.Role), grantOption)
	return nil
}

// renderGrantRoleMembership writes `GRANT role TO member`, with the options the
// node states. PostgreSQL 16 and later spell each option `ADMIN|INHERIT|SET
// TRUE|FALSE`, and the statement changes those options on a membership that
// exists. Earlier lines know `WITH ADMIN OPTION` only, so an INHERIT or SET
// option is refused there, and ADMIN false is the absence of the clause.
func (r *Renderer) renderGrantRoleMembership(node *ast.GrantRoleMembershipNode) error {
	caps := r.capabilities()
	if !caps.Has(capability.RoleMembership) {
		return grantrefusal.Membership(r.dialect, caps, "ADD "+node.Member+" TO "+node.Role)
	}
	var options []string
	if node.Admin != nil {
		if err := grantrefusal.MembershipOption(r.dialect, caps, capability.RoleMembershipAdmin, node.Role, node.Member, "WITH ADMIN OPTION"); err != nil {
			return err
		}
		switch {
		case caps.Has(capability.RoleMembershipInheritSet):
			options = append(options, "ADMIN "+strings.ToUpper(strconv.FormatBool(*node.Admin)))
		case *node.Admin:
			options = append(options, "ADMIN OPTION")
		}
	}
	for _, option := range []struct {
		name  string
		value *bool
	}{{"INHERIT", node.Inherit}, {"SET", node.Set}} {
		if option.value == nil {
			continue
		}
		if err := grantrefusal.MembershipOption(r.dialect, caps, capability.RoleMembershipInheritSet, node.Role, node.Member, "WITH "+option.name); err != nil {
			return err
		}
		options = append(options, option.name+" "+strings.ToUpper(strconv.FormatBool(*option.value)))
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	clause := ""
	if len(options) > 0 {
		clause = " WITH " + strings.Join(options, ", ")
	}
	r.w.WriteLinef("GRANT %s TO %s%s;", r.escapeIdentifier(node.Role), r.escapeIdentifier(node.Member), clause)
	return nil
}

// renderRevokeRoleMembership writes `REVOKE role FROM member`, or `REVOKE
// ADMIN OPTION FOR role FROM member`, which keeps the membership.
func (r *Renderer) renderRevokeRoleMembership(node *ast.RevokeRoleMembershipNode) error {
	caps := r.capabilities()
	if !caps.Has(capability.RoleMembership) {
		return grantrefusal.Membership(r.dialect, caps, "DROP "+node.Member+" FROM "+node.Role)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	optionFor := ""
	if node.AdminOptionFor {
		if err := grantrefusal.MembershipOption(r.dialect, caps, capability.RoleMembershipAdmin, node.Role, node.Member, "REVOKE ADMIN OPTION FOR"); err != nil {
			return err
		}
		optionFor = "ADMIN OPTION FOR "
	}
	r.w.WriteLinef("REVOKE %s%s FROM %s;", optionFor, r.escapeIdentifier(node.Role), r.escapeIdentifier(node.Member))
	return nil
}

// grantTarget spells the object of a GRANT or REVOKE. A routine carries its
// argument types in parentheses, because PostgreSQL resolves an overloaded
// name by them; the types are written as the declaration or the catalog
// spelled them, which PostgreSQL reads back either way.
func (r *Renderer) grantTarget(objectType, objectName, arguments string) string {
	switch strings.ToUpper(objectType) {
	case "SCHEMA", "DATABASE", "TABLESPACE", "LANGUAGE", "FOREIGN DATA WRAPPER", "FOREIGN SERVER", "PARAMETER":
		// These targets take a single name. A dot belongs to that name.
		return r.escapeIdentifier(objectName)
	case "FUNCTION", "PROCEDURE", "ROUTINE":
		return r.escapeQualifiedIdentifier(objectName) + "(" + strings.TrimSpace(arguments) + ")"
	default:
		return r.escapeQualifiedIdentifier(objectName)
	}
}

// privilegeList renders the privileges of a GRANT or REVOKE, each followed by
// the column list it is limited to when there is one: UPDATE (a, b). It is
// empty when there are no privileges.
func (r *Renderer) privilegeList(privileges, columns []string) string {
	if len(columns) == 0 {
		return strings.Join(privileges, ", ")
	}
	quoted := make([]string, 0, len(columns))
	for _, column := range columns {
		quoted = append(quoted, r.escapeIdentifier(column))
	}
	list := " (" + strings.Join(quoted, ", ") + ")"
	named := make([]string, 0, len(privileges))
	for _, privilege := range privileges {
		named = append(named, privilege+list)
	}
	return strings.Join(named, ", ")
}

// renderRevokePrivilege renders a REVOKE statement for PostgreSQL.
func (r *Renderer) renderRevokePrivilege(node *ast.RevokePrivilegeNode) error {
	if err := grantrefusal.Path(r.dialect, "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	privileges := r.privilegeList(node.Privileges, node.Columns)
	if privileges == "" {
		return fmt.Errorf("REVOKE requires at least one privilege")
	}
	if node.Role == "" {
		return fmt.Errorf("REVOKE requires a role")
	}
	if node.ObjectType == "" || node.ObjectName == "" {
		return fmt.Errorf("REVOKE requires an object type and object name")
	}
	if r.refuses(capability.RoleManagement, "revoke", grantIdentity("on", node.ObjectName, "from", node.Role)) {
		return nil
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	prefix := "REVOKE"
	if node.GrantOptionFor {
		prefix = "REVOKE GRANT OPTION FOR"
	}
	r.w.WriteLinef("%s %s ON %s %s FROM %s;",
		prefix, privileges, node.ObjectType, r.grantTarget(node.ObjectType, node.ObjectName, node.Arguments),
		r.escapeRoleTarget(node.Role))
	return nil
}

// renderRawSQL renders a literal SQL fragment verbatim and appends a trailing
// semicolon if the fragment doesn't already end with one. The caller owns
// correctness of the embedded SQL. The trailing `;` is essential — downstream
// SplitSQLStatements (used by the migrator to apply each statement separately
// for MySQL compatibility) tokenizes on semicolons, and a dollar-quoted body
// that ends with `$tag$\n` would otherwise merge with the following statement
// into one chunk that Postgres rejects with `syntax error at or near "DO"`.
func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	sql := node.SQL
	if !strings.HasSuffix(strings.TrimRight(sql, "\r\n\t "), ";") {
		sql += ";"
	}
	r.w.WriteLine(sql)
	return nil
}

// renderAlterRole renders an ALTER ROLE statement for PostgreSQL
func (r *Renderer) renderAlterRole(node *ast.AlterRoleNode) error {
	if r.refuses(capability.RoleManagement, "role", node.Name) {
		return nil
	}

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	// Process each operation
	for _, operation := range node.Operations {
		if err := r.renderRoleOperation(node.Name, operation); err != nil {
			return err
		}
	}

	return nil
}

// policyIdentity and grantIdentity name a row-level-security policy and a
// privilege grant in a skip comment.
//
// Neither object is identified by a bare name. A policy called
// "tenant_isolation" can exist on several tables at once, and a grant has no
// name at all -- it is the pair (object, role). Both spellings are built from
// only the fields BOTH paths carry identically: the offline converter emits one
// grant node per declared grant with every privilege on it, while the planner
// emits one per (grant, privilege) pair, so naming the privileges here would
// make the two paths describe the same refused grant differently.
func policyIdentity(name, table string) string {
	return name + " on " + table
}

func grantIdentity(objectPreposition, objectName, rolePreposition, role string) string {
	return objectPreposition + " " + objectName + " " + rolePreposition + " " + role
}

// renderRoleOperation renders a single role operation as an ALTER ROLE statement
func (r *Renderer) renderRoleOperation(roleName string, operation ast.RoleOperation) error {
	var parts []string
	parts = append(parts, "ALTER ROLE", r.escapeIdentifier(roleName))

	switch op := operation.(type) {
	case *ast.SetPasswordOperation:
		parts = append(parts, r.passwordClause(roleName, op.Password))

	case *ast.SetLoginOperation:
		if op.Login {
			parts = append(parts, "LOGIN")
		} else {
			parts = append(parts, "NOLOGIN")
		}

	case *ast.SetSuperuserOperation:
		if r.dialect == platform.CockroachDB {
			return cockroachAlterRoleError(roleName, "SUPERUSER")
		}
		if op.Superuser {
			parts = append(parts, "SUPERUSER")
		} else {
			parts = append(parts, "NOSUPERUSER")
		}

	case *ast.SetCreateDBOperation:
		if op.CreateDB {
			parts = append(parts, "CREATEDB")
		} else {
			parts = append(parts, "NOCREATEDB")
		}

	case *ast.SetCreateRoleOperation:
		if op.CreateRole {
			parts = append(parts, "CREATEROLE")
		} else {
			parts = append(parts, "NOCREATEROLE")
		}

	case *ast.SetInheritOperation:
		if r.dialect == platform.CockroachDB {
			return cockroachAlterRoleError(roleName, "INHERIT")
		}
		if op.Inherit {
			parts = append(parts, "INHERIT")
		} else {
			parts = append(parts, "NOINHERIT")
		}

	case *ast.SetRoleAccessOperation:
		extra, err := r.roleAccess(*op)
		if err != nil {
			return err
		}
		if len(extra) == 0 {
			return fmt.Errorf("empty role access operation")
		}
		parts = append(parts, extra...)
	case *ast.SetReplicationOperation:
		if op.Replication {
			parts = append(parts, "REPLICATION")
		} else {
			parts = append(parts, "NOREPLICATION")
		}

	default:
		return fmt.Errorf("unsupported alter role operation: %T", operation)
	}

	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// passwordClause sets the password declared for role. A declared password,
// or a password hash, is never written: the clause names the variable the
// PostgreSQL writer reads it from when the statement runs (see
// [rolepassword.Statement]), and PostgreSQL takes a hash in the same clause.
// An empty password is no secret, and is written as the empty string.
func (r *Renderer) passwordClause(role, password string) string {
	if password == "" {
		return "PASSWORD " + r.escapeValue(password)
	}
	return "PASSWORD " + rolepassword.Statement(role, password)
}

// uniqueConstraintUnsupported is the refusal a target without
// [capability.UniqueConstraints] gets. It names the remedy, because the target
// that has this capability false is the one whose server names it too: Spanner
// answers `<UNIQUE> constraint is not supported, create a unique index
// instead.`
//
// Refused rather than lowered to that index. A declaration says constraint and
// the author gets a constraint or an error, which is the same answer SERIAL
// gets on the dialects that have no auto-increment: a construct the target
// cannot host is not quietly replaced by a different object with a different
// name in the catalog (stokaro/ptah#2585).
func (r *Renderer) uniqueConstraintUnsupported(name string, columns []string) error {
	subject := fmt.Sprintf("the UNIQUE constraint on (%s)", strings.Join(columns, ", "))
	if name != "" {
		subject = fmt.Sprintf("UNIQUE constraint %q", name)
	}
	return unsupportedFeaturef(
		"%s: %s cannot be rendered: this target has no UNIQUE constraint and takes the same "+
			"guarantee as a unique index — declare a unique index on those columns instead",
		r.dialect, subject)
}

func unsupportedFeaturef(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ptaherr.ErrUnsupportedFeature, fmt.Sprintf(format, args...))
}

// alterConstraintSQL renders ALTER TABLE ... ALTER CONSTRAINT, naming only the
// properties the operation changes.
func alterConstraintSQL(r *Renderer, table string, op *ast.AlterConstraintOperation) string {
	sql := fmt.Sprintf("ALTER TABLE %s ALTER CONSTRAINT %s",
		r.escapeQualifiedIdentifier(table), r.escapeIdentifier(op.ConstraintName))
	if op.Deferrable != nil {
		if *op.Deferrable {
			sql += " DEFERRABLE"
		} else {
			sql += " NOT DEFERRABLE"
		}
	}
	switch op.Initially {
	case "deferred":
		sql += " INITIALLY DEFERRED"
	case "immediate":
		sql += " INITIALLY IMMEDIATE"
	}
	return sql
}

// generatedKind is the kind clause of generated column column: STORED where
// the column names no kind or STORED, and VIRTUAL where it names VIRTUAL and
// the target has [capability.VirtualGeneratedColumns]. Any other kind, and a
// VIRTUAL column on a target without the key, is refused: writing STORED
// instead builds another table than the one declared.
func (r *Renderer) generatedKind(column *ast.ColumnNode) (string, error) {
	// This renderer serves YugabyteDB too, whose 2024 LTS line is still
	// PostgreSQL 11 and answers `syntax error at or near "("`. Dropping the
	// clause silently would turn a generated column into an ordinary one,
	// which is a different table, so the refusal is the answer
	// (stokaro/ptah#916).
	if !r.capabilities().Has(capability.GeneratedColumns) {
		return "", unsupportedFeaturef(
			"%s does not support generated columns; column %q declares GENERATED ALWAYS AS",
			r.dialect, column.Name)
	}
	switch kind := strings.ToUpper(strings.TrimSpace(column.GeneratedKind)); kind {
	case "", "STORED":
		return "STORED", nil
	case "VIRTUAL":
		if !r.capabilities().Has(capability.VirtualGeneratedColumns) {
			return "", unsupportedFeaturef(
				"%s on this server line does not support VIRTUAL generated columns (capability %s); column %q declares one",
				r.dialect, capability.VirtualGeneratedColumns, column.Name)
		}
		return kind, nil
	default:
		return "", fmt.Errorf("%s does not support %s generated columns; column %q declares one", r.dialect, column.GeneratedKind, column.Name)
	}
}

// recordColumnOmissions applies the same checks to CREATE TABLE and ADD COLUMN.
func (r *Renderer) recordColumnOmissions(table string, column *ast.ColumnNode) {
	lostCollation := column.Collate
	if r.writesColumnCollations() {
		lostCollation = ""
	}
	r.sink.RecordLostColumnProperties(
		renderdiag.ColumnName(table, column.Name),
		renderdiag.ColumnProperties{
			Collate:       lostCollation,
			AutoIncrement: column.AutoInc && !r.generatesItsOwnValues(column),
			// The one remedy in this group. It matters more than it looks:
			// the table-level AUTO_INCREMENT option already tells the
			// author to move the start onto identity_start, and on a column
			// rendered as a plain integer that is advice about a key this
			// target was not generating at all (stokaro/ptah#2969).
			AutoIncrementRemedy: "declare the column type as SERIAL or BIGSERIAL, " +
				"or give it an identity clause with identity_generation",
		},
	)
}
