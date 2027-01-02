// Package oracle renders Ptah AST nodes to Oracle DDL.
package oracle

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/ddlparts"
	"ptah.run/engine/builtin/internal/dialects/internal/grantrefusal"
	"ptah.run/engine/builtin/internal/dialects/internal/viewbody"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/oraclephysical"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/triggerdef"
)

const DialectName = platform.Oracle

type Renderer struct {
	w    bufwriter.Writer
	caps capability.Capabilities
	// sink receives a record for each declaration this target does not emit.
	// A nil sink drops what it is given, so a render nobody asked to report
	// costs nothing.
	sink *renderdiag.Sink
}

// ReportOmissionsTo directs this renderer's omission records to sink.
//
// The ordered-render path builds a renderer per statement, so the sink outlives
// the renderer rather than the other way round; that is what lets one report
// span a schema without any state surviving a statement.
func (r *Renderer) ReportOmissionsTo(sink *renderdiag.Sink) {
	r.sink = sink
}

// New constructs a renderer for the Oracle the offline paths assume, which is
// the newest measured line rather than the oldest supported one, for the reason
// the SQLite renderer gives: a rendered file is read by whatever server the
// operator has, and describing it as the 21 floor would drop guards every
// engine in the ladder above accepts.
func New() *Renderer {
	return NewWithCapabilities(capability.Oracle23())
}

// NewWithCapabilities constructs an Oracle renderer for a concrete server
// capability set. The set is cloned so later caller mutations cannot change
// rendering behavior (stokaro/ptah#916).
func NewWithCapabilities(caps capability.Capabilities) *Renderer {
	return &Renderer{caps: caps}
}

func (r *Renderer) capabilities() capability.Capabilities { return r.caps }

func (r *Renderer) Dialect() string { return DialectName }

func (r *Renderer) Reset() { r.w.Reset() }

func (r *Renderer) Output() string { return r.w.Output() }

func (r *Renderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := node.Accept(r); err != nil {
		return "", err
	}
	return r.Output(), nil
}

// createGuard returns the IF NOT EXISTS clause the target takes, and the empty
// string when it takes none. The caller decides whether the declaration asked
// for a guard at all.
//
// Measured on 23.26, the guard is a guard rather than a clause the parser
// discards: a second `CREATE TABLE IF NOT EXISTS` of a name that exists is
// accepted, where the same statement without the clause answers ORA-00955.
// Measured on 21.3, every spelling of it is a syntax error while a bare CREATE
// TABLE in the same session is accepted.
func (r *Renderer) createGuard() string {
	if r.capabilities().Has(capability.ObjectExistenceGuards) {
		return " IF NOT EXISTS"
	}
	return ""
}

// dropGuard is createGuard's other half, for DROP.
func (r *Renderer) dropGuard() string {
	if r.capabilities().Has(capability.ObjectExistenceGuards) {
		return " IF EXISTS"
	}
	return ""
}

// renderCreateSchema refuses, because an Oracle schema is not an object anybody
// creates.
//
// A schema here IS a user: objects live in the namespace of the account that
// owns them, and the statement that makes one is CREATE USER, which is an
// account with a password and a quota rather than the namespace this node
// describes. Oracle does have a CREATE SCHEMA statement and it is a different
// thing entirely -- a way to submit several CREATE and GRANT statements as one
// transaction into a schema that already exists. Measured: `CREATE SCHEMA
// ptah_s` answers ORA-02420, missing schema authorization clause.
//
// Rendering CREATE USER from this node would silently create an account, which
// is a privilege decision no schema file should make on an operator's behalf.
func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	r.notSupported("schemas", node.Name)
	return nil
}

func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	r.notSupported("databases", node.Name)
	return nil
}

// namedColumnCheck gives an unnamed column CHECK the name the comparison will
// look for.
//
// Oracle names an inline CHECK itself -- measured, a column declared
// `view_count NUMBER(10) CHECK (view_count >= 0)` comes back from
// ALL_CONSTRAINTS as SYS_C008794, and the number is per database. The
// comparison looks for the convention an unnamed column check carries
// everywhere else, `<table>_<column>_check`, so the first read-back after
// CREATE TABLE disagrees with the declaration and the next apply renames the
// constraint. The schema converges, but only on the second run.
//
// This is the same defect stokaro/ptah#1716 fixed for SQL Server, whose
// CK__orders__status__571DF1D5 is the same idea with a different hash.
//
// A declaration that names its own check keeps that name; only the unnamed
// case is filled in. The name is built from the names the catalog stores, so
// a column spelled `"Status"` of a table spelled `"Cust"` gives
// Cust_Status_check, the name the comparison predicts for it.
func namedColumnCheck(table string, column *ast.ColumnNode) *ast.ColumnNode {
	if column == nil || column.Check == "" || column.CheckName != "" {
		return column
	}
	named := *column
	table, _ = writtenName(tableLeafName(table))
	columnName, _ := writtenName(column.Name)
	named.CheckName = table + "_" + columnName + "_check"
	return &named
}

// tableLeafName drops the schema qualifier, so a table in a named schema gets
// the same check name it would get in the default one.
// storedQualifiedName is table as a message names it: a part that needs
// quotes is the name it is stored under, without them, and a bare part stays
// as written. The spelled app."Cust" is app.Cust, where the model's own form
// reads app."""Cust""" once the message quotes it.
func storedQualifiedName(table string) string {
	parts := splitQualifiedIdentifier(table)
	for i, part := range parts {
		parts[i], _ = writtenName(part)
	}
	return strings.Join(parts, ".")
}

func tableLeafName(table string) string {
	parts := splitQualifiedIdentifier(table)
	if len(parts) == 0 {
		return table
	}
	return parts[len(parts)-1]
}

func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	if node.SelectBody != "" && (len(node.Columns) > 0 || len(node.Constraints) > 0) {
		return unsupportedFeaturef("CREATE TABLE %q cannot combine definitions with a SELECT body", node.Name)
	}

	// Oracle has no trailing table-option clause, so every option the author
	// declared is dropped here. It was dropped before this line too; what is
	// new is that the loss is now reported rather than silent.
	r.sink.RecordDroppedTableOptions(node.Name, node.Options)
	for _, column := range node.Columns {
		r.recordColumnOmissions(node.Name, column)
	}
	guard := ""
	if node.IfNotExists {
		guard = r.createGuard()
	}

	if len(node.Columns) == 0 && len(node.Constraints) == 0 && node.SelectBody != "" {
		r.w.Writef("CREATE TABLE%s %s", guard, escapeQualifiedIdentifier(node.Name))
		ddlparts.CustomSQL(&r.w, node)
		r.w.WriteLinef(" AS %s;", strings.TrimSpace(node.SelectBody))
		r.renderTableComments(node)
		return nil
	}

	r.w.WriteLinef("CREATE TABLE%s %s (", guard, escapeQualifiedIdentifier(node.Name))

	if err := singleIdentityColumn(node); err != nil {
		return err
	}
	if err := quotedColumnsAreQuotedInExpressions(node); err != nil {
		return err
	}

	lines := make([]string, 0, len(node.Columns)+len(node.Constraints))
	keyed := tableKeyColumns(node)
	for _, column := range node.Columns {
		column = namedColumnCheck(node.Name, column)
		if keyed[storedColumnName(column.Name)] {
			column = leftToItsKey(column)
		}
		line, err := renderColumn(column, r.capabilities())
		if err != nil {
			return fmt.Errorf("render column %s: %w", column.Name, err)
		}
		lines = append(lines, line)
	}
	for _, constraint := range node.Constraints {
		line, err := renderConstraint(constraint)
		if err != nil {
			return fmt.Errorf("render constraint: %w", err)
		}
		if line != "" {
			lines = append(lines, line)
		}
	}

	for i, line := range lines {
		if i == len(lines)-1 {
			r.w.WriteLine(line)
			continue
		}
		r.w.WriteLinef("%s,", line)
	}

	r.w.Write(")")
	if err := r.writePhysicalAttributes(node.Facets, objectidentity.KindTable); err != nil {
		return fmt.Errorf("table %s: %w", node.Name, err)
	}
	// The author's own raw tail closes the statement (stokaro/ptah#2590).
	ddlparts.CustomSQL(&r.w, node)
	r.w.WriteLine(";")
	r.renderTableComments(node)
	return nil
}

// renderTableComments writes the comments a table and its columns carry.
//
// They were written as SQL line comments above the statement -- decoration the
// server never reads -- so a comment did not survive a replay. Measured on
// Oracle Free 23, a schema this repository did not write, replayed into an
// empty one:
//
//	source:  CUSTOMERS  'people who buy'   EMAIL  'login address'
//	replay:  CUSTOMERS  <none>             EMAIL  <none>
//
// `schema apply --dry-run` against the source reported `Schema is synced`
// throughout, and the replay reported success (stokaro/ptah#2132).
//
// Oracle has no inline form for either: a comment is its own statement, the way
// PostgreSQL writes one. They follow the CREATE TABLE because the object has to
// exist before a comment can name it, and the column loop is skipped entirely
// for a table whose columns carry none, so an ordinary render gains no
// statements.
func (r *Renderer) renderTableComments(node *ast.CreateTableNode) {
	if node.Comment != "" {
		r.w.WriteLinef("COMMENT ON TABLE %s IS %s;",
			escapeQualifiedIdentifier(node.Name), escapeStringLiteral(node.Comment))
	}
	for _, column := range node.Columns {
		if column.Comment == "" {
			continue
		}
		r.w.WriteLinef("COMMENT ON COLUMN %s.%s IS %s;",
			escapeQualifiedIdentifier(node.Name),
			escapeIdentifier(column.Name),
			escapeStringLiteral(column.Comment))
	}
}

// renderAlterTable renders Oracle's ALTER TABLE, whose clause names differ from
// the SQL every other dialect here writes.
//
// Measured on 23.26 and 21.3 alike:
//
//	ACCEPTED ALTER TABLE t ADD (c NUMBER)
//	REFUSED  ALTER TABLE t ADD COLUMN c NUMBER      ORA-03050 / ORA-00904
//	ACCEPTED ALTER TABLE t MODIFY (c NUMBER(10))
//	REFUSED  ALTER TABLE t ALTER COLUMN c TYPE NUMBER(10)   ORA-01735
//	ACCEPTED ALTER TABLE t DROP COLUMN c
//
// So the column is added without the word COLUMN and changed with MODIFY, and
// only the drop carries the keyword that the other two refuse.
// singleIdentityColumn refuses a table declaring more than one auto-increment
// column.
//
// Oracle allows exactly one identity column per table -- measured, a CREATE
// TABLE with a second one answers ORA-30669, "table can have only one identity
// column" -- where PostgreSQL and MySQL both allow several SERIAL columns and
// the stub schema in this repository declares three.
//
// The refusal names every column involved rather than only the second, because
// which one to keep is the author's decision and a renderer that picked would
// be choosing which key column silently stops generating values.
func singleIdentityColumn(node *ast.CreateTableNode) error {
	var identity []string
	for _, column := range node.Columns {
		if column != nil && generatesIdentity(column) {
			identity = append(identity, column.Name)
		}
	}
	if len(identity) <= 1 {
		return nil
	}
	return unsupportedFeaturef(
		"table %q declares %d auto-increment columns (%s) and Oracle allows one per table",
		node.Name, len(identity), strings.Join(identity, ", "))
}

// quotedColumnsAreQuotedInExpressions refuses a table whose expressions name a
// quoted column without quoting it. See bareReferenceInExpression for what the
// server answers otherwise, and why the check is a scan rather than a parse.
func quotedColumnsAreQuotedInExpressions(node *ast.CreateTableNode) error {
	expressions := make([]string, 0, len(node.Columns)*2+len(node.Constraints))
	for _, column := range node.Columns {
		if column == nil {
			continue
		}
		expressions = append(expressions, column.Check, column.GeneratedExpression)
		if column.Default != nil {
			expressions = append(expressions, column.Default.Expression)
		}
	}
	for _, constraint := range node.Constraints {
		if constraint != nil {
			expressions = append(expressions, constraint.Expression)
		}
	}

	for _, column := range node.Columns {
		if column == nil {
			continue
		}
		for _, expression := range expressions {
			if !bareReferenceInExpression(column.Name, expression) {
				continue
			}
			stored, _ := writtenName(column.Name)
			return unsupportedFeaturef(
				"column %q of table %q needs quoting in Oracle, and the expression %q names it without quotes; "+
					"an unquoted name folds to upper case and refers to a different column, so write %s in the expression",
				stored, storedQualifiedName(node.Name), strings.TrimSpace(expression), escapeIdentifier(column.Name))
		}
	}
	return nil
}

// renderDropConstraint writes the removal of a constraint.
//
// No guard goes on any line, including the one that takes guards everywhere
// else. Measured on 23.26: `ALTER TABLE t DROP CONSTRAINT IF EXISTS c` answers
// ORA-01735, invalid ALTER TABLE option, on the same server that accepts the
// guard on CREATE TABLE and DROP INDEX. DropConstraintIfExists is false on both
// presets for that reason, and this is where it is spent.
//
// The key Oracle named for a column has a name no declaration knows, so a
// primary key dropped with no name is DROP PRIMARY KEY, which finds it. A
// constraint whose name the server chose is dropped by its definition, as
// [Renderer.renderDropGeneratedConstraint] writes it.
func (r *Renderer) renderDropConstraint(table string, op *ast.DropConstraintOperation) {
	escaped := escapeQualifiedIdentifier(table)
	if op.PrimaryKey && op.ConstraintName == "" {
		r.w.WriteLinef("ALTER TABLE %s DROP PRIMARY KEY;", escaped)
		return
	}
	if op.GeneratedName && r.renderDropGeneratedConstraint(table, op) {
		return
	}
	guard := ""
	if op.IfExists && r.capabilities().Has(capability.DropConstraintIfExists) {
		guard = "IF EXISTS "
	}
	r.w.WriteLinef("ALTER TABLE %s DROP CONSTRAINT %s%s;", escaped, guard, escapeIdentifier(op.ConstraintName))
}

// renameConstraint gives a constraint another name, and the index behind it the same
// one where the operation asks for that. The catalog answers whether the index has
// the old name: a key renamed before keeps the index of the name it was created with,
// and that index is in nobody's way.
//
// Measured on Oracle Free 23.26: after RENAME CONSTRAINT q1 TO k1, ALL_CONSTRAINTS
// gives the index of K1 as Q1, and ADD CONSTRAINT q1 UNIQUE (u) answers ORA-00955.
func (r *Renderer) renameConstraint(table string, op *ast.RenameConstraintOperation) {
	r.w.WriteLinef("ALTER TABLE %s RENAME CONSTRAINT %s TO %s;",
		escapeQualifiedIdentifier(table), escapeIdentifier(op.From), escapeIdentifier(op.To))
	if !op.Index {
		return
	}
	owner := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
	index := escapeIdentifier(op.From)
	if parts := splitQualifiedIdentifier(table); len(parts) > 1 {
		schema := parts[len(parts)-2]
		owner, index = escapeStringLiteral(storedIdentifier(schema)), escapeIdentifier(schema)+"."+index
	}
	r.w.WriteLine("BEGIN")
	r.w.WriteLine("  FOR held IN (SELECT c.index_name")
	r.w.WriteLine("  FROM all_constraints c")
	r.w.WriteLine("  WHERE c.owner = " + owner)
	r.w.WriteLine("    AND c.table_name = " + escapeStringLiteral(storedIdentifier(tableLeafName(table))))
	r.w.WriteLine("    AND c.constraint_name = " + escapeStringLiteral(storedIdentifier(op.To)))
	r.w.WriteLine("    AND c.index_name = " + escapeStringLiteral(storedIdentifier(op.From)) + ") LOOP")
	r.w.WriteLine("    EXECUTE IMMEDIATE " + escapeStringLiteral("ALTER INDEX "+index+" RENAME TO "+escapeIdentifier(op.To)) + ";")
	r.w.WriteLine("  END LOOP;")
	r.w.WriteLine("END;")
}

// renderModifyColumn writes the MODIFY statements of one changed column of
// the table named name, escaped as table.
func (r *Renderer) renderModifyColumn(name, table string, op *ast.ModifyColumnOperation) error {
	lines, err := renderModifiedColumn(op, r.capabilities())
	if err != nil {
		return fmt.Errorf("render modified column %s.%s: %w", name, op.Column.Name, err)
	}
	for _, line := range lines {
		r.w.WriteLinef("ALTER TABLE %s MODIFY (%s);", table, strings.TrimSpace(line))
	}
	if losesUnique(op) {
		// The key a column loses has the name Oracle gave it, which no
		// declaration knows; DROP UNIQUE finds it by its column.
		r.w.WriteLinef("ALTER TABLE %s DROP UNIQUE (%s);", table, escapeIdentifier(op.Column.Name))
	}
	return nil
}

func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	table := escapeQualifiedIdentifier(node.Name)
	for _, operation := range node.Operations {
		switch op := operation.(type) {
		case *ast.AddColumnOperation:
			r.recordColumnOmissions(node.Name, op.Column)
			line, err := renderColumn(op.Column, r.capabilities())
			if err != nil {
				return fmt.Errorf("render added column %s: %w", op.Column.Name, err)
			}
			r.w.WriteLinef("ALTER TABLE %s ADD (%s);", table, strings.TrimSpace(line))
		case *ast.DropColumnOperation:
			cascade := ""
			if op.Cascade {
				cascade = " CASCADE CONSTRAINTS"
			}
			r.w.WriteLinef("ALTER TABLE %s DROP COLUMN %s%s;", table, escapeIdentifier(op.ColumnName), cascade)
		case *ast.ModifyColumnOperation:
			if err := r.renderModifyColumn(node.Name, table, op); err != nil {
				return err
			}
		case *ast.RenameColumnOperation:
			r.w.WriteLinef("ALTER TABLE %s RENAME COLUMN %s TO %s;",
				table, escapeIdentifier(op.OldName), escapeIdentifier(op.NewName))
		case *ast.RenameTableOperation:
			r.w.WriteLinef("ALTER TABLE %s RENAME TO %s;", table, escapeIdentifier(op.NewName))
		case *ast.AddConstraintOperation:
			line, err := renderConstraint(op.Constraint)
			if err != nil {
				return fmt.Errorf("render added constraint: %w", err)
			}
			r.w.WriteLinef("ALTER TABLE %s ADD %s;", table, strings.TrimSpace(line))
		case *ast.DropConstraintOperation:
			r.renderDropConstraint(node.Name, op)
		case *ast.ValidateConstraintOperation:
			// ENABLE VALIDATE checks every row and enforces the constraint
			// from then on. A row the constraint refuses answers ORA-02293
			// and leaves the constraint as it was.
			if op.GeneratedName && r.renderValidateGeneratedConstraint(node.Name, op) {
				continue
			}
			r.w.WriteLinef("ALTER TABLE %s ENABLE VALIDATE CONSTRAINT %s;", table, escapeIdentifier(op.ConstraintName))
		case *ast.RenameConstraintOperation:
			r.renameConstraint(node.Name, op)
		case *ast.SetCommentOperation:
			r.writeSetComment(table, op)
		case *ast.ExtensionAlterOperation:
			if err := r.renderOwnedAlter(node, op.Payload); err != nil {
				return err
			}
		default:
			return unsupportedFeaturef("unsupported alter table operation %T", operation)
		}
	}
	return nil
}

func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store: the
	// render looks like it kept the text and the database has none of it.
	r.sink.RecordLostComment(renderdiag.IndexKind, node.Name, node.Comment)
	// Only the PostgreSQL family has an operator-class clause, so a declared
	// class reaches the output nowhere here.
	ddlparts.LostOperatorClasses(r.sink, node)
	// Storage parameters are a PostgreSQL clause; this target has none.
	r.sink.RecordLostStorageParams(node.Name, node.StorageParams)
	// There is no clause here to name an access method, so a declared one
	// reaches the output nowhere. A declared BTREE is not reported: it is what
	// this target builds anyway.
	r.sink.RecordLostIndexType(node.Name, node.Type)
	if strings.TrimSpace(node.Condition) != "" {
		// Oracle has no WHERE clause on CREATE INDEX. The equivalent it does
		// have -- a function-based index whose expression is NULL for the rows
		// to leave out -- is a different object with different matching rules,
		// so producing one from this node would apply an index the declaration
		// did not ask for.
		return unsupportedFeaturef("partial indexes are not supported; index %q declares a WHERE condition", node.Name)
	}
	parts := []string{"CREATE"}
	if node.Unique {
		parts = append(parts, "UNIQUE")
	}
	create := "INDEX"
	if node.IfNotExists {
		create += r.createGuard()
	}
	parts = append(parts, create)
	parts = append(parts, escapeQualifiedIdentifier(node.Name), "ON", escapeQualifiedIdentifier(node.Table))
	parts = append(parts, "("+strings.Join(renderIndexParts(node.EffectiveParts()), ", ")+")")
	attributes, declared, err := oraclephysical.Of(node.Facets, objectidentity.KindIndex)
	if err != nil {
		return fmt.Errorf("index %s: %w", node.Name, err)
	}
	if declared {
		parts = append(parts, oraclephysical.Clause(attributes))
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// writePhysicalAttributes writes the PCTFREE and INITRANS a table declares
// after its column list, and nothing for a table that declares none.
func (r *Renderer) writePhysicalAttributes(facets schemaext.Facets, kind objectidentity.Kind) error {
	attributes, declared, err := oraclephysical.Of(facets, kind)
	if err != nil || !declared {
		return err
	}
	r.w.Write(" " + oraclephysical.Clause(attributes))
	return nil
}

func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists && r.capabilities().Has(capability.DropIndexIfExists) {
		guard = " IF EXISTS"
	}
	// Oracle names an index in its own schema-wide namespace rather than under
	// the table, so no ON clause follows: `DROP INDEX <name>` is the whole
	// statement.
	r.w.WriteLinef("DROP INDEX%s %s;", guard, escapeQualifiedIdentifier(node.Name))
	return nil
}

func (r *Renderer) renderUpsert(_ *ast.UpsertNode) error {
	return unsupportedFeaturef("upsert rendering is not implemented")
}

// A standalone enum node cannot supply inline values to a column.
func (r *Renderer) renderEnum(node *ast.EnumNode) error {
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Kind: "CREATE TYPE", Name: node.Name})
	return nil
}

// renderComment writes a comment node -- a planner's note or warning -- as a
// plain line comment. An empty comment is a separator line.
func (r *Renderer) renderComment(node *ast.CommentNode) error {
	return ddlparts.Comment(&r.w, node)
}

func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = r.dropGuard()
	}
	for _, name := range node.TableNames() {
		// One statement per table: Oracle's DROP TABLE takes a single name,
		// unlike the comma-separated list PostgreSQL and MySQL accept.
		//
		// PURGE, so the table does not land in the recycle bin. It is not a
		// tidiness preference: a dropped table keeps its dependencies there,
		// and a plan that drops a table and then the domain its column was
		// typed by answers
		//
		//	ORA-11538: The domain DOM_EMAIL to be dropped has dependent
		//	objects in the recycle bin.
		//
		// halfway through -- measured on 23.26.2.0.0, and the first plan
		// stokaro/ptah#1920 produced hit exactly that. The alternative,
		// DROP DOMAIN ... FORCE, was measured too and is worse: with a LIVE
		// dependent it succeeds and silently untypes the column, so a NOT NULL
		// the domain enforced is gone and nobody asked. Purging here keeps
		// that refusal (ORA-11502) for the case that deserves it.
		//
		// It is also what internal/dbschema/oracle's own cleanup does, for the
		// storage half of the same reason.
		r.w.WriteLinef("DROP TABLE%s %s PURGE;", guard, escapeQualifiedIdentifier(name))
	}
	return nil
}

// renderCreateType refuses. Oracle's domains and object types belong to the
// Oracle type owner, whose operations render their own statements, and Oracle
// has no enum type. Refusing rather than writing a comment keeps `schema
// render` from exiting 0 on a model the planner refuses at apply time; the
// SQLite renderer refuses its materialized views for the same reason.
func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	return unsupportedFeaturef("%s: user types are not rendered for Oracle", strings.TrimSpace("CREATE TYPE "+node.Name))
}

func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	return unsupportedFeaturef("%s: user types are not rendered for Oracle", strings.TrimSpace("ALTER TYPE "+node.Name))
}

func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	return unsupportedFeaturef("DROP TYPE %s: user types are not rendered for Oracle", node.Name)
}

// sequenceIdentifier is the name of a sequence with the schema it is declared
// in. A node holds the two apart, so a dot in the name is a character of it.
func sequenceIdentifier(schema, name string) string {
	return escapeQualifiedIdentifier(schemamodel.QualifyTableName(schema, name))
}

func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	create := "CREATE SEQUENCE"
	if node.IfNotExists {
		create += r.createGuard()
	}
	var cycle *bool
	if node.Cycle {
		cycle = &node.Cycle
	}
	options, err := sequenceOptions(node.Name, node.Start, node.Increment, node.MinValue, node.MaxValue, node.Cache, cycle)
	if err != nil {
		return err
	}
	parts := append([]string{create, sequenceIdentifier(node.Schema, node.Name)}, options...)
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	if node.Start != nil {
		// ALTER SEQUENCE ... START WITH is not how Oracle moves a live
		// counter, and emitting it would either be refused or reset something
		// the declaration did not ask to reset. Refusing is the answer that
		// cannot silently renumber a key column.
		return unsupportedFeaturef("ALTER SEQUENCE %s: changing the start counter is not rendered for Oracle", node.Name)
	}
	options, err := sequenceOptions(node.Name, nil, node.Increment, node.MinValue, node.MaxValue, node.Cache, node.Cycle)
	if err != nil {
		return err
	}
	if len(options) == 0 {
		return nil
	}
	r.w.WriteLinef("ALTER SEQUENCE %s %s;", sequenceIdentifier(node.Schema, node.Name), strings.Join(options, " "))
	return nil
}

func (r *Renderer) renderDropSequence(node *ast.DropSequenceNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = r.dropGuard()
	}
	r.w.WriteLinef("DROP SEQUENCE%s %s;", guard, sequenceIdentifier(node.Schema, node.Name))
	return nil
}

func (r *Renderer) renderCreateView(node *ast.CreateViewNode) error {
	if err := viewrefusal.IfNotExists(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Security(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Definer(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Attributes(DialectName, node.Name, node.Attributes); err != nil {
		return err
	}
	if err := viewrefusal.Options(DialectName, "view", node.Name, node.Options); err != nil {
		return err
	}
	if err := viewrefusal.Owner(DialectName, "view", node.Name, node.Owner); err != nil {
		return err
	}
	if err := viewrefusal.LocalCheck(DialectName, node); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	create := "CREATE VIEW"
	if node.Replace {
		create = "CREATE OR REPLACE VIEW"
	}
	r.w.WriteLinef("%s %s AS", create, escapeQualifiedIdentifier(node.Name))
	r.w.WriteLine(viewbody.Text(node.Body, node, DialectName))
	r.w.WriteLine(";")
	return nil
}

func (r *Renderer) renderDropView(node *ast.DropViewNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = r.dropGuard()
	}
	r.w.WriteLinef("DROP VIEW%s %s;", guard, escapeQualifiedIdentifier(node.Name))
	return nil
}

func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	if err := viewrefusal.Options(DialectName, "materialized view", node.Name, node.Options); err != nil {
		return err
	}
	if err := viewrefusal.Owner(DialectName, "materialized view", node.Name, node.Owner); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("CREATE MATERIALIZED VIEW %s AS", escapeQualifiedIdentifier(node.Name))
	r.w.WriteLine(strings.TrimSpace(node.Body))
	r.w.WriteLine(";")
	return nil
}

func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = r.dropGuard()
	}
	r.w.WriteLinef("DROP MATERIALIZED VIEW%s %s;", guard, escapeQualifiedIdentifier(node.Name))
	return nil
}

// renderRefreshMaterializedView renders Oracle's refresh, which is a procedure
// call rather than a statement.
func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	if node.Concurrently {
		return unsupportedFeaturef("REFRESH MATERIALIZED VIEW %s: CONCURRENTLY is not supported", node.Name)
	}
	r.w.WriteLinef("BEGIN DBMS_MVIEW.REFRESH(%s); END;", escapeStringLiteral(node.Name))
	return nil
}

// renderCreateTrigger renders a trigger on a table or a view: the header, and
// the PL/SQL block the declaration supplies as its body.
//
// The clauses follow the order Oracle's grammar fixes: REFERENCING, FOR EACH
// ROW, ENABLE or DISABLE, WHEN, then the body. A statement trigger writes no
// FOR EACH ROW, and Oracle refuses a WHEN on one with ORA-04077 and a
// REFERENCING with ORA-04082, so both are refused here rather than sent.
//
// What Ptah does not model is refused by name, so it never reaches the server
// as something else: a compound trigger, a trigger on a schema or a database,
// and a system or DDL event. The read records such a trigger as one it does
// not describe.
func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	if node.StatusOnly {
		return r.renderTriggerStatus(node)
	}
	header, err := r.triggerHeader(node)
	if err != nil {
		return err
	}
	body := strings.TrimSpace(node.Body)
	if body == "" {
		return unsupportedFeaturef("trigger %q has no body; an Oracle trigger runs a PL/SQL block", node.Name)
	}
	// The semicolon after END belongs to the PL/SQL block: without it the
	// server creates the trigger INVALID and reports no error.
	body = triggerdef.Terminate(body, DialectName)
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	for _, line := range header {
		r.w.WriteLine(line)
	}
	r.w.WriteLine(body)
	return nil
}

// triggerHeader is the lines of a CREATE TRIGGER before its body, or the
// refusal of a declaration Oracle cannot hold as written.
func (r *Renderer) triggerHeader(node *ast.CreateTriggerNode) ([]string, error) {
	create := "CREATE TRIGGER"
	if node.Replace {
		if !r.capabilities().Has(capability.CreateOrReplaceTrigger) {
			return nil, unsupportedFeaturef("the target Oracle does not support CREATE OR REPLACE TRIGGER; trigger %q asks for it", node.Name)
		}
		create = "CREATE OR REPLACE TRIGGER"
	}
	forEach := strings.ToUpper(strings.TrimSpace(node.ForEach))
	if forEach == "" {
		forEach = "ROW"
	}
	timing := strings.ToUpper(strings.TrimSpace(node.Timing))
	if err := checkTriggerShape(node, timing, forEach); err != nil {
		return nil, err
	}
	header := []string{fmt.Sprintf("%s %s %s %s ON %s",
		create,
		escapeQualifiedIdentifier(node.Name),
		timing,
		strings.TrimSpace(node.Event),
		escapeQualifiedIdentifier(node.Table),
	)}
	var aliases []string
	if node.OldAlias != "" {
		aliases = append(aliases, "OLD AS "+node.OldAlias)
	}
	if node.NewAlias != "" {
		aliases = append(aliases, "NEW AS "+node.NewAlias)
	}
	if len(aliases) > 0 {
		header = append(header, "REFERENCING "+strings.Join(aliases, " "))
	}
	if forEach == "ROW" {
		header = append(header, "FOR EACH ROW")
	}
	if node.Disabled {
		header = append(header, "DISABLE")
	}
	if when := strings.TrimSpace(node.When); when != "" {
		header = append(header, "WHEN ("+when+")")
	}
	return header, nil
}

// checkTriggerShape refuses a trigger whose timing, events, level or clauses
// Oracle does not take on a table or a view, or takes as a different program.
func checkTriggerShape(node *ast.CreateTriggerNode, timing, forEach string) error {
	switch timing {
	case "BEFORE", "AFTER", "INSTEAD OF":
	default:
		return unsupportedFeaturef("trigger %q fires %q; Ptah models Oracle triggers that fire BEFORE, AFTER or INSTEAD OF "+
			"a statement on a table or a view, and no compound trigger", node.Name, timing)
	}
	if forEach != "ROW" && forEach != "STATEMENT" {
		return unsupportedFeaturef("FOR EACH %s triggers are not supported", forEach)
	}
	for _, event := range triggerdef.Events(node.Event) {
		switch event.Keyword {
		case "INSERT", "UPDATE", "DELETE":
		case "TRUNCATE":
			return unsupportedFeaturef("trigger %q fires on TRUNCATE, which has no row trigger on Oracle", node.Name)
		default:
			return unsupportedFeaturef("trigger %q fires on %s; Ptah models Oracle triggers on INSERT, UPDATE and DELETE "+
				"of a table or a view, and no schema, database or system event trigger", node.Name, event.Keyword)
		}
	}
	switch {
	case timing == "INSTEAD OF" && forEach != "ROW":
		return unsupportedFeaturef("trigger %q fires INSTEAD OF for each statement; Oracle runs an INSTEAD OF trigger for each row", node.Name)
	case timing == "INSTEAD OF" && strings.TrimSpace(node.When) != "":
		// ORA-25004 on 23: the statement fails and no trigger is created.
		return unsupportedFeaturef("trigger %q has a WHEN condition and fires INSTEAD OF; Oracle takes a WHEN only on a BEFORE or AFTER trigger", node.Name)
	case forEach != "ROW" && strings.TrimSpace(node.When) != "":
		return unsupportedFeaturef("trigger %q has a WHEN condition and fires for each statement; Oracle takes a WHEN only on a row trigger", node.Name)
	case forEach != "ROW" && (node.OldAlias != "" || node.NewAlias != ""):
		return unsupportedFeaturef("trigger %q names row aliases and fires for each statement; Oracle takes REFERENCING only on a row trigger", node.Name)
	case node.OldTable != "" || node.NewTable != "":
		return unsupportedFeaturef("trigger %q declares transition tables, which Oracle does not have", node.Name)
	}
	return nil
}

// renderTriggerStatus enables or disables a trigger in place, which is the
// whole of a change that touches nothing but its status.
func (r *Renderer) renderTriggerStatus(node *ast.CreateTriggerNode) error {
	status := "ENABLE"
	if node.Disabled {
		status = "DISABLE"
	}
	r.w.WriteLinef("ALTER TRIGGER %s %s;", escapeQualifiedIdentifier(node.Name), status)
	return nil
}

func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// No guard: Oracle has no IF EXISTS on DROP TRIGGER on either measured
	// line, unlike the index, sequence, view and table drops above.
	r.w.WriteLinef("DROP TRIGGER %s;", escapeQualifiedIdentifier(node.Name))
	return nil
}

func (r *Renderer) renderCreatePolicy(node *ast.CreatePolicyNode) error {
	r.notSupported("RLS policies", node.Name)
	return nil
}

func (r *Renderer) renderDropPolicy(node *ast.DropPolicyNode) error {
	r.notSupported("DROP POLICY", node.Name)
	return nil
}

func (r *Renderer) renderAlterTableEnableRLS(node *ast.AlterTableEnableRLSNode) error {
	r.notSupported("row-level security", node.Table)
	return nil
}

func (r *Renderer) renderAlterTableDisableRLS(node *ast.AlterTableDisableRLSNode) error {
	r.notSupported("row-level security", node.Table)
	return nil
}

func (r *Renderer) renderAlterTableForceRLS(node *ast.AlterTableForceRLSNode) error {
	r.notSupported("row-level security", node.Table)
	return nil
}

// renderCreateRole renders Oracle's CREATE ROLE, and refuses a declaration that
// describes a user rather than a role.
//
// Oracle's CREATE ROLE takes none of the attributes ast.CreateRoleNode carries
// from PostgreSQL. There, one statement makes a thing that can hold privileges
// AND a thing that can log in; here those are two objects, and the one that
// logs in is a USER. So a declaration carrying LOGIN, a password, or any of the
// PostgreSQL capability flags is refused rather than rendered: `CREATE ROLE app`
// would be accepted by the server and would not be what was declared, which is
// the failure this repository keeps finding -- a statement the engine accepts is
// not evidence it did what was asked.
//
// No IF NOT EXISTS guard, measured on 23.26.2.0.0: a second CREATE ROLE answers
// ORA-01921, and the clause is not accepted (stokaro/ptah#1920).
func (r *Renderer) renderCreateRole(node *ast.CreateRoleNode) error {
	switch {
	case node.Replication:
		return unsupportedFeaturef("role %q declares REPLICATION, which Oracle roles do not support", node.Name)
	case !node.Inherit && oracleUserOnlyRoleAttribute(node) == "":
		return unsupportedFeaturef("role %q declares NOINHERIT, which Oracle roles do not support", node.Name)
	}
	if attribute := oracleUserOnlyRoleAttribute(node); attribute != "" {
		return unsupportedFeaturef(
			"role %q declares %s, which in Oracle describes a USER rather than a ROLE; "+
				"CREATE ROLE would be accepted and would not create what was declared",
			node.Name, attribute)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store: the
	// render looks like it kept the text and the database has none of it. Only
	// the PostgreSQL family has COMMENT ON ROLE.
	r.sink.RecordLostComment(renderdiag.RoleKind, node.Name, node.Comment)
	r.w.WriteLinef("CREATE ROLE %s;", escapeIdentifier(node.Name))
	return nil
}

// oracleUserOnlyRoleAttribute names the first attribute on the declaration that
// Oracle can only satisfy with a user, or "" when the role is a plain one.
func oracleUserOnlyRoleAttribute(node *ast.CreateRoleNode) string {
	switch {
	case node.Login:
		return "LOGIN"
	case node.Password != "":
		return "a password"
	case node.Superuser:
		return "SUPERUSER"
	case node.CreateDB:
		return "CREATEDB"
	case node.CreateRole:
		return "CREATEROLE"
	default:
		return ""
	}
}

// renderDropRole renders DROP ROLE, unguarded.
//
// Measured on 23.26.2.0.0: dropping an absent role answers ORA-01919, and
// Oracle has no IF EXISTS on this statement -- the same shape DROP TRIGGER
// carries above.
func (r *Renderer) renderDropRole(node *ast.DropRoleNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("DROP ROLE %s;", escapeIdentifier(node.Name))
	return nil
}

// renderAlterRole stays refused, and the reason is not that Oracle lacks the
// statement.
//
// Oracle has ALTER ROLE, and it changes how the role is AUTHENTICATED --
// IDENTIFIED BY, EXTERNALLY, GLOBALLY. It cannot change the capability flags
// ast.AlterRoleNode carries, because a role has none of them. Rendering it
// would answer a different question than the one asked.
func (r *Renderer) renderAlterRole(node *ast.AlterRoleNode) error {
	return unsupportedFeaturef("Oracle ALTER ROLE %q cannot set the attributes of a PostgreSQL role", node.Name)
}

// renderGrantPrivilege renders both grant shapes Oracle has: an object privilege
// with ON, and a system privilege without it.
//
// WITH GRANT OPTION is refused rather than emitted, and the refusal is the
// engine's: measured on 23.26.2.0.0,
// `GRANT SELECT, INSERT ON t TO r WITH GRANT OPTION` answers
// `ORA-01926: A role cannot be granted a privilege with the WITH GRANT OPTION`.
// Emitting it would render a statement the server refuses, which is worse than
// refusing it here -- the plan would fail halfway through. A user may hold the
// option, but the node does not say whether its grantee is a role or a user,
// so the refusal names neither.
func (r *Renderer) renderGrantPrivilege(node *ast.GrantPrivilegeNode) error {
	if err := grantrefusal.Path("oracle", "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := grantrefusal.Routine("oracle", "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	privileges, err := oracleGrantPrivileges(node)
	if err != nil {
		return err
	}
	if err := r.refuseUnreadableKeepSequence(node); err != nil {
		return err
	}
	if node.WithOption {
		return unsupportedFeaturef(
			"grant to %q carries WITH GRANT OPTION, which a declaration cannot ask for on Oracle: the server "+
				"refuses the option for a role (ORA-01926), and the grant does not say whether %q is a role or "+
				"a user; declare the grant without WITH GRANT OPTION", node.Role, node.Role)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("GRANT %s%s TO %s;",
		privileges,
		oracleGrantTarget(node.ObjectName),
		escapeIdentifier(node.Role))
	return nil
}

// refuseUnreadableKeepSequence refuses a KEEP SEQUENCE grant on a server whose
// catalog does not report one ([capability.CatalogKeepSequenceGrants]). The
// server would take the grant, but the read never sees it, so every plan would
// grant it again and none would report the schema synced. A refusal before
// any statement runs says so; a revoke is rendered as asked, since a grant
// the read does not see is never planned away.
func (r *Renderer) refuseUnreadableKeepSequence(node *ast.GrantPrivilegeNode) error {
	if r.capabilities().Has(capability.CatalogKeepSequenceGrants) {
		return nil
	}
	keep := slices.ContainsFunc(node.Privileges, func(privilege string) bool {
		return strings.EqualFold(strings.Join(strings.Fields(privilege), " "), "KEEP SEQUENCE")
	})
	if !keep {
		return nil
	}
	return unsupportedFeaturef(
		"GRANT KEEP SEQUENCE ON %s TO %q: this server's catalog does not report a KEEP SEQUENCE grant, "+
			"because TABLE_PRIVILEGE_MAP names no such privilege before Oracle 23, so the read would never "+
			"see the grant and every plan would grant it again; scope the grant to Oracle 23 or later, "+
			"or grant it outside the declaration", node.ObjectName, node.Role)
}

func oracleGrantPrivileges(node *ast.GrantPrivilegeNode) (string, error) {
	if len(node.Columns) == 0 {
		return strings.Join(node.Privileges, ", "), nil
	}
	if node.ObjectType != "TABLE" && node.ObjectType != "VIEW" {
		return "", unsupportedFeaturef("Oracle column privileges require a table or view, got %s", node.ObjectType)
	}
	columns := make([]string, len(node.Columns))
	for i, name := range node.Columns {
		columns[i] = escapeIdentifier(name)
	}
	privileges := make([]string, len(node.Privileges))
	for i, privilege := range node.Privileges {
		switch strings.ToUpper(privilege) {
		case "INSERT", "UPDATE", "REFERENCES":
			privileges[i] = privilege + " (" + strings.Join(columns, ", ") + ")"
		default:
			return "", unsupportedFeaturef("Oracle has no column privilege %s on %s", privilege, node.ObjectName)
		}
	}
	return strings.Join(privileges, ", "), nil
}

// renderRevokePrivilege mirrors the grant, with the same two shapes.
//
// A revoke of the grant option alone is refused, because Oracle has no
// statement for it: measured on 23.26.3 and 21.3, `REVOKE GRANT OPTION FOR
// SELECT ON t FROM u` answers ORA-00990, and `REVOKE SELECT ON t FROM u` takes
// SELECT from u and from every user u granted it to. Rendered as the plain
// REVOKE, a plan that keeps the privilege and takes only the option would take
// the privilege instead, and the next plan would grant it again to u alone.
func (r *Renderer) renderRevokePrivilege(node *ast.RevokePrivilegeNode) error {
	if node.GrantOptionFor {
		return unsupportedFeaturef(
			"cannot take the grant option on %s%s from %q and leave the privilege: Oracle has no statement for it, "+
				"and a REVOKE also takes the privilege from everyone %q granted it to; revoke the privilege and "+
				"grant it again by hand",
			strings.Join(node.Privileges, ", "), oracleGrantTarget(node.ObjectName), node.Role, node.Role)
	}
	if err := grantrefusal.Path("oracle", "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := grantrefusal.Routine("oracle", "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if len(node.Columns) > 0 {
		return unsupportedFeaturef("Oracle REVOKE on %s must name the whole privilege. Remove a column grant in the desired schema so the plan can restore the retained columns", node.ObjectName)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("REVOKE %s%s FROM %s;",
		strings.Join(node.Privileges, ", "),
		oracleGrantTarget(node.ObjectName),
		escapeIdentifier(node.Role))
	return nil
}

// oracleGrantTarget renders the ON clause, or nothing for a system privilege.
//
// A system privilege such as CREATE SESSION names no object, and `GRANT CREATE
// SESSION ON  TO r` is a syntax error rather than a harmless extra space.
func oracleGrantTarget(object string) string {
	if strings.TrimSpace(object) == "" {
		return ""
	}
	return " ON " + escapeQualifiedIdentifier(object)
}

func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	r.w.WriteLine(strings.TrimSpace(node.SQL))
	return nil
}

func (r *Renderer) notSupported(feature, name string) {
	r.w.WriteLinef("-- ORACLE: %s %q is not supported", feature, name)
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: feature, Name: name})
}

// refuses reports whether the target declines the capability a statement needs,
// writing the named skip comment when it does.
//
// A comment rather than an error, because one schema is applied across several
// dialects: a declaration the target cannot host is named in the plan and the
// rest of the plan still runs. An error is kept for a declaration this target
// COULD host but only by writing something other than what was asked.
func (r *Renderer) refuses(key capability.Capability, kind, name string) bool {
	if r.capabilities().Has(key) {
		return false
	}
	r.notSupported(strings.ToUpper(kind), name)
	return true
}

func unsupportedFeaturef(format string, args ...any) error {
	return fmt.Errorf("%w: oracle: %s", ptaherr.ErrUnsupportedFeature, fmt.Sprintf(format, args...))
}

// writeSetComment renders a comment transition the way Oracle spells it: a
// statement of its own, like PostgreSQL and unlike MySQL.
//
// Oracle has no inline comment clause, so a comment cannot travel with the
// MODIFY that carries every other column change -- it needs its own statement
// whether the column changed or not (stokaro/ptah#2168).
//
// An empty comment is written as the empty literal rather than NULL. Oracle has
// no empty string: ” IS NULL there, so `COMMENT ON ... IS ”` clears the
// comment and the catalog reports NULL afterwards, which is the absence the
// reader brings back. `IS NULL` is a syntax error on this statement.
func (r *Renderer) writeSetComment(table string, op *ast.SetCommentOperation) {
	kind := "TABLE"
	target := table
	if op.Column != "" {
		kind = "COLUMN"
		target += "." + escapeIdentifier(op.Column)
	}
	r.w.WriteLinef("COMMENT ON %s %s IS %s;", kind, target, escapeStringLiteral(op.Comment))
}

// renderObjectComment names a comment statement this dialect has no spelling
// of. COMMENT ON is the PostgreSQL family's, and only its planner emits the
// node, so a caller that builds one for this target is told what was left out.
func (r *Renderer) renderObjectComment(node *ast.ObjectCommentNode) error {
	r.notSupported("COMMENT ON "+string(node.Object), node.Name)
	return nil
}

// recordColumnOmissions applies the same checks to CREATE TABLE and ADD COLUMN.
func (r *Renderer) recordColumnOmissions(table string, column *ast.ColumnNode) {
	// UNIQUE, the identity clause and the collation are written; the
	// rest is not.
	r.sink.RecordLostColumnProperties(
		renderdiag.ColumnName(table, column.Name),
		renderdiag.ColumnProperties{NotNullConstraintName: column.NotNullConstraintName},
	)
}
