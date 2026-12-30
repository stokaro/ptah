// Package sqlite renders Ptah AST nodes to SQLite DDL.
package sqlite

import (
	"fmt"
	"maps"
	"regexp"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/grantrefusal"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/normalize"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/triggerdef"
)

const DialectName = "sqlite"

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

// New constructs a renderer for the SQLite the offline paths assume, which is
// the newest measured line rather than the oldest supported one: a rendered
// file is read by whatever SQLite the operator has, and describing it as the
// 3.24 floor would comment out statements every engine Ptah links accepts.
func New() *Renderer {
	return NewWithCapabilities(capability.SQLite3())
}

// NewWithCapabilities constructs a SQLite renderer for a concrete server
// capability set. The set is cloned so later caller mutations cannot change
// rendering behavior (stokaro/ptah#916).
func NewWithCapabilities(caps capability.Capabilities) *Renderer {
	return &Renderer{caps: caps}
}

func (r *Renderer) capabilities() capability.Capabilities { return r.caps }

func (r *Renderer) Dialect() string { return DialectName }

func (r *Renderer) GetDialect() string { return r.Dialect() }

func (r *Renderer) Reset() { r.w.Reset() }

func (r *Renderer) Output() string { return r.w.Output() }

func (r *Renderer) GetOutput() string { return r.Output() }

func (r *Renderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := node.Accept(r); err != nil {
		return "", err
	}
	return r.Output(), nil
}

// defaultSchema is the namespace every unqualified SQLite object already
// belongs to. It is not a schema anybody creates.
const defaultSchema = "main"

func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	if node.Name == defaultSchema {
		// `main` is where the connection already is, so there is nothing to
		// create and nothing to refuse. An introspected SQLite database
		// describes it as a schema — the pinned Atlas community binary
		// renders `schema "main" {}` in HCL and no statement at all in SQL —
		// and turning that into a "not supported" comment would put a refusal
		// in the output for something the author never asked for
		// (stokaro/ptah#1264).
		return nil
	}
	r.notSupported("schemas", node.Name)
	return nil
}

func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	r.notSupported("databases", node.Name)
	return nil
}

func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store, and no
	// column comment reaches the output at all. Both are declarations the
	// author wrote and the database will not have.
	r.sink.RecordLostComment(renderdiag.TableKind, node.Name, node.Comment)
	for _, column := range node.Columns {
		r.recordColumnOmissions(node.Name, column)
	}

	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}

	// A virtual table is a different statement, not a trailing option, so the
	// owner's declaration decides the statement before anything is written.
	virtual, err := sqlitetable.VirtualDeclaration(node.Facets)
	if err != nil {
		return fmt.Errorf("table %q: %w", node.Name, err)
	}
	if virtual != nil {
		r.writeCreateVirtualTable(node, guard, virtual.Virtual)
		return nil
	}

	// The options a declaration states are the SQLite owner's facet; a node
	// built without one, such as a parsed statement, carries them as options.
	tableOptions, err := createTableOptions(node)
	if err != nil {
		return fmt.Errorf("table %q: %w", node.Name, err)
	}

	if len(node.Columns) == 0 && len(node.Constraints) == 0 && node.SelectBody != "" {
		r.w.Writef("CREATE TABLE%s %s", guard, escapeQualifiedIdentifier(node.Name))
		r.writeTableOptions(node.Name, tableOptions)
		r.writeCustomSQL(node)
		r.w.WriteLinef(" AS %s;", strings.TrimSpace(node.SelectBody))
		return nil
	}

	r.w.WriteLinef("CREATE TABLE%s %s (", guard, escapeQualifiedIdentifier(node.Name))

	lines := make([]string, 0, len(node.Columns)+len(node.Constraints))
	for _, column := range node.Columns {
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
	r.writeTableOptions(node.Name, tableOptions)
	// The author's own raw tail closes the statement (stokaro/ptah#2590).
	r.writeCustomSQL(node)
	r.w.WriteLine(";")
	return nil
}

// writeCustomSQL writes the raw SQL tail the author attached to CREATE TABLE,
// preceded by one space, and writes nothing for a table declaring none.
//
// The text is emitted verbatim. Ptah does not parse it, so there is nothing to
// validate it against and nothing to normalize -- see
// [ptah.run/core/ast.CreateTableNode.CustomSQL].
func (r *Renderer) writeCustomSQL(node *ast.CreateTableNode) {
	if custom := strings.TrimSpace(node.CustomSQL); custom != "" {
		r.w.Write(" " + custom)
	}
}

func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	for _, operation := range node.Operations {
		switch op := operation.(type) {
		case *ast.AddColumnOperation:
			r.recordColumnOmissions(node.Name, op.Column)
			line, err := renderColumn(op.Column, r.capabilities())
			if err != nil {
				return fmt.Errorf("render added column %s: %w", op.Column.Name, err)
			}
			r.w.WriteLinef("ALTER TABLE %s ADD COLUMN %s;", escapeQualifiedIdentifier(node.Name), strings.TrimSpace(line))
		case *ast.RenameColumnOperation:
			if !r.capabilities().Has(capability.RenameColumnClause) {
				// SQLite below 3.25 has no RENAME COLUMN at all: the rename is
				// done by rebuilding the table, which is a different plan than
				// the one this node describes. Emitting the clause anyway
				// produces a file the target refuses on the first statement,
				// so the operator is told which one was dropped instead.
				r.notSupported("ALTER TABLE ... RENAME COLUMN", op.OldName)
				continue
			}
			r.w.WriteLinef("ALTER TABLE %s RENAME COLUMN %s TO %s;",
				escapeQualifiedIdentifier(node.Name),
				escapeIdentifier(op.OldName),
				escapeIdentifier(op.NewName),
			)
		case *ast.RenameTableOperation:
			if op.PreserveReferences {
				if !r.capabilities().Has(capability.SQLiteRenameUpdatesForeignKeys) {
					return unsupportedFeaturef("declared table renames require SQLite 3.26 or later to update foreign key references when enforcement is off")
				}
				r.w.WriteLine("-- Requires SQLite 3.26 or later to update foreign key references when enforcement is off.")
				r.w.WriteLine("PRAGMA legacy_alter_table = OFF;")
			}
			r.w.WriteLinef("ALTER TABLE %s RENAME TO %s;", escapeQualifiedIdentifier(node.Name), escapeIdentifier(op.NewName))
		case *ast.DropColumnOperation, *ast.ModifyColumnOperation, *ast.DropConstraintOperation, *ast.AddConstraintOperation:
			return unsupportedFeaturef("%T requires a table rebuild plan", operation)
		default:
			return unsupportedFeaturef("unsupported alter table operation %T", operation)
		}
	}
	return nil
}

func (r *Renderer) renderColumn(_ *ast.ColumnNode) error { return nil }

func (r *Renderer) renderConstraint(_ *ast.ConstraintNode) error { return nil }

func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store: the
	// render looks like it kept the text and the database has none of it.
	r.sink.RecordLostComment(renderdiag.IndexKind, node.Name, node.Comment)
	// Only the PostgreSQL family has an operator-class clause, so a declared
	// class reaches the output nowhere here.
	r.recordLostOperatorClasses(node)
	// Storage parameters are a PostgreSQL clause; this target has none.
	r.sink.RecordLostStorageParams(node.Name, node.StorageParams)
	// There is no clause here to name an access method, so a declared one
	// reaches the output nowhere. A declared BTREE is not reported: it is what
	// this target builds anyway.
	r.sink.RecordLostIndexType(node.Name, node.Type)
	indexName, tableName := sqliteIndexTarget(node.Name, node.Table)
	parts := []string{"CREATE"}
	if node.Unique {
		parts = append(parts, "UNIQUE")
	}
	parts = append(parts, "INDEX")
	if node.IfNotExists {
		parts = append(parts, "IF NOT EXISTS")
	}
	parts = append(parts, indexName, "ON", tableName)
	parts = append(parts, "("+strings.Join(renderIndexParts(node.EffectiveParts()), ", ")+")")
	if strings.TrimSpace(node.Condition) != "" {
		parts = append(parts, "WHERE", strings.TrimSpace(node.Condition))
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP INDEX"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, sqliteDropIndexTarget(node.Name, node.Table))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// sqliteDropIndexTarget renders the index a DROP INDEX names.
//
// It is [sqliteIndexTarget]'s index half plus the case CREATE INDEX never has:
// a drop with no owning table recorded, where the index name is the only place
// a schema qualifier can live and `DROP INDEX app.idx` puts one there. Escaping
// it whole would emit "app.idx" as a single identifier and name an index nobody
// created. See [ast.DropIndexNode.Name].
func sqliteDropIndexTarget(indexName, tableName string) string {
	if tableName == "" {
		return escapeQualifiedIdentifier(indexName)
	}
	tableParts := splitQualifiedIdentifier(tableName)
	if len(tableParts) < 2 {
		return escapeIdentifier(indexName)
	}
	schema := strings.Join(tableParts[:len(tableParts)-1], ".")
	return escapeQualifiedIdentifier(schema) + "." + escapeIdentifier(indexName)
}

func sqliteIndexTarget(indexName, tableName string) (renderedIndexName, renderedTableName string) {
	tableParts := splitQualifiedIdentifier(tableName)
	if len(tableParts) < 2 {
		return escapeIdentifier(indexName), escapeQualifiedIdentifier(tableName)
	}
	schema := strings.Join(tableParts[:len(tableParts)-1], ".")
	return escapeQualifiedIdentifier(schema) + "." + escapeIdentifier(indexName),
		escapeQualifiedIdentifier(tableParts[len(tableParts)-1])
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
	if node.Text == "" {
		r.w.WriteLine("--")
		return nil
	}
	r.w.WriteLinef("-- %s", node.Text)
	return nil
}

func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP TABLE"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, strings.Join(escapeQualifiedIdentifierList(node.TableNames()), ", "))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	r.notSupported("CREATE TYPE", node.Name)
	return nil
}

func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	r.notSupported("ALTER TYPE", node.Name)
	return nil
}

func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	r.notSupported("DROP TYPE", node.Name)
	return nil
}

func (r *Renderer) renderCreateFunction(node *ast.CreateFunctionNode) error {
	r.notSupported("CREATE FUNCTION", node.Name)
	return nil
}

func (r *Renderer) renderDropFunction(node *ast.DropFunctionNode) error {
	r.notSupported("DROP FUNCTION", node.Name)
	return nil
}

func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	r.notSupported("CREATE SEQUENCE", node.Name)
	return nil
}

func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	r.notSupported("ALTER SEQUENCE", node.Name)
	return nil
}

func (r *Renderer) renderDropSequence(node *ast.DropSequenceNode) error {
	r.notSupported("DROP SEQUENCE", node.Name)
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
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	if node.WithCheck {
		return unsupportedFeaturef("WITH CHECK OPTION views are not supported")
	}
	create := "CREATE VIEW"
	if node.Replace {
		create = "CREATE VIEW"
		r.w.WriteLinef("DROP VIEW IF EXISTS %s;", escapeQualifiedIdentifier(node.Name))
	}
	r.w.WriteLinef("%s %s AS", create, escapeQualifiedIdentifier(node.Name))
	r.w.WriteLine(strings.TrimSpace(node.Body))
	if node.WithCheck {
		r.w.WriteLine("WITH CHECK OPTION")
	}
	r.w.WriteLine(";")
	return nil
}

func (r *Renderer) renderDropView(node *ast.DropViewNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeQualifiedIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateMaterializedView refuses: SQLite has no materialized view object.
//
// Rendering a comment instead makes `schema render` exit 0 on a model the
// planner refuses at `schema apply` time, so the surface a user is told to
// validate with disagrees with the surface that executes. The SQLite planner
// answers "materialized views are not supported".
func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	return materializedViewsUnsupported("CREATE MATERIALIZED VIEW", node.Name)
}

// renderDropMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	return materializedViewsUnsupported("DROP MATERIALIZED VIEW", node.Name)
}

// renderRefreshMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	return materializedViewsUnsupported("REFRESH MATERIALIZED VIEW", node.Name)
}

func materializedViewsUnsupported(statement, name string) error {
	return unsupportedFeaturef("%s %s: materialized views are not supported", statement, name)
}

func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	forEach := strings.ToUpper(strings.TrimSpace(node.ForEach))
	if forEach == "" {
		forEach = "ROW"
	}
	if forEach != "ROW" {
		return unsupportedFeaturef("FOR EACH %s triggers are not supported", forEach)
	}
	// A SQLite trigger fires on exactly one of INSERT, UPDATE [OF columns] and
	// DELETE. A WHEN or a transition table declared for PostgreSQL is refused
	// rather than dropped, so the trigger does not fire where it was told not
	// to.
	events := triggerdef.Events(node.Event)
	switch {
	case len(events) > 1:
		return unsupportedFeaturef("trigger %q fires on several events (%s); a SQLite trigger fires on one",
			node.Name, strings.TrimSpace(node.Event))
	case triggerdef.Includes(events, "TRUNCATE"):
		return unsupportedFeaturef("trigger %q fires on TRUNCATE, which SQLite does not have", node.Name)
	case strings.TrimSpace(node.When) != "":
		return unsupportedFeaturef("trigger %q has a PostgreSQL WHEN condition", node.Name)
	case node.OldTable != "" || node.NewTable != "":
		return unsupportedFeaturef("trigger %q declares transition tables, which SQLite does not have", node.Name)
	case node.StatesRowAliasesOrStatus():
		return unsupportedFeaturef("trigger %q names Oracle row aliases or a trigger status, which SQLite does not have", node.Name)
	}

	if node.Replace {
		r.w.WriteLinef("DROP TRIGGER IF EXISTS %s;", escapeIdentifier(node.Name))
	}
	body := triggerdef.Block(node.Body, DialectName)
	r.w.WriteLinef("CREATE TRIGGER %s %s %s ON %s FOR EACH ROW %s",
		escapeIdentifier(node.Name),
		node.Timing,
		node.Event,
		escapeQualifiedIdentifier(node.Table),
		body,
	)
	return nil
}

func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP TRIGGER"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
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

func (r *Renderer) renderCreateRole(node *ast.CreateRoleNode) error {
	r.notSupported("roles", node.Name)
	return nil
}

func (r *Renderer) renderDropRole(node *ast.DropRoleNode) error {
	r.notSupported("DROP ROLE", node.Name)
	return nil
}

func (r *Renderer) renderAlterRole(node *ast.AlterRoleNode) error {
	r.notSupported("ALTER ROLE", node.Name)
	return nil
}

func (r *Renderer) renderGrantPrivilege(node *ast.GrantPrivilegeNode) error {
	if err := grantrefusal.Path("sqlite", "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	r.notSupported("GRANT", node.Role)
	return nil
}

func (r *Renderer) renderRevokePrivilege(node *ast.RevokePrivilegeNode) error {
	if err := grantrefusal.Path("sqlite", "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	r.notSupported("REVOKE", node.Role)
	return nil
}

func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	r.w.WriteLine(strings.TrimSpace(node.SQL))
	return nil
}

// writeCreateVirtualTable writes the statement that created a virtual table.
//
// Describing one with CREATE TABLE emits a statement that never created it:
// a plain table named `docs` is not a full-text index, `MATCH` against it
// fails, and applying the description makes SQLite's own shadow tables collide
// with the real object later. The column list is deliberately not written --
// a virtual table's columns come from the module, and the module arguments are
// what recreate them. See stokaro/ptah#1028.
func (r *Renderer) writeCreateVirtualTable(node *ast.CreateTableNode, guard string, declaration sqlitetable.Virtual) {
	r.w.Writef("CREATE VIRTUAL TABLE%s %s USING %s",
		guard,
		escapeQualifiedIdentifier(node.Name),
		escapeModuleName(declaration.Module),
	)
	if declaration.Arguments != "" {
		r.w.Writef("(%s)", declaration.Arguments)
	}
	// CustomSQL is deliberately not written here. CREATE VIRTUAL TABLE has no
	// tail after the module arguments, and the two cannot arrive together: a
	// virtual module is set only by the SQLite reader and the SQL parser, and
	// neither reads a custom tail. See stokaro/ptah#2590.
	r.w.WriteLine(";")
}

// escapeModuleName keeps a plain, nonreserved module identifier bare, the way
// SQLite records it, and quotes punctuation, whitespace, empty names, and
// SQLite keywords. SQLite resolves the module name as an identifier, while a
// bare keyword is parsed as syntax instead.
//
// The rule lives in sqlident because the inspection check has to look for
// exactly the spelling this produces; when the two disagreed, a SQL document
// that carried `USING "fts-5"` was reported as lossy and refused under strict
// compatibility. See stokaro/ptah#1028.
func escapeModuleName(module string) string {
	return sqlident.BareOrQuoted(DialectName, module)
}

// createTableOptions is the node's options with the SQLite owner's declared
// table options written over them.
func createTableOptions(node *ast.CreateTableNode) (map[string]string, error) {
	declared, err := sqlitetable.TableOptions(node.Facets)
	if err != nil || declared == nil {
		return node.Options, err
	}
	options := maps.Clone(node.Options)
	if options == nil {
		options = make(map[string]string, 2)
	}
	if declared.Strict {
		options["STRICT"] = "true"
	}
	if declared.WithoutRowID {
		options["WITHOUT_ROWID"] = "true"
	}
	return options, nil
}

func (r *Renderer) writeTableOptions(table string, options map[string]string) {
	// Recorded before the kept options are written, so the two halves of this
	// function cannot disagree about which keys SQLite carries.
	r.sink.RecordDroppedTableOptions(table, options, sqliteTableOptionKeys...)
	var tableOptions []string
	if strings.EqualFold(options["STRICT"], "true") {
		tableOptions = append(tableOptions, "STRICT")
	}
	if strings.EqualFold(options["WITHOUT_ROWID"], "true") || strings.EqualFold(options["WITHOUT ROWID"], "true") {
		tableOptions = append(tableOptions, "WITHOUT ROWID")
	}
	if len(tableOptions) > 0 {
		r.w.Write(" " + strings.Join(tableOptions, ", "))
	}
}

func (r *Renderer) notSupported(feature, name string) {
	if name == "" {
		r.w.WriteLinef("-- SQLITE: %s is not supported", feature)
		r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: feature})
		return
	}
	r.w.WriteLinef("-- SQLITE: %s %q is not supported", feature, name)
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: feature, Name: name})
}

// sqliteTableOptionKeys are the table options writeTableOptions renders.
//
// It has to name every key that function reads: a key present here and dropped
// there is a loss nothing reports, which is the defect this list exists inside
// (stokaro/ptah#2976). TestRenderCreateTable_RendersEveryTableOptionItKeeps
// drives each one through the renderer rather than trusting the list.
var sqliteTableOptionKeys = []string{"STRICT", "WITHOUT_ROWID", "WITHOUT ROWID"}

func renderColumn(column *ast.ColumnNode, caps capability.Capabilities) (string, error) {
	if column == nil {
		return "", fmt.Errorf("nil column")
	}
	columnType := mapColumnType(column)
	parts := []string{"  " + escapeIdentifier(column.Name), columnType}
	if column.Collate != "" {
		// The name bare where it is a plain one, quoted otherwise: sqlite3
		// 3.51.0 finds a collation by its name in either spelling.
		parts = append(parts, "COLLATE", sqlident.BareOrQuoted(DialectName, column.Collate))
	}
	if column.AutoInc && (!column.Primary || !strings.EqualFold(columnType, "INTEGER")) {
		return "", unsupportedFeaturef("AUTOINCREMENT requires an INTEGER PRIMARY KEY column")
	}
	// NOT NULL is written even when the column is the primary key. SQLite does
	// not derive one from the other: `id integer PRIMARY KEY` is a rowid alias
	// whose `pragma table_info.notnull` is 0 and which accepts an explicit NULL
	// insert, so folding an author's NOT NULL into PRIMARY KEY drops a
	// constraint the source declared. Measured against the pinned Atlas
	// community v1.3.0 binary: applying an HCL table with `null = false` on the
	// key column and then asking that binary whether the result matches the
	// same file answered `Schemas are synced, no changes to be made.` only once
	// the NOT NULL survived; without it the binary planned a full table rebuild
	// against a database Ptah had just applied from that file. See
	// stokaro/ptah#1235 group 5.
	if !column.Nullable {
		parts = append(parts, "NOT NULL")
	} else if column.ExplicitNull {
		parts = append(parts, "NULL")
	}
	if column.Primary {
		parts = append(parts, "PRIMARY KEY")
	}
	if column.AutoInc {
		parts = append(parts, "AUTOINCREMENT")
	}
	if column.Unique {
		parts = append(parts, "UNIQUE")
	}
	if column.GeneratedExpression != "" {
		// SQLite gained generated columns in 3.31, well above the 3.25 step
		// this preset's lower arm describes, so a target pinned there cannot
		// parse the clause. Dropping it silently would turn a generated column
		// into an ordinary one (stokaro/ptah#916).
		if !caps.Has(capability.GeneratedColumns) {
			return "", unsupportedFeaturef(
				"the target SQLite does not support generated columns; column %q declares GENERATED ALWAYS AS",
				column.Name)
		}
		kind := strings.ToUpper(strings.TrimSpace(column.GeneratedKind))
		if kind == "" {
			kind = "VIRTUAL"
		}
		parts = append(parts, fmt.Sprintf("GENERATED ALWAYS AS (%s) %s", column.GeneratedExpression, kind))
	}
	switch {
	case column.Default == nil:
	case column.Default.HasLiteral():
		parts = append(parts, "DEFAULT", defaultlit.ForAffinity(normalize.SQLiteAffinity(columnType), column.Default.Value))
	case column.Default.Expression != "":
		parts = append(parts, "DEFAULT", sqliteDefaultExpression(column.Default.Expression))
	}
	if column.Check != "" {
		if column.CheckName != "" {
			parts = append(parts, "CONSTRAINT", escapeIdentifier(column.CheckName), "CHECK", "("+column.Check+")")
		} else {
			parts = append(parts, "CHECK", "("+column.Check+")")
		}
	}
	if column.ForeignKey != nil {
		parts = append(parts, renderInlineForeignKey(column.ForeignKey))
	}
	return strings.Join(parts, " "), nil
}

// mapColumnType is the type SQLite's renderer writes for a declared column.
//
// Keep the type the catalog stores as a single name. SQLite keeps the
// declaration and derives an affinity from it at use time, so a description of
// a `VARCHAR(80)` column that rendered `TEXT` would replay as a different
// table -- and the comparison then planned a rebuild that copied every row to
// change nothing an application can observe (stokaro/ptah#2040).
//
// A declaration a person wrote still goes through the canonical spelling
// below, which is what gives a Go or HCL schema one type per affinity.
func mapColumnType(column *ast.ColumnNode) string {
	if column.AutoInc {
		// SQLite accepts AUTOINCREMENT only on the exact rowid alias
		// INTEGER PRIMARY KEY. An integer affinity alone does not suffice.
		name := strings.ToUpper(strings.TrimSpace(column.Type))
		// Preserve the spelling of INTEGER when a rebuild carries the
		// column over. Only its aliases need a different type name.
		switch name {
		case "INT", "TINYINT", "SMALLINT", "MEDIUMINT", "BIGINT", "INT2", "INT8", "UNSIGNED BIG INT":
			return "INTEGER"
		}
		if pgtypename.SerialInteger(name) == "" {
			return column.Type
		}
		return "INTEGER"
	}
	// TypeRawSQL counts as the same fact here. A document writes a type the
	// catalog stored as `sql("BOOLEAN")`, and the parser records that as a raw
	// call rather than as a catalog fact -- there is nowhere else for it to
	// land. For SQLite the two mean one thing: this text is the declaration,
	// so write it (stokaro/ptah#2040).
	if column.TypeIsDeclaredText || column.TypeRawSQL {
		return declaredType(column.Type)
	}
	upper := strings.ToUpper(strings.TrimSpace(column.Type))
	base := upper
	if idx := strings.Index(base, "("); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	if pgtypename.SerialInteger(base) != "" {
		return "INTEGER"
	}
	switch base {
	case "BOOLEAN", "BOOL", "AUTO_INCREMENT":
		return "INTEGER"
	case "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "TEXT", "CITEXT", "ENUM":
		return "TEXT"
	case "BYTEA", "BLOB":
		return "BLOB"
	case "DOUBLE PRECISION":
		return "REAL"
	default:
		// A portable declaration can still carry column attributes such
		// as NOT NULL. Only catalog and raw HCL names need quoting above.
		return column.Type
	}
}

// A catalog or an HCL sql() call gives us the name without its quotes.
// Keep ordinary type names and numeric parameters bare. Quote everything
// else as one identifier so punctuation and constraints stay in the name.
var plainType = regexp.MustCompile(`^([a-zA-Z_][a-zA-Z_0-9]*(?: [a-zA-Z_][a-zA-Z_0-9]*)*)(?:\([ ]*[+-]?[0-9]+[ ]*(?:,[ ]*[+-]?[0-9]+[ ]*)?\))?$`)

func declaredType(name string) string {
	if name == "" {
		return ""
	}
	parts := plainType.FindStringSubmatch(name)
	if parts == nil {
		return escapeIdentifier(name)
	}
	for word := range strings.SplitSeq(parts[1], " ") {
		if sqlident.BareOrQuoted(DialectName, word) != word {
			return escapeIdentifier(name)
		}
	}
	return name
}

// sqliteDefaultExpression writes an expression default in the parentheses
// SQLite requires around one. Its grammar takes a literal, a signed number,
// NULL, TRUE, FALSE and the three current-time keywords bare, and anything
// else only in parentheses: measured on SQLite 3.51, `DEFAULT 1 + 2` and
// `DEFAULT datetime('now')` answer a syntax error, and each is accepted in
// parentheses and reported without them. An expression the declaration
// already encloses is written as it is.
func sqliteDefaultExpression(expression string) string {
	trimmed := strings.TrimSpace(expression)
	switch strings.ToUpper(trimmed) {
	case "NULL", "TRUE", "FALSE", "CURRENT_TIME", "CURRENT_DATE", "CURRENT_TIMESTAMP":
		return expression
	}
	if isHexadecimalLiteral(trimmed) || defaultlit.IsPlainNumber(trimmed) ||
		defaultlit.IsSQLLiteral(trimmed) || normalize.Expression(trimmed) != trimmed {
		return expression
	}
	return "(" + trimmed + ")"
}

// isHexadecimalLiteral reports whether value is a hexadecimal integer, 0x1F,
// or a blob literal, x'41', each of which SQLite takes bare in a default.
func isHexadecimalLiteral(value string) bool {
	lower := strings.ToLower(value)
	digits, integer := strings.CutPrefix(lower, "0x")
	if !integer {
		if len(lower) < 3 || !strings.HasPrefix(lower, "x'") || !strings.HasSuffix(lower, "'") {
			return false
		}
		digits = lower[2 : len(lower)-1]
	}
	return (integer && digits != "" || !integer && len(digits)%2 == 0) && strings.Trim(digits, "0123456789abcdef") == ""
}

func renderConstraint(constraint *ast.ConstraintNode) (string, error) {
	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "PRIMARY KEY (" + strings.Join(escapeIdentifierList(constraint.Columns), ", ") + ")", nil
	case ast.UniqueConstraint:
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "UNIQUE (" + strings.Join(escapeIdentifierList(constraint.Columns), ", ") + ")", nil
	case ast.ForeignKeyConstraint:
		if constraint.Reference == nil {
			return "", fmt.Errorf("foreign key constraint missing reference")
		}
		return "  " + renderNamedForeignKey(constraint.Name, constraint.Columns, constraint.Reference), nil
	case ast.CheckConstraint:
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "CHECK (" + constraint.Expression + ")", nil
	default:
		return "", fmt.Errorf("sqlite: unsupported constraint type %v", constraint.Type)
	}
}

func renderInlineForeignKey(ref *ast.ForeignKeyRef) string {
	prefix := ""
	if ref.Name != "" {
		prefix = "CONSTRAINT " + escapeIdentifier(ref.Name) + " "
	}
	return prefix + "REFERENCES " + escapeQualifiedIdentifier(ref.Table) + " (" +
		strings.Join(escapeIdentifierList(ref.ReferencedColumns()), ", ") + ")" +
		renderReferentialActions(ref) + renderDeferral(ref)
}

func renderNamedForeignKey(name string, columns []string, ref *ast.ForeignKeyRef) string {
	prefix := ""
	if name != "" {
		prefix = "CONSTRAINT " + escapeIdentifier(name) + " "
	}
	return prefix + "FOREIGN KEY (" + strings.Join(escapeIdentifierList(columns), ", ") + ") REFERENCES " +
		escapeQualifiedIdentifier(ref.Table) + " (" + strings.Join(escapeIdentifierList(ref.ReferencedColumns()), ", ") + ")" +
		renderReferentialActions(ref) + renderDeferral(ref)
}

// renderDeferral renders DEFERRABLE and its timing.
//
// SQLite's foreign-key grammar carries the clause and the linked engine accepts
// it: measured on sqlite_version() 3.53.3, `CONSTRAINT fk FOREIGN KEY (id)
// REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED` is created without error.
// There is no capability gate here because every SQLite preset Ptah ships has
// the key -- the clause predates every version in the ladder
// (stokaro/ptah#1624).
func renderDeferral(ref *ast.ForeignKeyRef) string {
	if !ref.Deferrable && ref.Initially == "" {
		return ""
	}
	timings := map[string]string{
		"":          "",
		"deferred":  " INITIALLY DEFERRED",
		"immediate": " INITIALLY IMMEDIATE",
	}
	return " DEFERRABLE" + timings[strings.ToLower(strings.TrimSpace(ref.Initially))]
}

func renderReferentialActions(ref *ast.ForeignKeyRef) string {
	var parts []string
	if ref.OnDelete != "" {
		parts = append(parts, "ON DELETE "+ref.OnDelete)
	}
	if ref.OnUpdate != "" {
		parts = append(parts, "ON UPDATE "+ref.OnUpdate)
	}
	if len(parts) == 0 {
		return ""
	}
	return " " + strings.Join(parts, " ")
}

func renderIndexParts(parts []ast.IndexPart) []string {
	rendered := make([]string, 0, len(parts))
	for _, part := range parts {
		spec := escapeIdentifier(part.Name)
		if part.Expr != "" {
			spec = part.Expr
		}
		if part.Desc && part.Expr != "" && !separatesDirection(spec) {
			spec = "(" + spec + ")"
		}
		if part.Desc {
			spec += " DESC"
		}
		rendered = append(rendered, spec)
	}
	return rendered
}

// separatesDirection reports whether a direction written after the expression of
// a key is read apart from it, as a direction of the key: the expression stands
// in parentheses, or is a column under a COLLATE. SQLite keeps the text of a
// CREATE INDEX, and a read takes the direction after any other expression for a
// part of the expression.
func separatesDirection(expression string) bool {
	if _, collated := collatedkey.Read(platform.SQLite, expression); collated {
		return true
	}
	_, _, separate := indexkey.Read(expression, platform.SQLite)
	return separate
}

// escapeIdentifier quotes one stored name. A quote character the name holds is
// part of the name and is doubled, never removed.
func escapeIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}

// escapeQualifiedIdentifier quotes each part of a qualified reference, whose
// parts keep the quotes that delimit them.
func escapeQualifiedIdentifier(identifier string) string {
	parts := splitQualifiedIdentifier(identifier)
	for i, part := range parts {
		parts[i] = escapeIdentifier(unquoteIdentifier(part))
	}
	return strings.Join(parts, ".")
}

func escapeIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = escapeIdentifier(identifier)
	}
	return escaped
}

func escapeQualifiedIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = escapeQualifiedIdentifier(identifier)
	}
	return escaped
}

func unquoteIdentifier(identifier string) string {
	if len(identifier) >= 2 {
		switch {
		case identifier[0] == '"' && identifier[len(identifier)-1] == '"':
			return strings.ReplaceAll(identifier[1:len(identifier)-1], `""`, `"`)
		case identifier[0] == '`' && identifier[len(identifier)-1] == '`':
			return strings.ReplaceAll(identifier[1:len(identifier)-1], "``", "`")
		}
	}
	return identifier
}

// splitQualifiedIdentifier splits on the dots that separate name parts while
// leaving dots inside a double-quoted or backtick-quoted part alone.
//
// Each part is a SLICE of the input, never a character-by-character copy. The
// three delimiters this scan recognizes are ASCII, and UTF-8 is self
// synchronizing -- no byte of a multi-byte sequence is ever below 0x80 -- so a
// byte scan can find them without decoding, and slicing hands every other byte
// back exactly as it arrived. The previous form accumulated `string(character)`
// from a byte, which re-encodes each byte as its own code point: `Ä` (C3 84)
// came back out as `Ã` plus U+0084, renaming every non-ASCII object. See
// stokaro/ptah#1352.
//
// Decoding to runes would fix that case and introduce another: text that is not
// valid UTF-8 -- a Latin-1 schema file, say -- decodes to U+FFFD per bad byte
// and would be rewritten just as silently. A splitter owes its caller the bytes
// it was given.
func splitQualifiedIdentifier(identifier string) []string {
	var parts []string
	start := 0
	inQuotes := false
	inBackticks := false
	for i := range len(identifier) {
		switch identifier[i] {
		case '"':
			inQuotes = !inQuotes
		case '`':
			inBackticks = !inBackticks
		case '.':
			if !inQuotes && !inBackticks {
				parts = append(parts, identifier[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, identifier[start:])
}

func unsupportedFeaturef(format string, args ...any) error {
	return fmt.Errorf("%w: sqlite: %s", ptaherr.ErrUnsupportedFeature, fmt.Sprintf(format, args...))
}

// recordLostOperatorClasses names every operator class the index declares.
//
// A class is declared per index or per part, and the distinct values are
// recorded once each: two columns sharing a class lost one thing, not two.
func (r *Renderer) recordLostOperatorClasses(node *ast.IndexNode) {
	seen := make(map[string]struct{})
	for _, class := range append([]string{node.Operator}, partOperatorClasses(node)...) {
		if class == "" {
			continue
		}
		if _, repeated := seen[class]; repeated {
			continue
		}
		seen[class] = struct{}{}
		r.sink.RecordLostProperty(
			renderdiag.IndexKind, node.Name, renderdiag.OperatorClassProperty, class)
	}
}

// partOperatorClasses returns the class each declared part carries.
func partOperatorClasses(node *ast.IndexNode) []string {
	parts := node.EffectiveParts()
	classes := make([]string, 0, len(parts))
	for _, part := range parts {
		classes = append(classes, part.Operator)
	}
	return classes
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
	r.sink.RecordLostComment(
		renderdiag.ColumnKind,
		renderdiag.ColumnName(table, column.Name),
		column.Comment,
	)
	// AUTOINCREMENT carries no generation mode, start or step, so a
	// declared value reaches the output nowhere.
	r.sink.RecordLostIdentity(renderdiag.ColumnName(table, column.Name), renderdiag.Identity{
		Generation: column.IdentityGeneration,
		Start:      column.IdentityStart,
		Increment:  column.IdentityIncrement,
		Options:    column.IdentityOptions,
	})
	// UNIQUE, AUTOINCREMENT and COLLATE are written; the rest of the
	// column's properties are not.
	r.sink.RecordLostColumnProperties(
		renderdiag.ColumnName(table, column.Name),
		renderdiag.ColumnProperties{NotNullConstraintName: column.NotNullConstraintName},
	)
}
