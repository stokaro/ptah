// Package mysqllike implements the shared SQL renderer for the MySQL family of
// dialects. It is the validity layer of the capability model: planners record
// intent on AST nodes, and this renderer drops modifiers the concrete target
// (MySQL or MariaDB) would reject.
package mysqllike

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlutil"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/viewbody"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/definer"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/mysqlviewsecurity"
	"ptah.run/internal/normalize"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlmode"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

// Renderer provides MySQL-like-specific SQL rendering
type Renderer struct {
	dialect      string
	dialectUpper string
	w            *bufwriter.Writer
	// caps describes what the target dialect line actually accepts. The
	// renderer is the VALIDITY layer of the capability model (issue #226): a
	// planner records intent on AST nodes (e.g. IfExists), and the renderer
	// drops any modifier the concrete target would reject — MySQL 8/9 reject
	// IF EXISTS on constraint and index drops, MariaDB accepts both.
	caps capability.Capabilities
	// sink receives a record for each declaration this target does not emit.
	// A nil sink drops what it is given, so a render nobody asked to report
	// costs nothing.
	sink *renderdiag.Sink
	// tableDatabase is the database the table of the statement being rendered
	// names, and empty where it names none; see [Renderer.inDatabaseOf].
	tableDatabase string
}

// inDatabaseOf runs render with the database name qualifies as the table's
// database. A column default that reads a sequence by a bare name is written
// with it: a statement that names its table's database runs in a session
// over a whole server, which selects no database, and MariaDB resolves the
// sequence when the statement runs.
func (r *Renderer) inDatabaseOf(name string, render func() error) error {
	r.tableDatabase = databaseOf(name)
	defer func() { r.tableDatabase = "" }()
	return render()
}

// databaseOf answers the database a qualified object name names, and empty
// for a bare name.
func databaseOf(name string) string {
	if ref, ok := tableref.Parse(name); ok && ref.Qualified {
		return ref.Schema
	}
	return ""
}

// ReportOmissionsTo directs this renderer's omission records to sink.
//
// The MySQL and MariaDB wrappers delegate here rather than holding a sink of
// their own, for the reason their shared writer is held by pointer: a second
// copy of this state is one that nothing ever reads.
func (r *Renderer) ReportOmissionsTo(sink *renderdiag.Sink) {
	r.sink = sink
}

// New creates a new MySQL-like renderer. The target capabilities are resolved
// from the dialect name (capability.ForDialect), so "mysql" gets the strict
// MySQL preset and "mariadb" the MariaDB one.
func New(dialect string, buf *bufwriter.Writer) *Renderer {
	return NewWithCapabilities(dialect, buf, capability.ForDialect(dialect))
}

// NewWithCapabilities creates a new MySQL-like renderer for a concrete target
// capability set. Live database paths should pass the set resolved from the
// server version; offline paths use New and therefore the dialect default.
func NewWithCapabilities(dialect string, buf *bufwriter.Writer, caps capability.Capabilities) *Renderer {
	return &Renderer{
		w:            buf,
		dialect:      dialect,
		dialectUpper: strings.ToUpper(dialect),
		caps:         caps,
	}
}

// escapeValue writes value as a string literal the target session reads as
// value; see [mysqlrender.QuoteString].
func (r *Renderer) escapeValue(value string) string {
	return mysqlrender.QuoteString(value, r.caps)
}

func (r *Renderer) renderDefaultLiteral(column *ast.ColumnNode) string {
	value := strings.TrimSpace(column.Default.Value)
	// A default already in its quotes, as a schema file writes one, is held in
	// the default sql_mode's spelling.
	if defaultlit.IsEscapedQuotedString(value) {
		return mysqlrender.RespellStrings(value, r.caps)
	}
	if literal, ok := renderBooleanDefaultLiteral(column.Type, value); ok {
		return literal
	}
	if value == "" || mysqlDefaultNeedsLiteralQuotes(column.Type, value) {
		return r.escapeValue(column.Default.Value)
	}
	return column.Default.Value
}

// columnDefaultSQL selects the DEFAULT grammar after the declaration has
// been quoted, so a literal on a MySQL TEXT or JSON column can be wrapped
// as one expression without changing its value.
func (r *Renderer) columnDefaultSQL(column *ast.ColumnNode) (string, error) {
	if column.Default == nil {
		return "", nil
	}
	value := sqlqualifier.QualifiedSequences(column.Default.Expression, r.dialect, r.tableDatabase)
	literal := column.Default.HasLiteral()
	if literal {
		value = r.renderDefaultLiteral(column)
	}
	if strings.TrimSpace(value) == "" {
		return "", nil
	}
	if r.dialect != platform.MySQL {
		if literal {
			return value, nil
		}
		return renderDefaultExpression(column.Type, value), nil
	}
	if mysqlBareDefault(column.Type, value, r.caps) {
		return value, nil
	}
	if !r.caps.Has(capability.ExpressionDefaults) {
		return "", fmt.Errorf("%w: MySQL column %q requires expression defaults (MySQL 8.0.13 or later)",
			ptaherr.ErrUnsupportedFeature, column.Name)
	}
	if normalize.Expression(value) != strings.TrimSpace(value) {
		return value, nil
	}
	return "(" + strings.TrimSpace(value) + ")", nil
}

// mysqlBareDefault recognizes literals MySQL can take directly and its
// DATETIME/TIMESTAMP CURRENT_TIMESTAMP exception.
func mysqlBareDefault(columnType, value string, caps capability.Capabilities) bool {
	value = strings.TrimSpace(value)
	if isMySQLNullDefault(value) {
		return true
	}
	base, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(columnType)), "(")
	base = strings.TrimSpace(base)
	if strings.HasSuffix(base, "text") || strings.HasSuffix(base, "blob") || base == "json" ||
		slices.Contains(mysqlSpatialTypes, base) {
		return false
	}
	quoted := defaultlit.IsEscapedQuotedString(value)
	if caps.Has(capability.NoBackslashEscapes) {
		quoted = defaultlit.IsQuotedString(value)
	}
	return defaultlit.IsPlainNumber(value) || quoted || defaultlit.IsBinaryString(value) || strings.EqualFold(value, "TRUE") || strings.EqualFold(value, "FALSE") ||
		((base == "timestamp" || base == "datetime") && mysqlCurrentTimestampDefault(value))
}

var mysqlSpatialTypes = []string{
	"geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection",
}

func mysqlCurrentTimestampDefault(value string) bool {
	value = strings.Join(strings.Fields(strings.ToUpper(value)), " ")
	current, update, hasUpdate := strings.Cut(value, " ON UPDATE ")
	return isMySQLCurrentTimestamp(current) && (!hasUpdate || isMySQLCurrentTimestamp(update))
}

func isMySQLCurrentTimestamp(value string) bool {
	name, arguments, hasArguments := strings.Cut(value, "(")
	if hasArguments {
		precision, closed := strings.CutSuffix(strings.TrimSpace(arguments), ")")
		if !closed || strings.Trim(strings.TrimSpace(precision), "0123456789") != "" {
			return false
		}
	}
	switch name {
	case "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP":
		return true
	case "NOW":
		return hasArguments
	default:
		return false
	}
}

func renderBooleanDefaultLiteral(columnType, value string) (string, bool) {
	if !isMySQLBooleanType(columnType) {
		return "", false
	}
	switch strings.ToLower(value) {
	case "false":
		return "0", true
	case "true":
		return "1", true
	default:
		return "", false
	}
}

func isMySQLBooleanType(columnType string) bool {
	normalized := strings.ToLower(strings.TrimSpace(columnType))
	return normalized == "bool" ||
		normalized == "boolean" ||
		strings.HasPrefix(normalized, "tinyint(1)")
}

// mysqlDefaultNeedsLiteralQuotes reports whether a literal default is written
// in quotes on a column of columnType.
//
// The literal NULL on a column that stores text is the string: a schema file
// spells SQL NULL as an expression, and a Go or YAML literal is a value. The
// comparison reads it as the string the catalog reports for `DEFAULT 'NULL'`,
// so written bare it would store no default and plan the column on every
// apply.
func mysqlDefaultNeedsLiteralQuotes(columnType, value string) bool {
	if isMySQLNullDefault(value) && !defaultlit.StoresText(columnType) || isMySQLTemporalDefaultExpression(columnType, value) {
		return false
	}

	normalizedType := strings.ToLower(strings.TrimSpace(columnType))
	switch {
	case strings.HasPrefix(normalizedType, "enum("), strings.HasPrefix(normalizedType, "set("):
		return true
	case strings.Contains(normalizedType, "char"), strings.Contains(normalizedType, "text"):
		return true
	case strings.Contains(normalizedType, "binary"), strings.Contains(normalizedType, "blob"), normalizedType == "json":
		return true
	case strings.Contains(normalizedType, "date"), strings.Contains(normalizedType, "time"), strings.Contains(normalizedType, "year"):
		return true
	case normalizedType == "uuid", normalizedType == "inet4", normalizedType == "inet6":
		// MariaDB's own types. A call such as uuid() is the function.
		return !strings.HasSuffix(value, ")")
	default:
		return false
	}
}

// renderDefaultExpression writes an expression default in the parentheses the
// server requires around one. Measured on MySQL 8.4 and 26.10, `DEFAULT 1 + 2`
// answers ERROR 1064, and `DEFAULT now()` on a varchar and `DEFAULT
// CURRENT_TIMESTAMP` on a TEXT column ERROR 1067; each is accepted in
// parentheses. MariaDB 12.3 answers ERROR 1064 to `DEFAULT 1 + 2` too, and
// reports the parenthesized current-time default as it reports the bare one.
// What the server takes bare stays bare, so the catalog reports it as a
// literal where it is one: a number, a quoted string, a bit or hexadecimal
// string, NULL, TRUE or FALSE, a current-time function on a temporal column,
// and an expression the declaration already encloses.
func renderDefaultExpression(columnType, expression string) string {
	trimmed := strings.TrimSpace(expression)
	switch {
	case strings.EqualFold(trimmed, "NULL"), strings.EqualFold(trimmed, "TRUE"), strings.EqualFold(trimmed, "FALSE"),
		defaultlit.IsPlainNumber(trimmed), defaultlit.IsSQLLiteral(trimmed), defaultlit.IsBinaryString(trimmed),
		isMySQLTemporalDefaultExpression(columnType, trimmed), normalize.Expression(trimmed) != trimmed:
		return expression
	}
	return "(" + trimmed + ")"
}

func isMySQLNullDefault(value string) bool {
	return strings.EqualFold(strings.TrimSpace(value), "NULL")
}

// isMySQLTemporalDefaultExpression reports a function for the current time as the
// default of a column that holds a date or a time. The server also takes the ON
// UPDATE clause of the column after the function, and answers ERROR 1064 to the
// clause inside parentheses.
func isMySQLTemporalDefaultExpression(columnType, value string) bool {
	normalizedType := strings.ToLower(strings.TrimSpace(columnType))
	if !strings.Contains(normalizedType, "date") && !strings.Contains(normalizedType, "time") && !strings.Contains(normalizedType, "year") {
		return false
	}

	normalizedValue := strings.Join(strings.Fields(strings.ToUpper(value)), " ")
	if current, update, found := strings.Cut(normalizedValue, " ON UPDATE "); found {
		return isMySQLCurrentTime(current) && isMySQLCurrentTime(update)
	}
	return isMySQLCurrentTime(normalizedValue)
}

// isMySQLCurrentTime reports a function for the current date or time, in capitals.
func isMySQLCurrentTime(normalizedValue string) bool {
	normalizedValue = strings.TrimSuffix(normalizedValue, "()")
	switch normalizedValue {
	case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIME", "LOCALTIMESTAMP", "NOW":
		return true
	default:
		return strings.HasPrefix(normalizedValue, "CURRENT_TIMESTAMP(") ||
			strings.HasPrefix(normalizedValue, "CURRENT_TIME(") ||
			strings.HasPrefix(normalizedValue, "LOCALTIME(") ||
			strings.HasPrefix(normalizedValue, "LOCALTIMESTAMP(") ||
			strings.HasPrefix(normalizedValue, "NOW(")
	}
}

// escapeIdentifier and escapeQualifiedIdentifier quote as the MySQL owner's
// index writer does, so the two cannot spell one name differently.
// escapeIdentifierList is for column names; a list of tables, whose names may
// be qualified, takes escapeQualifiedIdentifierList.
func escapeIdentifier(identifier string) string {
	return mysqlrender.QuoteIdentifier(identifier)
}

func escapeQualifiedIdentifier(identifier string) string {
	return mysqlrender.QuoteQualifiedIdentifier(identifier)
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

// dropConstraintSQL renders a single ALTER TABLE constraint drop.
//
// MySQL/MariaDB constraint drops are type-specific. Foreign keys use the
// dedicated DROP FOREIGN KEY spelling — the one form valid across the entire
// family, including servers that predate the generic DROP CONSTRAINT clause
// (current lines happen to accept the generic clause for FKs too — verified
// live on MySQL 9.7 and MariaDB 10.11 — but there is no reason to give up the
// universal spelling). CHECK constraints on a target without the generic
// clause use DROP CHECK; everything else uses DROP CONSTRAINT.
//
// This is the VALIDITY half of the capability model (issue #226): the planner
// records intent, and the renderer resolves modifiers and spellings against
// ITS target set —
//   - the IF EXISTS guard is MariaDB-only within this family (MySQL rejects
//     it on every constraint-drop spelling), so it renders only when
//     capability.DropConstraintIfExists is present;
//   - the DROP CHECK spelling (op.Check, requested by planners for MySQL
//     8.0.16–8.0.18) exists only on MySQL (capability.DropCheckClause) —
//     MariaDB rejects it (verified live on 10.11), so a stray Check flag
//     reaching a MariaDB renderer degrades to the generic clause, which every
//     CHECK-capable MariaDB accepts.
func (r *Renderer) dropConstraintSQL(table string, op *ast.DropConstraintOperation) string {
	dropSQL := fmt.Sprintf("ALTER TABLE %s DROP", escapeQualifiedIdentifier(table))
	guarded := op.IfExists && r.caps.Has(capability.DropConstraintIfExists)
	switch {
	case op.ForeignKey:
		dropSQL += " FOREIGN KEY"
		if guarded {
			dropSQL += " IF EXISTS"
		}
	case op.Check && r.caps.Has(capability.DropCheckClause):
		dropSQL += " CHECK"
	case op.Unique:
		// ALTER TABLE ... DROP INDEX drops a UNIQUE constraint's backing
		// index and is valid across the entire MySQL/MariaDB family, so the
		// planner-requested spelling needs no capability gate here. The
		// IF EXISTS guard on this spelling is MariaDB-only (verified live:
		// MariaDB 10.11 accepts it, incl. on an absent index; MySQL 9.7
		// rejects it), so it is gated on the index-drop guard capability.
		dropSQL += " INDEX"
		if op.IfExists && r.caps.Has(capability.DropIndexIfExists) {
			dropSQL += " IF EXISTS"
		}
	case op.PrimaryKey:
		dropSQL += " PRIMARY KEY"
		return dropSQL
	case guarded:
		dropSQL += " CONSTRAINT IF EXISTS"
	default:
		dropSQL += " CONSTRAINT"
	}
	return dropSQL + " " + escapeIdentifier(op.ConstraintName)
}

func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	// MySQL and MariaDB name an index only inside its table, so DROP INDEX has
	// no spelling without ON. A node carrying no table is refused rather than
	// rendered as a statement both servers reject -- with the schema quoted into
	// the index name, as `app.i` would be.
	if node.Table == "" {
		return fmt.Errorf("%w: %s: DROP INDEX %s names no table, and this target requires one",
			ptaherr.ErrUnsupportedFeature, r.dialect, node.Name)
	}
	var parts []string
	parts = append(parts, "DROP INDEX")

	// The IF EXISTS guard on DROP INDEX is MariaDB-only (10.1.4+); MySQL has
	// no such form and rejects it. Planners record the guard intent per THEIR
	// capability set (capability.DropIndexIfExists); the renderer validates
	// it again against its own target set, so the guard reaches the SQL only
	// when both layers agree (issue #226).
	if node.IfExists && r.caps.Has(capability.DropIndexIfExists) {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, escapeIdentifier(node.Name), "ON", escapeQualifiedIdentifier(node.Table))

	sql := strings.Join(parts, " ") + ";"

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	r.w.WriteLine(sql)
	return nil
}

// renderCreateType names the user-defined type Ptah does not generate for this
// target. MySQL and MariaDB have no CREATE TYPE object at all; an enum lives in
// the column definition and reaches this renderer that way, never as a node.
//
// A diagnostic naming no object -- "MYSQL does not support CREATE TYPE - enums
// are handled inline in column definitions" -- is survivable only while the
// converter drops domain, composite and range nodes before this renderer sees
// one. It does not, so a schema declaring three domains gets three identical
// lines naming none of them, with a sentence about enums where the node is a
// domain (stokaro/ptah#929 item 5).
func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.notGenerated("CREATE TYPE", node.Name)
	return nil
}

// renderCreateSchema renders a CREATE SCHEMA statement.
func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}
	var parts []string
	parts = append(parts, "CREATE SCHEMA"+guard, escapeIdentifier(node.Name))
	if node.Charset != "" {
		parts = append(parts, "DEFAULT CHARACTER SET", node.Charset)
	}
	if node.Collate != "" {
		parts = append(parts, "COLLATE", node.Collate)
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateDatabase renders a CREATE DATABASE statement.
func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}
	parts := []string{"CREATE DATABASE" + guard, escapeIdentifier(node.Name)}
	if node.Charset != "" {
		parts = append(parts, "DEFAULT CHARACTER SET", node.Charset)
	}
	if node.Collate != "" {
		parts = append(parts, "COLLATE", node.Collate)
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	// MySQL/MariaDB doesn't support ALTER TYPE operations
	// Type changes are handled through ALTER TABLE MODIFY COLUMN
	r.w.WriteLinef("-- %s does not support ALTER TYPE - type changes are handled through ALTER TABLE MODIFY COLUMN", r.dialectUpper)
	return nil
}

func (r *Renderer) Dialect() string {
	return r.dialect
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

// GetDialect returns the database dialect (alias for Dialect for compatibility)
func (r *Renderer) GetDialect() string {
	return r.Dialect()
}

// GetOutput returns the current generated SQL output (alias for Output for compatibility)
func (r *Renderer) GetOutput() string {
	return r.Output()
}

func (r *Renderer) renderUpsert(_ *ast.UpsertNode) error {
	return fmt.Errorf("%w: %s: upsert rendering is not implemented", ptaherr.ErrUnsupportedFeature, r.dialect)
}

// renderCreateTable renders MariaDB-specific CREATE TABLE statements
// createTableTail returns the options and the partitioning clause a CREATE
// TABLE writes after its body. The options a declaration states are the MySQL
// owner's facet; a node built without one carries them as options.
func createTableTail(node *ast.CreateTableNode) (map[string]string, string, error) {
	tableOptions, err := mysqlrender.CreateTableOptions(node.Facets, node.Options)
	if err != nil {
		return nil, "", err
	}
	partitioning, err := mysqlrender.PartitionClause(node.Facets)
	if err != nil {
		return nil, "", err
	}
	return tableOptions, partitioning, nil
}

func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	// AUTO_INCREMENT carries no generation mode, start or step on the column,
	// so a declared value reaches the output nowhere. The table-level
	// AUTO_INCREMENT option is a different declaration and is rendered.
	for _, column := range node.Columns {
		r.sink.RecordLostIdentity(renderdiag.ColumnName(node.Name, column.Name), renderdiag.Identity{
			Generation: column.IdentityGeneration,
			Start:      column.IdentityStart,
			Increment:  column.IdentityIncrement,
			Options:    column.IdentityOptions,
		})
		// This family writes the character set, the collation, the ON UPDATE
		// expression, UNIQUE and AUTO_INCREMENT, so the only column property it
		// loses is the name on a NOT NULL: the server has no syntax for one and
		// the renderer drops the name rather than the constraint.
		r.sink.RecordLostColumnProperties(
			renderdiag.ColumnName(node.Name, column.Name),
			renderdiag.ColumnProperties{NotNullConstraintName: column.NotNullConstraintName},
		)
	}
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}
	tableOptions, partitioning, err := createTableTail(node)
	if err != nil {
		return fmt.Errorf("table %q: %w", node.Name, err)
	}

	if len(node.Columns) == 0 && len(node.Constraints) == 0 && node.SelectBody != "" {
		r.w.Writef("CREATE TABLE%s %s", guard, escapeQualifiedIdentifier(node.Name))
		options := r.renderTableOptions(tableOptions)
		options = appendTableComment(options, r.escapeValue, node.Comment)
		if options != "" {
			r.w.Write(" ")
			r.w.Write(options)
		}
		writeCustomSQL(r.w, node)
		writePartitioning(r.w, partitioning)
		r.w.WriteLinef(" %s;", strings.TrimSpace(node.SelectBody))
		r.w.WriteLine("")
		return nil
	}

	// CREATE TABLE statement
	r.w.WriteLinef("CREATE TABLE%s %s (", guard, escapeQualifiedIdentifier(node.Name))

	var lines []string

	// Render columns
	for _, column := range node.Columns {
		line, err := r.renderColumn(column)
		if err != nil {
			return fmt.Errorf("error rendering column %s: %w", column.Name, err)
		}
		lines = append(lines, line)
	}

	for _, column := range node.Columns {
		if !r.rendersNamedColumnCheckAsTableConstraint(column) {
			continue
		}
		lines = append(lines, fmt.Sprintf("  CONSTRAINT %s CHECK (%s)%s",
			escapeIdentifier(column.CheckName), column.Check, notEnforcedClauses[column.CheckNotEnforced]))
	}

	// Render table-level constraints
	for _, constraint := range node.Constraints {
		line, err := r.renderConstraint(constraint)
		if err != nil {
			return fmt.Errorf("error rendering constraint: %w", err)
		}
		if line != "" {
			lines = append(lines, line)
		}
	}

	lines, err = r.appendIndexLines(lines, node.Indexes)
	if err != nil {
		return err
	}

	// Join all lines
	for i, line := range lines {
		if i == len(lines)-1 {
			r.w.WriteLine(line) // Last line without comma
		} else {
			r.w.WriteLinef("%s,", line)
		}
	}

	r.w.Write(")")

	// Close table definition with MariaDB-specific options
	options := r.renderTableOptions(tableOptions)
	options = appendTableComment(options, r.escapeValue, node.Comment)
	if options != "" {
		r.w.Write(" ")
		r.w.Write(options)
	}

	// The author's own raw tail follows the table options and precedes any
	// SELECT the table is populated from (stokaro/ptah#2590). The
	// partitioning follows both, as MySQL's grammar places partition options
	// after the table options.
	writeCustomSQL(r.w, node)
	writePartitioning(r.w, partitioning)

	if node.SelectBody != "" {
		r.w.Write(" ")
		r.w.Write(strings.TrimSpace(node.SelectBody))
	}

	r.w.WriteLine(";")
	r.w.WriteLine("")

	// Only one newline instead of two for better spacing
	return nil
}

// writeCustomSQL writes the raw SQL tail the author attached to CREATE TABLE,
// preceded by one space, and writes nothing for a table declaring none.
//
// The text is emitted verbatim. Ptah does not parse it, so there is nothing to
// validate it against and nothing to normalize -- see
// [ptah.run/core/ast.CreateTableNode.CustomSQL].
func writeCustomSQL(w *bufwriter.Writer, node *ast.CreateTableNode) {
	if custom := strings.TrimSpace(node.CustomSQL); custom != "" {
		w.Write(" " + custom)
	}
}

// writePartitioning writes the table's PARTITION BY clause, preceded by one
// space, and nothing for a table that is not partitioned.
func writePartitioning(w *bufwriter.Writer, clause string) {
	if clause != "" {
		w.Write(" " + clause)
	}
}

// writeAlterStatementf writes one ALTER TABLE statement of node, with the
// online clause the node asks for appended to it.
//
// Every statement the node renders carries the clause rather than only the
// first: the server reads ALGORITHM and LOCK per statement, so a node whose
// operations render as several statements would otherwise ask for the
// algorithm once and take whatever the server chose for the rest.
func (r *Renderer) writeAlterStatementf(node *ast.AlterTableNode, format string, args ...any) {
	r.w.WriteLinef("%s%s;", fmt.Sprintf(format, args...), r.onlineAlterClause(node))
}

// onlineAlterClause renders the MySQL-family `, ALGORITHM=..., LOCK=...`
// suffix, and is empty when the node asks for nothing.
//
// The clause is a request the server refuses rather than a hint it may ignore,
// which is the reason to write it: whether the change runs in place stops
// being Ptah's model of the release line and becomes the server's answer. A
// target without the grammar records the loss instead of writing a statement
// it would refuse for the wrong reason.
func (r *Renderer) onlineAlterClause(node *ast.AlterTableNode) string {
	if node.Algorithm == "" && node.Lock == "" {
		return ""
	}
	if !r.caps.Has(capability.AlterTableAlgorithmLock) {
		r.sink.RecordLostOnlineAlterClause(node.Name)
		return ""
	}
	var clause strings.Builder
	if node.Algorithm != "" {
		fmt.Fprintf(&clause, ", ALGORITHM=%s", strings.ToUpper(node.Algorithm))
	}
	if node.Lock != "" {
		fmt.Fprintf(&clause, ", LOCK=%s", strings.ToUpper(node.Lock))
	}
	return clause.String()
}

// renderAlterTable renders MariaDB-specific ALTER TABLE statements
func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	return r.visitAlterTableWithEnums(node, nil)
}

// renderColumnNode answers a column reached as a node of its own, which writes
// nothing: a column reaches the output through the table or the ALTER that
// carries it. The name carries the Node suffix because renderColumn is the
// helper that builds the column's text for those two callers.
func (r *Renderer) renderColumnNode(node *ast.ColumnNode) error {
	// This is typically called from within other visitors
	// The actual rendering is done by RenderColumn
	return nil
}

// renderConstraintNode answers a constraint reached as a node of its own, which
// writes nothing, for the reason [Renderer.renderColumnNode] carries.
// renderConstraint is the helper that builds the constraint's text.
func (r *Renderer) renderConstraintNode(node *ast.ConstraintNode) error {
	// This is typically called from within other visitors
	// The actual rendering is done by RenderConstraint
	return nil
}

// renderIndex renders a CREATE INDEX statement for MySQL
func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	r.recordLostIndexProperties(node)
	definition, err := r.indexDefinition(node, "ON "+escapeQualifiedIdentifier(node.Table))
	if err != nil {
		return err
	}
	r.w.WriteLinef("CREATE %s;", strings.Join(definition, " "))
	return nil
}

// recordLostIndexProperties reports what an index declares that this renderer
// writes nowhere.
func (r *Renderer) recordLostIndexProperties(node *ast.IndexNode) {
	// The condition is dropped, so the index covers every row rather than the
	// declared subset. On a unique index that changes which rows the server
	// accepts, which is why it is reported rather than left to the reader to
	// notice.
	if omission, ok := renderdiag.OmittedIndexPredicate(r.dialect, node.Name, node.Condition); ok {
		r.sink.Record(omission)
	}
	// Only the PostgreSQL family has an operator-class clause, so a declared
	// class reaches the output nowhere here.
	r.recordLostOperatorClasses(node)
	// The FULLTEXT parser is written below; index storage parameters are a
	// PostgreSQL clause and reach the output nowhere here.
	r.sink.RecordLostStorageParams(node.Name, node.StorageParams)
	// FULLTEXT and SPATIAL are written as a prefix below and HASH as a USING
	// clause. Any other access method has no spelling here, so it reaches the
	// output nowhere.
	if mysqlIndexPrefixType(node.Type) == "" && mysqlindex.Method(node.Type) == "" {
		r.sink.RecordLostIndexType(node.Name, node.Type)
	}
}

// indexDefinition is an index from its kind to its options, as CREATE INDEX
// and ALTER TABLE ... ADD INDEX both write it; see
// [mysqlrender.IndexDefinition], which the owner's index replacement writes
// with too. The node's facets were validated when it was prepared.
func (r *Renderer) indexDefinition(node *ast.IndexNode, placement string) ([]string, error) {
	index, err := mysqlast.IndexFromNode(node)
	if err != nil {
		return nil, err
	}
	if err := mysqlrender.ValidateIndexParts(r.dialect, index); err != nil {
		return nil, err
	}
	return mysqlrender.IndexDefinition(r.dialect, r.caps, index, placement), nil
}

// hiddenIndexWord is how the dialect says whether the optimizer uses an
// index; see [mysqlrender.HiddenIndexWord].
func (r *Renderer) hiddenIndexWord(invisible bool) string {
	return mysqlrender.HiddenIndexWord(r.dialect, invisible)
}

// mysqlIndexPrefixType is the access-method keyword this index's DDL carries.
//
// The classification is [mysqlindex.KindOf] rather than a switch here, because
// the comparator has to ask the same question: what the DDL emits and what a
// comparison accepts as satisfying it are one decision, and two copies of it
// agreed until one was extended (stokaro/ptah#2721).
func mysqlIndexPrefixType(indexType string) string {
	return mysqlindex.KindOf(indexType).Prefix()
}

// renderEnum renders enum handling for MariaDB (inline ENUM types like MySQL)
func (r *Renderer) renderEnum(node *ast.EnumNode) error {
	// MariaDB doesn't have separate enum types like PostgreSQL
	// Enums are defined inline in column definitions like MySQL
	// So this method doesn't render anything for MariaDB
	return nil
}

// renderComment renders a comment
// renderComment writes a comment node -- a planner's note or warning -- as a
// plain line comment. It is not closed with a trailing marker the way a table
// banner is: a script writer may put a semicolon after a statement, and a note
// that ends in " --" then reads as "--;" (stokaro/ptah#3903). An empty comment
// is a separator line.
func (r *Renderer) renderComment(node *ast.CommentNode) error {
	if node.Text == "" {
		r.w.WriteLine("--")
		return nil
	}
	r.w.WriteLinef("-- %s", node.Text)
	return nil
}

// renderDropTable renders MariaDB-specific DROP TABLE statements
func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	// Build DROP TABLE statement with MariaDB-specific features
	var parts []string
	parts = append(parts, "DROP TABLE")

	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}

	parts = append(parts, strings.Join(escapeQualifiedIdentifierList(node.TableNames()), ", "))

	// MariaDB doesn't support CASCADE for DROP TABLE like PostgreSQL
	// Ignore the Cascade flag for MariaDB

	sql := strings.Join(parts, " ") + ";"

	// Add comment if provided
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	r.w.WriteLine(sql)
	return nil
}

// renderDropType names the type this target does not drop, and names the object
// rather than the engine.
//
// A message reading "MariaDB does not support DROP TYPE - enums are handled
// inline in column definitions" is wrong twice over: it blames the engine for a
// decision of Ptah's. This one names the object it is talking about, the way
// the rest of this renderer's diagnostics do (stokaro/ptah#1708).
func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.notGenerated("DROP TYPE", node.Name)
	return nil
}

// renderCreateView renders a CREATE VIEW statement for MySQL/MariaDB.
func (r *Renderer) renderCreateView(node *ast.CreateViewNode) error {
	if err := viewrefusal.IfNotExists(r.dialect, node); err != nil {
		return err
	}
	if err := viewrefusal.Attributes(r.dialect, node.Name, node.Attributes); err != nil {
		return err
	}
	if err := viewrefusal.Options(r.dialect, "view", node.Name, node.Options); err != nil {
		return err
	}
	if err := viewrefusal.Owner(r.dialect, "view", node.Name, node.Owner); err != nil {
		return err
	}
	securityClause, err := mysqlviewsecurity.Clause(node.Security)
	if err != nil {
		return fmt.Errorf("view %s: %w", node.Name, err)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	create := "CREATE"
	if node.Replace {
		create += " OR REPLACE"
	}
	if node.Definer != "" {
		definerClause, err := definer.Clause(node.Definer)
		if err != nil {
			return fmt.Errorf("view %s: %w", node.Name, err)
		}
		create += " " + definerClause
	}
	if securityClause != "" {
		create += " " + securityClause
	}
	create += " VIEW"
	r.w.WriteLinef("%s %s AS", create, escapeQualifiedIdentifier(node.Name))
	// A view named with its database is created in a session over a whole
	// server, which selects no database, and the server resolves the body's
	// relations when it creates the view.
	body := sqlqualifier.QualifiedViewBody(strings.TrimSpace(node.Body), r.dialect, databaseOf(node.Name))
	r.w.WriteLine(viewbody.Text(body, node, r.dialect))
	r.w.WriteLine(";")
	return nil
}

// renderDropView renders a DROP VIEW statement for MySQL/MariaDB.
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

// renderCreateMaterializedView refuses: MySQL and MariaDB have no materialized
// view object.
//
// Rendering a comment instead makes `schema render` exit 0 on a model the
// planner refuses at `schema apply` time, so the surface a user is told to
// validate with disagrees with the surface that executes. Refusing here makes
// them agree, and matches how SQLite answers the same input.
func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	return r.materializedViewsUnsupported("CREATE MATERIALIZED VIEW", node.Name)
}

// renderDropMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	return r.materializedViewsUnsupported("DROP MATERIALIZED VIEW", node.Name)
}

// renderRefreshMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	return r.materializedViewsUnsupported("REFRESH MATERIALIZED VIEW", node.Name)
}

func (r *Renderer) materializedViewsUnsupported(statement, name string) error {
	return fmt.Errorf("%w: %s: %s %s: materialized views are not supported by MySQL or MariaDB; remove matview definitions for this target",
		ptaherr.ErrUnsupportedFeature, r.dialect, statement, name)
}

// renderCreateTrigger renders a CREATE TRIGGER statement for MySQL/MariaDB.
//
// MySQL and MariaDB have row-level triggers only. A FOR EACH STATEMENT trigger
// is refused rather than rendered as FOR EACH ROW: silently changing the level
// makes the trigger fire once per affected row instead of once per statement,
// which is a different program. SQLite already refuses the same input, and this
// matches it.
func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	forEach := strings.ToUpper(strings.TrimSpace(node.ForEach))
	if forEach == "" {
		forEach = "ROW"
	}
	if forEach != "ROW" {
		return fmt.Errorf("%w: %s: FOR EACH %s triggers are not supported", ptaherr.ErrUnsupportedFeature, r.dialect, forEach)
	}
	if reason := unsupportedTriggerClause(node); reason != "" {
		return fmt.Errorf("%w: %s: trigger %q %s", ptaherr.ErrUnsupportedFeature, r.dialect, node.Name, reason)
	}
	if err := checkSQLMode(node.SQLMode); err != nil {
		return &ptaherr.RenderError{Dialect: r.dialect, Err: err, Message: fmt.Sprintf("trigger %s: %s", node.Name, err.Error())}
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	if node.Replace && !r.caps.Has(capability.CreateOrReplaceTrigger) {
		r.w.WriteLinef("DROP TRIGGER IF EXISTS %s;", triggerName(node.Name, node.Table))
	}
	create := "CREATE TRIGGER"
	if node.Replace && r.caps.Has(capability.CreateOrReplaceTrigger) {
		create = "CREATE OR REPLACE TRIGGER"
	}
	// The order clause places the trigger after the one it follows. Without
	// it the server runs a trigger created again after every other trigger
	// of its table, timing and event, so a plan that recreates one changes
	// the order the others run in.
	order := ""
	if follows := strings.TrimSpace(node.Follows); follows != "" {
		order = "FOLLOWS " + escapeIdentifier(follows) + " "
	} else if precedes := strings.TrimSpace(node.Precedes); precedes != "" {
		order = "PRECEDES " + escapeIdentifier(precedes) + " "
	}
	r.underSQLMode(node.SQLMode, func() {
		r.w.WriteLinef("%s %s %s %s ON %s FOR EACH ROW %s%s",
			create, triggerName(node.Name, node.Table), node.Timing, node.Event, escapeQualifiedIdentifier(node.Table), order, terminateStatement(node.Body))
	})
	return nil
}

// checkSQLMode refuses a sql_mode the object cannot be created under
// ([sqlmode.Check]), before anything of the object is written.
func checkSQLMode(mode *string) error {
	if mode == nil {
		return nil
	}
	return sqlmode.Check(*mode)
}

// underSQLMode writes the statement write writes, under mode where the
// object carries one. The server keeps the sql_mode of the session that
// creates a routine or a trigger and runs its body under it, so the statement
// runs between [sqlmode.SaveStatement] and [sqlmode.CarriedStatement] in
// front of it and [sqlmode.RestoreStatement] after it, as mysqldump writes
// them, in a plan, a migration file and a rollback alike. Nil writes the
// statement alone, and the object takes the session's mode.
func (r *Renderer) underSQLMode(mode *string, write func()) {
	if mode == nil {
		write()
		return
	}
	r.w.WriteLinef("%s;", sqlmode.SaveStatement)
	r.w.WriteLinef("%s;", sqlmode.CarriedStatement(r.escapeValue(sqlmode.Held(*mode))))
	write()
	r.w.WriteLinef("%s;", sqlmode.RestoreStatement)
}

// unsupportedTriggerClause names the first part of a trigger this family
// cannot express, or returns "". A MySQL or MariaDB trigger fires on exactly
// one of INSERT, UPDATE and DELETE, for every row, with no condition and no
// column list; keeping one member of an event list or dropping a WHEN would
// create a trigger that fires at other times than the one declared.
func unsupportedTriggerClause(node *ast.CreateTriggerNode) string {
	events := triggerdef.Events(node.Event)
	switch {
	case len(events) > 1:
		return "fires on several events (" + strings.TrimSpace(node.Event) + "); a trigger here fires on one"
	case triggerdef.Includes(events, "TRUNCATE"):
		return "fires on TRUNCATE, which has no trigger here"
	case triggerdef.NamesColumns(events):
		return "fires on an UPDATE of named columns, which has no trigger here"
	case strings.TrimSpace(node.When) != "":
		return "has a WHEN condition, which has no trigger here"
	case node.OldTable != "" || node.NewTable != "":
		return "declares transition tables, which have no trigger here"
	case node.StatesRowAliasesOrStatus():
		return "names Oracle row aliases or a trigger status, which have no trigger here"
	default:
		return ""
	}
}

// terminateStatement returns body with exactly one trailing semicolon. A body
// annotation is naturally spelled as a complete SQL statement ending in ";", so
// a body that ends in one gets no second one. A body that ends in a line
// comment, as the catalog keeps one written before its semicolon, takes the
// semicolon on a line of its own: on the comment's line the semicolon is part
// of the comment, and the statement after it in a migration file runs into
// this one.
func terminateStatement(body string) string {
	trimmed := strings.TrimSpace(body)
	switch {
	case sqlscript.EndsInLineComment(trimmed):
		return trimmed + "\n;"
	case strings.HasSuffix(trimmed, ";"):
		return trimmed
	default:
		return trimmed + ";"
	}
}

// renderDropTrigger renders a DROP TRIGGER statement for MySQL/MariaDB.
func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP TRIGGER"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, triggerName(node.Name, node.Table))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// triggerName quotes a trigger's name, qualified by the database of the table
// it belongs to where table names one. A trigger lives in its table's
// database, and a whole-server session selects no database: there an
// unqualified CREATE TRIGGER or DROP TRIGGER is refused with Error 1046 (No
// database selected), measured on MySQL 8.4.13 and MariaDB 11.8.9. Without the
// qualifier, a plan that drops a database's routines and then its trigger stops
// at the trigger, with the routines gone and the trigger, its table and its
// views kept.
func triggerName(name, table string) string {
	ref, ok := tableref.Parse(table)
	if !ok || !ref.Qualified {
		return escapeIdentifier(name)
	}
	return escapeIdentifier(ref.Schema) + "." + escapeIdentifier(name)
}

// RenderColumn renders a column definition
func (r *Renderer) renderColumn(column *ast.ColumnNode) (string, error) {
	var parts []string

	// Column name and type
	columnType := r.renderColumnType(column, column.Type)
	parts = append(parts, fmt.Sprintf("  %s %s", escapeIdentifier(column.Name), columnType))
	parts = r.appendColumnCharsetCollate(parts, column)

	parts = r.appendColumnMainClauses(parts, column)
	parts = r.appendColumnComment(parts, column)
	parts, err := r.appendColumnTail(parts, column)
	return strings.Join(parts, " "), err
}

// writeSetComment renders a table's comment transition, which MySQL and MariaDB
// spell as a table option rather than a statement of its own.
//
// A COLUMN is refused rather than rendered. These engines have no way to change
// one attribute of a column: MODIFY COLUMN restates the whole definition, and
// that definition already carries the comment, so a column's comment travels
// with the column and never arrives here. An operation that did would be a
// planner bug, and rendering something plausible for it would hide the bug
// behind valid-looking SQL (stokaro/ptah#2168).
func (r *Renderer) writeSetComment(node *ast.AlterTableNode, op *ast.SetCommentOperation) error {
	if op.Column != "" {
		return fmt.Errorf(
			"%s renders a column comment as part of MODIFY COLUMN, not on its own: column %q of table %q",
			r.dialectUpper, op.Column, node.Name)
	}
	r.writeAlterStatementf(node, "ALTER TABLE %s COMMENT=%s",
		escapeQualifiedIdentifier(node.Name), r.escapeValue(op.Comment))
	return nil
}

// writeTableCollation renders the change of a table's default collation, with
// its character set where the operation names one, as table options. A name
// that is not spelled as the server names a character set or a collation, in
// ASCII letters, digits and underscores, is refused rather than written into
// the statement.
func (r *Renderer) writeTableCollation(node *ast.AlterTableNode, op *ast.SetTableCollationOperation) error {
	options := "COLLATE " + op.Collation
	if op.Charset != "" {
		options = "CHARSET " + op.Charset + ", " + options
	}
	for _, name := range []string{op.Charset, op.Collation} {
		if strings.TrimLeft(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != "" {
			return fmt.Errorf("%w: %s: %q is not a character set or collation name, in the default collation of table %q",
				ptaherr.ErrInvalidSchemaDiff, r.dialectUpper, name, node.Name)
		}
	}
	if op.Collation == "" {
		return fmt.Errorf("%w: %s: the default collation change of table %q names no collation",
			ptaherr.ErrInvalidSchemaDiff, r.dialectUpper, node.Name)
	}
	r.writeAlterStatementf(node, "ALTER TABLE %s %s", escapeQualifiedIdentifier(node.Name), options)
	return nil
}

// appendColumnComment writes the column's own COMMENT clause.
//
// It was written on the ALTER path and not on the CREATE one, so one
// declaration produced two different databases depending on whether the column
// arrived with its table or after it. Measured on MariaDB 12.3 from one HCL
// document (stokaro/ptah#2164):
//
//	applied to an empty database   -> COLUMN_COMMENT ''
//	applied as ADD COLUMN          -> COLUMN_COMMENT 'login address'
//
// The table's own comment survived both, which is what made the loss hard to
// see: the schema looked commented.
func (r *Renderer) appendColumnComment(parts []string, column *ast.ColumnNode) []string {
	if column.Comment == "" {
		return parts
	}
	return append(parts, fmt.Sprintf("COMMENT %s", r.escapeValue(column.Comment)))
}

func (r *Renderer) appendColumnMainClauses(parts []string, column *ast.ColumnNode) []string {
	nullability := r.columnNullabilityClause(column)
	if column.GeneratedExpression != "" {
		parts = append(parts, renderGeneratedColumn(column))
		return appendMySQLColumnConstraints(parts, column, nullability)
	}
	parts = appendMySQLColumnConstraints(parts, column, nullability)
	if column.AutoInc {
		parts = append(parts, r.renderAutoIncrement())
	}
	return parts
}

func (r *Renderer) columnNullabilityClause(column *ast.ColumnNode) string {
	switch {
	case r.dialect == platform.MariaDB && column.GeneratedExpression != "":
		if !column.Nullable {
			r.sink.Record(renderdiag.Omission{
				Reason: renderdiag.ReasonUnsupported, Kind: "column", Name: column.Name,
				Property: "nullability", Detail: "NOT NULL",
			})
		}
		return ""
	case !column.Nullable:
		return "NOT NULL"
	case column.ExplicitNull:
		return "NULL"
	default:
		return ""
	}
}

func appendMySQLColumnConstraints(parts []string, column *ast.ColumnNode, nullability string) []string {
	if column.Primary {
		parts = append(parts, "PRIMARY KEY")
		// And UNIQUE beside it when the column carries both. An `else` here
		// renders a column that is primary AND unique as the primary key alone
		// -- a schema with different key semantics than the one that was read,
		// emitted at exit 0 (stokaro/ptah#2787).
		//
		// The two engines answer differently and both answers are reproduced by
		// writing what the source wrote: measured, MySQL 8.4 builds a secondary
		// unique index for `a INT PRIMARY KEY UNIQUE` and MariaDB 11.8 folds it
		// into the primary key. A column reaches here carrying both only when
		// the source spelled them inline, because a table-level primary key
		// over a unique column is kept as a table constraint by
		// `modelast.tableNeedsPrimaryKeyConstraint` -- where MariaDB's folding
		// would otherwise lose the source's second index.
		//
		// NOT NULL stays out: MySQL implies it from PRIMARY KEY, which is why
		// this branch never emitted it.
		if column.Unique {
			parts = append(parts, "UNIQUE")
		}
		return parts
	}
	if nullability != "" {
		parts = append(parts, nullability)
	}
	if column.Unique {
		parts = append(parts, "UNIQUE")
	}
	return parts
}

func (r *Renderer) appendColumnTail(parts []string, column *ast.ColumnNode) ([]string, error) {
	if defaultSQL, err := r.columnDefaultSQL(column); err != nil {
		return nil, err
	} else if defaultSQL != "" {
		parts = append(parts, "DEFAULT "+defaultSQL)
	}
	if _, onUpdate := columnSettings(column); onUpdate != "" {
		parts = append(parts, "ON UPDATE", onUpdate)
	}

	// Check constraint. When `check_name=` is provided, emit the explicit
	// `CONSTRAINT <name> CHECK (...)` form so the constraint round-trips
	// stably through introspection (which otherwise auto-names CHECKs as
	// `<table>_chk_N` and would not match the drift detector's expected name).
	if column.Check != "" && !r.rendersNamedColumnCheckAsTableConstraint(column) {
		if column.CheckName != "" && !r.namesColumnCheckAfterColumn(column) {
			parts = append(parts, fmt.Sprintf("CONSTRAINT %s CHECK (%s)", escapeIdentifier(column.CheckName), column.Check))
		} else {
			parts = append(parts, fmt.Sprintf("CHECK (%s)", column.Check))
		}
		// The shared renderer has refused the clause on a target without it.
		if column.CheckNotEnforced {
			parts = append(parts, "NOT ENFORCED")
		}
	}
	if r.needsMariaDBJSONCheck(column) {
		parts = append(parts, fmt.Sprintf("CHECK (json_valid(%s))", escapeIdentifier(column.Name)))
	}

	return parts, nil
}

// rendersNamedColumnCheckAsTableConstraint reports whether a column's named
// CHECK is written at table level. MariaDB takes no name for a CHECK written on
// a column: measured on 11.8.9, `a int CONSTRAINT x CHECK (a > 0)` is ERROR
// 1064. A CHECK named after its own column is the exception; see
// [Renderer.namesColumnCheckAfterColumn].
func (r *Renderer) rendersNamedColumnCheckAsTableConstraint(column *ast.ColumnNode) bool {
	return r.dialect == "mariadb" && column.Check != "" && column.CheckName != "" &&
		!r.namesColumnCheckAfterColumn(column)
}

// namesColumnCheckAfterColumn reports whether the server names the column's
// CHECK what the column declares, with nothing written: MariaDB names a CHECK
// written on a column after the column, and keeps it at column level, so the
// unnamed spelling is the one that builds the declared object. Written at
// table level under the column's name, the same CHECK would be a table-level
// one (stokaro/ptah#3741).
func (r *Renderer) namesColumnCheckAfterColumn(column *ast.ColumnNode) bool {
	return r.dialect == "mariadb" && column.CheckName != "" && strings.EqualFold(column.CheckName, column.Name)
}

// renderColumnType is the type column is written with. An ENUM or SET type
// carries its values as literals in the default sql_mode's spelling, as the
// catalog reports them, and is written for the target session.
func (r *Renderer) renderColumnType(column *ast.ColumnNode, columnType string) string {
	if r.isMariaDBJSONColumn(column) {
		return "longtext"
	}
	lower := strings.ToLower(strings.TrimSpace(columnType))
	if strings.HasPrefix(lower, "enum") || strings.HasPrefix(lower, "set") {
		return mysqlrender.RespellStrings(columnType, r.caps)
	}
	return columnType
}

func (r *Renderer) appendColumnCharsetCollate(parts []string, column *ast.ColumnNode) []string {
	charset, _ := columnSettings(column)
	collate := column.Collate
	if r.isMariaDBJSONColumn(column) {
		if charset == "" {
			charset = "utf8mb4"
		}
		if collate == "" {
			collate = "utf8mb4_bin"
		}
	}
	if charset != "" {
		parts = append(parts, "CHARACTER SET", charset)
	}
	if collate != "" {
		parts = append(parts, "COLLATE", collate)
	}
	return parts
}

// columnSettings returns the character set and ON UPDATE expression the MySQL
// owner's facet states for column. The facets were checked when the column
// was prepared for this target, which refuses a value this read could not
// interpret, so a failed read here states nothing.
func columnSettings(column *ast.ColumnNode) (charset, onUpdate string) {
	charset, onUpdate, err := mysqlrender.ColumnClauses(column.Facets)
	if err != nil {
		return "", ""
	}
	return charset, onUpdate
}

func (r *Renderer) isMariaDBJSONColumn(column *ast.ColumnNode) bool {
	return schemaprep.JSONHeldAsText(column.Type, r.dialect)
}

func (r *Renderer) needsMariaDBJSONCheck(column *ast.ColumnNode) bool {
	return schemaprep.NeedsJSONCheck(column.Type, column.Check, r.dialect)
}

func renderGeneratedColumn(column *ast.ColumnNode) string {
	sql := fmt.Sprintf("GENERATED ALWAYS AS (%s)", column.GeneratedExpression)
	if column.GeneratedKind != "" {
		sql += " " + strings.ToUpper(strings.TrimSpace(column.GeneratedKind))
	}
	return sql
}

// renderAutoIncrement renders auto increment (dialect-specific, override in subclasses)
func (r *Renderer) renderAutoIncrement() string {
	return "AUTO_INCREMENT" // Default MySQL/MariaDB style
}

// renderTableOptions renders MariaDB table options (same as MySQL)
// appendTableComment puts a table's own comment where the server will keep it.
//
// It was written as an SQL line comment above the statement -- decoration the
// server never sees -- so a table's comment did not survive a replay. Measured
// on MariaDB 12.3, source against the replay of Ptah's own description read
// back with an independent reader:
//
//	-CREATE TABLE `customers` (...) COMMENT "people who buy";
//	+CREATE TABLE `customers` (...);
//
// --dry-run against the source reported `Schema is synced` throughout, because
// the reader carries the comment correctly and only the rendering drops it
// (stokaro/ptah#2129).
//
// It is appended after renderTableOptions rather than added to that map: the
// comment reaches the renderer as a field of its own, and putting it in the
// options would make it indistinguishable from a COMMENT somebody wrote as a
// table option by hand.
func appendTableComment(options string, escape func(string) string, comment string) string {
	if comment == "" {
		return options
	}
	rendered := "COMMENT=" + escape(comment)
	if options == "" {
		return rendered
	}
	return options + " " + rendered
}

func (r *Renderer) renderTableOptions(options map[string]string) string {
	knownOrder := []string{"ENGINE", "AUTO_INCREMENT", "CHARSET", "COLLATE"}
	parts := make([]string, 0, len(options))
	renderOption := func(key string) {
		if value, ok := options[key]; ok {
			parts = append(parts, fmt.Sprintf("%s=%s", key, value))
		}
	}

	for _, key := range knownOrder {
		renderOption(key)
	}

	var unknownKeys []string
	for key := range options {
		if !slices.Contains(knownOrder, key) {
			unknownKeys = append(unknownKeys, key)
		}
	}
	slices.Sort(unknownKeys)
	for _, key := range unknownKeys {
		renderOption(key)
	}
	return strings.Join(parts, " ")
}

// renderConstraint renders a table-level constraint
func (r *Renderer) renderConstraint(constraint *ast.ConstraintNode) (string, error) {
	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		// The method follows the parts, the place MariaDB 11.8.9 prints it back
		// in SHOW CREATE TABLE, and the block-size hint the MySQL owner keeps
		// on the key and the comment follow it, as they do for any index.
		key, err := mysqlast.PrimaryKeyFromNode(constraint)
		if err != nil {
			return "", err
		}
		return "  " + strings.Join(mysqlrender.IndexDefinition(r.dialect, r.caps, key, ""), " "), nil
	case ast.UniqueConstraint:
		if constraint.Name != "" {
			return fmt.Sprintf("  CONSTRAINT %s UNIQUE (%s)", escapeIdentifier(constraint.Name), renderMySQLConstraintColumns(constraint)), nil
		}
		return fmt.Sprintf("  UNIQUE (%s)", renderMySQLConstraintColumns(constraint)), nil
	case ast.ForeignKeyConstraint:
		return r.renderForeignKeyConstraint(constraint)
	case ast.CheckConstraint:
		check := fmt.Sprintf("  CHECK (%s)", constraint.Expression)
		if constraint.Name != "" {
			check = fmt.Sprintf("  CONSTRAINT %s CHECK (%s)", escapeIdentifier(constraint.Name), constraint.Expression)
		}
		return check + notEnforcedClauses[constraint.NotEnforced], nil
	default:
		return "", fmt.Errorf("unknown constraint type: %v", constraint.Type)
	}
}

func renderMySQLConstraintColumns(constraint *ast.ConstraintNode) string {
	if len(constraint.ColumnParts) == 0 {
		return strings.Join(escapeIdentifierList(constraint.Columns), ", ")
	}
	parts := make([]string, 0, len(constraint.ColumnParts))
	for _, column := range constraint.ColumnParts {
		part := escapeIdentifier(column.Name)
		if column.Prefix != "" {
			part += " (" + column.Prefix + ")"
		}
		if column.Desc {
			part += " DESC"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, ", ")
}

// renderForeignKeyConstraint renders a foreign key constraint
func (r *Renderer) renderForeignKeyConstraint(constraint *ast.ConstraintNode) (string, error) {
	if constraint.Reference == nil {
		return "", fmt.Errorf("foreign key constraint missing reference")
	}

	ref := constraint.Reference
	referenced := "%s(%s)"
	if ref.CatalogOrder {
		referenced = "%s (%s)"
	}
	result := fmt.Sprintf("  CONSTRAINT %s FOREIGN KEY (%s) REFERENCES "+referenced,
		escapeIdentifier(constraint.Name),
		strings.Join(escapeIdentifierList(constraint.Columns), ", "),
		escapeQualifiedIdentifier(ref.Table),
		strings.Join(escapeIdentifierList(ref.ReferencedColumns()), ", "))
	// The MATCH type follows the referenced columns. MySQL 8.4.11 and 9.7.2
	// keep it in REFERENTIAL_CONSTRAINTS.MATCH_OPTION and leave it out of
	// SHOW CREATE TABLE; the shared renderer has refused it on MariaDB, which
	// records NONE.
	if ref.Match != "" {
		result += " MATCH " + ref.Match
	}

	if ref.CatalogOrder && ref.OnUpdate != "" {
		result += fmt.Sprintf(" ON UPDATE %s", ref.OnUpdate)
	}
	if ref.OnDelete != "" {
		result += fmt.Sprintf(" ON DELETE %s", ref.OnDelete)
	}

	if !ref.CatalogOrder && ref.OnUpdate != "" {
		result += fmt.Sprintf(" ON UPDATE %s", ref.OnUpdate)
	}
	if ref.Deferrable || ref.Initially != "" {
		// Neither engine parses the clause at all: measured, `DEFERRABLE
		// INITIALLY DEFERRED` on a foreign key is error 1064 on MySQL 8.4.11
		// and on MariaDB 11.8.8. Rendering the constraint without it would
		// produce one that rejects exactly the writes the author deferred the
		// check for, at apply time on data rather than here on a line of DDL
		// (stokaro/ptah#1624).
		return "", fmt.Errorf(
			"%w: %s does not support DEFERRABLE foreign keys; constraint %q declares one",
			ptaherr.ErrUnsupportedFeature, r.dialect, constraint.Name)
	}

	return result, nil
}

// renderColumnWithEnums renders a column with enum support for MariaDB
func (r *Renderer) renderColumnWithEnums(column *ast.ColumnNode, enumValues []string) (string, error) {
	var parts []string

	// Handle enum types inline for MariaDB. The values are quoted for the
	// target session here, so the type is not written again for it.
	columnType := r.renderColumnType(column, column.Type)
	if len(enumValues) > 0 {
		quotedValues := make([]string, len(enumValues))
		for i, value := range enumValues {
			quotedValues[i] = r.escapeValue(value)
		}
		columnType = fmt.Sprintf("ENUM(%s)", strings.Join(quotedValues, ", "))
	}

	// Column name and type
	parts = append(parts, fmt.Sprintf("  %s %s", escapeIdentifier(column.Name), columnType))
	parts = r.appendColumnCharsetCollate(parts, column)

	parts = r.appendColumnMainClauses(parts, column)
	parts, err := r.appendColumnTail(parts, column)
	if err != nil {
		return "", err
	}
	parts = r.appendColumnComment(parts, column)

	return strings.Join(parts, " "), nil
}

// VisitAlterTableWithEnums renders MariaDB-specific ALTER TABLE statements with enum support
func (r *Renderer) visitAlterTableWithEnums(node *ast.AlterTableNode, enums map[string][]string) error {
	if handled, err := r.writePrimaryKeyReplacement(node); handled {
		return err
	}
	prefix := "ALTER TABLE " + escapeQualifiedIdentifier(node.Name) + " "
	return r.w.WriteAlterTable(node, prefix, r.dialect, r.caps, func(operations []ast.AlterOperation) error {
		return r.writeAlterTableOperations(node, operations, enums)
	})
}

// appendIndexLines writes the indexes a table declares in its column list.
func (r *Renderer) appendIndexLines(lines []string, indexes []*ast.IndexNode) ([]string, error) {
	for _, index := range indexes {
		definition, err := r.indexDefinition(index, "")
		if err != nil {
			return nil, fmt.Errorf("error rendering index %s: %w", index.Name, err)
		}
		lines = append(lines, "  "+strings.Join(definition, " "))
	}
	return lines, nil
}

// writeColumnStatement writes `ALTER TABLE t <clause> <column>` for a column
// an ADD COLUMN or a MODIFY COLUMN states in full, with the values of the
// enum type the column names, if any.
func (r *Renderer) writeColumnStatement(node *ast.AlterTableNode, clause string, column *ast.ColumnNode, enums map[string][]string) error {
	line, err := r.renderColumnWithEnums(column, enums[column.Type])
	if err != nil {
		return err
	}
	// The column renders indented for CREATE TABLE.
	r.writeAlterStatementf(node, "ALTER TABLE %s %s %s", escapeQualifiedIdentifier(node.Name), clause, strings.TrimPrefix(line, "  "))
	return nil
}

func (r *Renderer) writeAlterTableOperations(node *ast.AlterTableNode, operations []ast.AlterOperation, enums map[string][]string) error {
	for _, operation := range operations {
		switch op := operation.(type) {
		case *ast.ExtensionAlterOperation:
			if err := r.renderOwnedExtension(node, ast.AlterExtension, op.Payload); err != nil {
				return err
			}

		case *ast.AddColumnOperation:
			if err := r.writeColumnStatement(node, "ADD COLUMN", op.Column, enums); err != nil {
				return fmt.Errorf("error rendering add column: %w", err)
			}

		case *ast.AddConstraintOperation:
			constraintLine, err := r.renderConstraint(op.Constraint)
			if err != nil {
				return fmt.Errorf("error rendering add constraint: %w", err)
			}
			// Remove the leading spaces from constraint rendering for ALTER
			constraintLine = strings.TrimPrefix(constraintLine, "  ")
			r.writeAlterStatementf(node, "ALTER TABLE %s ADD %s", escapeQualifiedIdentifier(node.Name), constraintLine)

		case *ast.DropConstraintOperation:
			r.writeAlterStatementf(node, "%s", r.dropConstraintSQL(node.Name, op))

		case *ast.DropColumnOperation:
			r.writeAlterStatementf(node, "ALTER TABLE %s DROP COLUMN %s", escapeQualifiedIdentifier(node.Name), escapeIdentifier(op.ColumnName))

		case *ast.ModifyColumnOperation:
			// MariaDB uses MODIFY COLUMN syntax like MySQL
			if err := r.writeColumnStatement(node, "MODIFY COLUMN", op.Column, enums); err != nil {
				return fmt.Errorf("error rendering modify column: %w", err)
			}

		case *ast.SetCommentOperation:
			if err := r.writeSetComment(node, op); err != nil {
				return err
			}

		case *ast.SetTableCollationOperation:
			if err := r.writeTableCollation(node, op); err != nil {
				return err
			}

		case *ast.RenameColumnOperation:
			// MySQL 8.0+ and MariaDB 10.5.2+ both support the canonical
			// `ALTER TABLE x RENAME COLUMN old TO new` form. The runtime
			// version is the caller's concern; older servers will fail at
			// migration apply time rather than at SQL generation time.
			r.writeAlterStatementf(node, "ALTER TABLE %s RENAME COLUMN %s TO %s",
				escapeQualifiedIdentifier(node.Name), escapeIdentifier(op.OldName), escapeIdentifier(op.NewName))
		case *ast.RenameIndexOperation, *ast.AlterIndexVisibilityOperation, *ast.ReplaceIndexOperation, *ast.AddIndexOperation:
			if err := r.writeIndexAlteration(node, op); err != nil {
				return err
			}
		case *ast.RenameTableOperation:
			r.writeAlterStatementf(node, "ALTER TABLE %s RENAME TO %s",
				escapeQualifiedIdentifier(node.Name), escapeQualifiedIdentifier(op.NewName))

		default:
			return fmt.Errorf("%w: %s: this renderer has no ALTER TABLE spelling for %T", ptaherr.ErrUnsupportedFeature, r.dialect, operation)
		}
	}

	r.w.WriteLine("")
	return nil
}

// writeIndexAlteration renders an ALTER TABLE operation on one of the table's
// indexes: a rename, a visibility change in place, or a rebuild that drops the
// index and adds it again in one statement, so the table is never without it
// and an index a foreign key needs does not hit ERROR 1553.
func (r *Renderer) writeIndexAlteration(node *ast.AlterTableNode, operation ast.AlterOperation) error {
	table := escapeQualifiedIdentifier(node.Name)
	switch op := operation.(type) {
	case *ast.RenameIndexOperation:
		r.writeAlterStatementf(node, "ALTER TABLE %s RENAME INDEX %s TO %s",
			table, escapeIdentifier(op.From), escapeIdentifier(op.To))
	case *ast.AlterIndexVisibilityOperation:
		r.writeAlterStatementf(node, "ALTER TABLE %s ALTER INDEX %s %s",
			table, escapeIdentifier(op.IndexName), r.hiddenIndexWord(op.Invisible))
	case *ast.ReplaceIndexOperation:
		if op.Index == nil {
			return fmt.Errorf("replace-index operation on table %s carries no index", node.Name)
		}
		r.recordLostIndexProperties(op.Index)
		definition, err := r.indexDefinition(op.Index, "")
		if err != nil {
			return err
		}
		drops := op.Drops
		if len(drops) == 0 {
			drops = []string{op.Index.Name}
		}
		clauses := make([]string, 0, len(drops)+1)
		for _, drop := range drops {
			clauses = append(clauses, "DROP INDEX "+escapeIdentifier(drop))
		}
		r.writeAlterStatementf(node, "ALTER TABLE %s %s, ADD %s",
			table, strings.Join(clauses, ", "), strings.Join(definition, " "))
	case *ast.AddIndexOperation:
		if op.Index == nil {
			return fmt.Errorf("add-index operation on table %s carries no index", node.Name)
		}
		r.recordLostIndexProperties(op.Index)
		definition, err := r.indexDefinition(op.Index, "")
		if err != nil {
			return err
		}
		r.writeAlterStatementf(node, "ALTER TABLE %s ADD %s", table, strings.Join(definition, " "))
	default:
		return fmt.Errorf("%w: %s: this renderer has no ALTER TABLE spelling for %T", ptaherr.ErrUnsupportedFeature, r.dialect, operation)
	}
	return nil
}

// renderCreateFunction renders a CREATE FUNCTION statement for MySQL/MariaDB.
//
// # One statement, not two
//
// This renders the CREATE alone. A modified function needs a drop in front of
// it, because neither engine offers the replace form Ptah's PostgreSQL renderer
// relies on for the same node -- `CREATE OR REPLACE FUNCTION f() RETURNS
// integer DETERMINISTIC RETURN 2` is Error 1064 on MySQL 26.7.0 -- but the pair
// does not belong in one visitor.
//
// Putting it here puts two statements in one element of
// [renderer.GetOrderedCreateStatements], and that list is not always split
// before it is executed. [planner.GenerateSchemaDiffSQLStatements] runs
// sqlutil.SplitSQLStatements over its output, which is why the planner path
// survives it; the compatibility dev-database path does not. `materializeOnDev`
// passes each element unchanged to ExecuteSQL, and convertMySQLURL does not
// enable go-sql-driver's multiStatements option, so materializing any desired
// schema containing a function fails at the second statement. Measured on
// both engines through dbschema.ConnectToDatabase with the default DSN:
//
//	Error 1064 (42000): ... right syntax to use near
//	'CREATE FUNCTION `p_fn`(a INT) RETURNS int DETERMINISTIC ...' at line 2
//
// The drop is a separate node the planner emits in front of this one; see
// planFunctions in the MySQL-family planner. That keeps the invariant every
// other visitor holds -- one node renders one statement -- rather than making
// one caller compensate for one visitor.
//
// # The characteristic
//
// A characteristic is always emitted. With binary logging on and
// log_bin_trust_function_creators off -- the MySQL 26.7.0 image's own defaults
// -- a function declared without one is refused outright:
//
//	CREATE FUNCTION f() RETURNS integer RETURN 1
//	  -> Error 1418 (HY000): This function has none of DETERMINISTIC, NO SQL,
//	     or READS SQL DATA in its declaration and binary logging is enabled
//
// Which characteristic encodes which volatility, and the measured grid of what
// the server accepts, lives in [mysqlroutine.Characteristic]. It is written
// there rather than here because the reader has to invert it, and the two
// halves drifting apart is what makes a declared STABLE function plan the same
// destructive replacement on every apply.
func (r *Renderer) renderCreateFunction(node *ast.CreateFunctionNode) error {
	// A procedure decides against its own key, and every refusal below still
	// applies to it: the language it runs, the security clause, the
	// characteristic. Only the header and the return type differ
	// (stokaro/ptah#1722).
	if node.IsProcedure() {
		if !r.caps.Has(capability.Procedures) {
			r.notGenerated("CREATE PROCEDURE", node.Name)
			return nil
		}
	} else if !r.caps.Has(capability.Functions) {
		r.notGenerated("CREATE FUNCTION", node.Name)
		return nil
	}
	// A routine body is written in a language, and MySQL and MariaDB run
	// exactly one: SQL. A function declared LANGUAGE plpgsql is PostgreSQL
	// procedural code, and no envelope makes it run here -- the worked example
	// is `RETURNS VOID ... BEGIN PERFORM set_config(...); END;`, where the
	// return type alone is Error 1064 on MySQL 26.7.0 before the body is even
	// reached.
	//
	// It stays a SKIP rather than becoming a refusal, and that was measured
	// rather than assumed. A refusal breaks a workflow that works: applying ONE
	// schema across postgres, mysql and mariadb. Ptah has no way to
	// scope a declared object to a dialect -- `//ptah:schema:function` accepts
	// name, params, returns, language, security, volatility, body and comment,
	// and internal/annotationmeta grants `platform.<dialect>.<key>` overrides to
	// exactly three directives (field, embedded, table), none of which is a
	// function. An unknown attribute is a hard parse error, so `platform=` or
	// `dialect=` cannot even be written. Until a declaration can say "this
	// object is PostgreSQL's", refusing here would leave an operator with a
	// multi-dialect schema no way to express what they already express by
	// declaring a plpgsql function and letting non-PostgreSQL targets pass it
	// by. The only alternative is `exclude` in ptah.yaml, which is an
	// operator-side filter at invocation, not a property of the declaration.
	//
	// Only a declared language lands here. A routine that declares none is in
	// this target's own, SQL, and is generated; the comment names the one word
	// that settles a declaration in the wrong language.
	//
	// The message never blames the engine. `-- CREATE FUNCTION f1 not supported
	// in MySQL` is false, because MySQL hosts functions perfectly well
	// (stokaro/ptah#929); this is about the declaration, and it says so.
	// The predicate is mysqlroutine.RunsLanguage rather than a comparison
	// written here, because the MySQL-family planner has to reach the same
	// answer: it must not plan the DROP half of a replacement whose CREATE half
	// this branch is about to skip.
	if !mysqlroutine.RunsLanguage(node.Language, externalLanguages.Get(r.dialect)) {
		language := strings.ToLower(strings.TrimSpace(node.Language))
		r.w.WriteLinef(
			"-- %s: CREATE FUNCTION %s declares language %s, which this target does not run; skipped.",
			r.dialectUpper, escapeIdentifier(node.Name), language)
		const remedy = `If this body is SQL, declare language="sql" or no language.`
		r.w.WriteLinef("--   %s", remedy)
		r.sink.Record(renderdiag.Omission{Kind: "CREATE FUNCTION", Name: node.Name, Reason: renderdiag.ReasonUnsupported, Commented: true, Remedy: remedy})
		return nil
	}
	// Both refusals happen before anything is written. A value this target
	// cannot represent must not reach the output at all: the planner emits a
	// DROP for a replacement in front of this node, and a CREATE that is
	// refused after that drop has already been rendered would leave a
	// migration whose only effect is to delete the operator's function.
	characteristic, err := mysqlroutine.Characteristics(node.Kind, node.Volatility, node.DataAccess, r.caps)
	if err != nil {
		return &ptaherr.RenderError{
			Dialect: r.dialect,
			Err:     err,
			Message: fmt.Sprintf("function %s: %s", node.Name, err.Error()),
		}
	}
	security, err := mysqlroutine.SecurityClause(node.Security)
	if err != nil {
		return &ptaherr.RenderError{
			Dialect: r.dialect,
			Err:     err,
			Message: fmt.Sprintf("function %s: %s", node.Name, err.Error()),
		}
	}
	if err := checkSQLMode(node.SQLMode); err != nil {
		return &ptaherr.RenderError{
			Dialect: r.dialect,
			Err:     err,
			Message: fmt.Sprintf("function %s: %s", node.Name, err.Error()),
		}
	}
	if !node.IsProcedure() {
		if err := mysqlroutine.ValidateSignature(node.Parameters, node.Returns); err != nil {
			return &ptaherr.RenderError{
				Dialect: r.dialect,
				Err:     err,
				Message: fmt.Sprintf("function %s: %s", node.Name, err.Error()),
			}
		}
	}
	// A server older than the LANGUAGE clause refuses the statement with
	// Error 1064, and on these targets each statement before it has already
	// committed, so the routine is refused here, before any of the plan runs.
	if mysqlroutine.External(node.Language) && !r.caps.Has(capability.ExternalRoutineLanguages) {
		return &ptaherr.CapabilityError{
			Dialect: r.dialect,
			Feature: string(capability.ExternalRoutineLanguages),
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("%s %s declares language %s, which the target server does not store: "+
				"MySQL stores a routine in a language other than SQL from 8.2",
				routineStatement(node), escapeIdentifier(node.Name), strings.ToLower(strings.TrimSpace(node.Language))),
		}
	}

	if node.AlterCharacteristics {
		return r.renderAlterRoutine(node, security)
	}

	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.warnLostDataAccess(node, "created")

	// A procedure has no RETURNS clause. `CREATE PROCEDURE p(...) RETURNS int`
	// is a syntax error on MySQL 26.7, and the catalog agrees: a procedure's
	// DTD_IDENTIFIER is NULL where a function's carries the type.
	header := fmt.Sprintf("CREATE FUNCTION %s(%s) RETURNS %s",
		escapeQualifiedIdentifier(node.Name), strings.TrimSpace(node.Parameters), strings.TrimSpace(node.Returns))
	if node.IsProcedure() {
		header = fmt.Sprintf("CREATE PROCEDURE %s(%s)",
			escapeQualifiedIdentifier(node.Name), strings.TrimSpace(node.Parameters))
	}
	parts := []string{header, characteristic}
	if security != "" {
		parts = append(parts, security)
	}
	// The routine's own comment is a characteristic, and the server keeps it
	// with the routine: a routine created again without the clause loses it.
	if description := strings.TrimSpace(node.Description); description != "" {
		parts = append(parts, "COMMENT "+r.escapeValue(description))
	}
	if mysqlroutine.External(node.Language) {
		// The source of a routine in another language is a string the server
		// keeps as written. It is written as a string literal rather than in
		// the dollar quotes SHOW CREATE prints, because MySQL reads a dollar
		// sign as a name character everywhere else, and so does every script
		// splitter that reads this statement: a `;` in the source would end
		// it there. MySQL 26.10.0 stores the literal's value as the source.
		parts = append(parts,
			"LANGUAGE "+strings.ToUpper(strings.TrimSpace(node.Language)),
			"AS "+r.escapeValue(node.Body)+";")
	} else {
		parts = append(parts, terminateStatement(node.Body))
	}
	r.underSQLMode(node.SQLMode, func() { r.w.WriteLinef("%s", strings.Join(parts, " ")) })
	return nil
}

// renderAlterRoutine writes the ALTER FUNCTION or ALTER PROCEDURE that sets
// node's characteristics on the routine the server holds: its data access
// ([mysqlroutine.AlteredDataAccess]), the security clause, and its COMMENT,
// written even when empty so a comment the declaration drops is cleared.
//
// The ALTER keeps the routine's definer, the grants on it and the sql_mode it
// was created under, measured on MySQL 26.10 and MariaDB 12.3, so it is not
// written between the statements that set a mode.
func (r *Renderer) renderAlterRoutine(node *ast.CreateFunctionNode, security string) error {
	access, err := mysqlroutine.AlteredDataAccess(node.Kind, node.Volatility, node.DataAccess, r.caps)
	if err != nil {
		return &ptaherr.RenderError{
			Dialect: r.dialect,
			Err:     err,
			Message: fmt.Sprintf("function %s: %s", node.Name, err.Error()),
		}
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.warnLostDataAccess(node, "altered")
	statement := "ALTER FUNCTION "
	if node.IsProcedure() {
		statement = "ALTER PROCEDURE "
	}
	parts := []string{statement + escapeQualifiedIdentifier(node.Name), access}
	if security != "" {
		parts = append(parts, security)
	}
	parts = append(parts, "COMMENT "+r.escapeValue(strings.TrimSpace(node.Description)))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// warnLostDataAccess writes a warning before a function whose data access
// the statement cannot keep on this target, and records the loss. With binary
// logging on and log_bin_trust_function_creators off, CREATE FUNCTION and
// ALTER FUNCTION refuse NOT DETERMINISTIC CONTAINS SQL and NOT DETERMINISTIC
// MODIFIES SQL DATA with Error 1418, so on a target not known to accept them
// the function is written READS SQL DATA ([mysqlroutine.WrittenDataAccess]).
// A plan that dropped the function to create it again would otherwise lose
// it, so the loss is the smaller one, and it is said where the statement is.
// verb is what the statement does to the function, created or altered.
func (r *Renderer) warnLostDataAccess(node *ast.CreateFunctionNode, verb string) {
	_, lost := mysqlroutine.WrittenDataAccess(node.Kind, node.Volatility, node.DataAccess, r.caps)
	if lost == "" {
		return
	}
	r.w.WriteLinef("%s", sqlutil.LineComment(fmt.Sprintf("WARNING: function %s is %s READS SQL DATA, "+
		"not NOT DETERMINISTIC %s: CREATE FUNCTION and ALTER FUNCTION refuse that data access with Error 1418 "+
		"unless log_bin is off or log_bin_trust_function_creators is on, and this target is not known to allow it.",
		escapeQualifiedIdentifier(node.Name), verb, lost)))
	omission := renderdiag.PropertyOmission("function", node.Name, "data access", "NOT DETERMINISTIC "+lost)
	omission.Remedy = "apply to a server with log_bin off or log_bin_trust_function_creators on, " +
		"or declare the function IMMUTABLE"
	omission.Commented = true
	r.sink.Record(omission)
}

// routineStatement is the statement that creates node, CREATE FUNCTION or
// CREATE PROCEDURE.
func routineStatement(node *ast.CreateFunctionNode) string {
	if node.IsProcedure() {
		return "CREATE PROCEDURE"
	}
	return "CREATE FUNCTION"
}

// externalLanguages is each dialect's routine languages other than SQL, the
// ExternalLanguages of its [descriptor.RoutineGrammar].
var externalLanguages = descriptortable.New(func(described descriptor.Dialect) []string {
	return described.Grammar.Routines.ExternalLanguages
})

// renderCreatePolicy renders CREATE POLICY statements for MySQL-like databases (no-op)
func (r *Renderer) renderCreatePolicy(node *ast.CreatePolicyNode) error {
	// MySQL-like databases don't support Row-Level Security policies
	// Add a comment to indicate this feature is not supported
	if node.Comment != "" {
		r.w.WriteLinef("-- CREATE POLICY %s not supported in %s: %s", node.Name, r.dialect, node.Comment)
	} else {
		r.w.WriteLinef("-- CREATE POLICY %s not supported in %s", node.Name, r.dialect)
	}
	return nil
}

// renderAlterTableEnableRLS renders ALTER TABLE ENABLE RLS statements for MySQL-like databases (no-op)
func (r *Renderer) renderAlterTableEnableRLS(node *ast.AlterTableEnableRLSNode) error {
	// MySQL-like databases don't support Row-Level Security
	// Add a comment to indicate this feature is not supported
	if node.Comment != "" {
		r.w.WriteLinef("-- ALTER TABLE %s ENABLE ROW LEVEL SECURITY not supported in %s: %s", node.Table, r.dialect, node.Comment)
	} else {
		r.w.WriteLinef("-- ALTER TABLE %s ENABLE ROW LEVEL SECURITY not supported in %s", node.Table, r.dialect)
	}
	return nil
}

// renderDropFunction renders a DROP FUNCTION statement for MySQL/MariaDB.
//
// A target whose capability set declines Functions still only gets the named
// skip, and it gets it on this half too: its CREATE counterpart answers the
// same way, and an error on only the DOWN half would abort a rollback script
// whose UP half rendered happily.
//
// CASCADE is dropped rather than rendered. Neither engine has it on DROP
// FUNCTION, and a routine has no dependent objects to cascade to in their
// model, so silently omitting it changes nothing the operator asked for.
func (r *Renderer) renderDropFunction(node *ast.DropFunctionNode) error {
	if node.IsProcedure() {
		if !r.caps.Has(capability.Procedures) {
			r.notGenerated("DROP PROCEDURE", node.Name)
			return nil
		}
	} else if !r.caps.Has(capability.Functions) {
		r.notGenerated("DROP FUNCTION", node.Name)
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The verb has to match the object: DROP FUNCTION aimed at a procedure is
	// refused by name on both engines.
	parts := []string{"DROP FUNCTION"}
	if node.IsProcedure() {
		parts = []string{"DROP PROCEDURE"}
	}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeQualifiedIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateSequence renders CREATE SEQUENCE where the target has one, and
// names the omission where it does not.
//
// The two engines this renderer serves differ here, which is why the decision is
// a capability rather than a dialect string. MySQL has no SEQUENCE object at
// all -- `CREATE SEQUENCE s` on 26.7 is a syntax error at "SEQUENCE" -- while
// MariaDB has had one since 10.3 and takes the whole statement, measured on
// 12.3.
//
// MariaDB's grammar is not PostgreSQL's, and one clause separates them: the
// negative cycle option is NOCYCLE, one word. `NO CYCLE` is
// ERROR 1064 near 'CYCLE', so a shared renderer emitting the PostgreSQL
// spelling would produce a statement this engine rejects (stokaro/ptah#1759).
//
// OWNED BY has no MariaDB form and is dropped rather than rendered: it is a
// PostgreSQL association between a sequence and the column that consumes it,
// and there is nothing here for it to mean.
//
// The skip comment exists because a sequence dropped by the converter before
// any renderer runs leaves `--dialect mariadb` omitting it with no statement
// and no diagnostic (stokaro/ptah#931 item 8).
func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	if !r.caps.Has(capability.Sequences) {
		r.sequenceNotSupported("CREATE SEQUENCE", node.Name, node.Comment)
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}

	parts := []string{"CREATE SEQUENCE"}
	if node.IfNotExists {
		parts = append(parts, "IF NOT EXISTS")
	}
	parts = append(parts, r.sequenceIdentifier(node.Name, node.Schema))

	var cycle *bool
	if node.Cycle {
		cycle = &node.Cycle
	}
	parts = append(parts, mariaDBSequenceOptions(
		node.AsType, node.Start, node.Increment, node.MinValue, node.MaxValue, node.Cache, cycle)...)

	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderAlterSequence renders ALTER SEQUENCE where the target has one.
//
// MariaDB takes the same option clauses the CREATE takes, so the difference
// between the two statements is the verb and the guard, not the options.
func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	if !r.caps.Has(capability.Sequences) {
		r.sequenceNotSupported("ALTER SEQUENCE", node.Name, node.Comment)
		return nil
	}
	options := mariaDBSequenceOptions(
		node.AsType, node.Start, node.Increment, node.MinValue, node.MaxValue, node.Cache, node.Cycle)
	if len(options) == 0 {
		// An ALTER naming nothing is not a statement; emitting `ALTER SEQUENCE s;`
		// would be a syntax error where the plan meant to do nothing.
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("ALTER SEQUENCE %s %s;",
		r.sequenceIdentifier(node.Name, node.Schema), strings.Join(options, " "))
	return nil
}

// renderDropSequence renders DROP SEQUENCE where the target has one.
func (r *Renderer) renderDropSequence(node *ast.DropSequenceNode) error {
	if !r.caps.Has(capability.Sequences) {
		r.sequenceNotSupported("DROP SEQUENCE", node.Name, node.Comment)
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
	// CASCADE is deliberately not rendered: MariaDB has no such clause, and a
	// drop that silently ignored the caller's CASCADE would be a promise the
	// engine never made.
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// sequenceNotSupported names a sequence statement this target does not host.
func (r *Renderer) sequenceNotSupported(statement, name, comment string) {
	if comment != "" {
		r.w.WriteLinef("-- %s %s not supported in %s: %s", statement, name, r.dialect, comment)
	} else {
		r.w.WriteLinef("-- %s %s not supported in %s", statement, name, r.dialect)
	}
	r.sink.Record(renderdiag.Omission{
		Reason:    renderdiag.ReasonUnsupported,
		Commented: true,
		Kind:      sequenceKind,
		Name:      name,
	})
}

// sequenceKind is the object kind a skipped sequence statement is recorded as.
// The statement spelling varies (CREATE, ALTER, DROP); the object does not.
const sequenceKind = "sequence"

// sequenceIdentifier qualifies a sequence name with its declared schema when the
// name does not already carry one.
func (r *Renderer) sequenceIdentifier(name, schema string) string {
	if schema == "" || strings.Contains(name, ".") {
		return escapeQualifiedIdentifier(name)
	}
	return escapeQualifiedIdentifier(schema) + "." + escapeQualifiedIdentifier(name)
}

// mariaDBSequenceOptions renders the option clauses in the order MariaDB's own
// SHOW CREATE SEQUENCE reports them, so a rendered statement and the engine's
// echo of it read the same way.
func mariaDBSequenceOptions(
	asType string,
	start, increment, minValue, maxValue, cache *int64,
	cycle *bool,
) []string {
	var parts []string
	if asType != "" {
		parts = append(parts, "AS "+asType)
	}
	if start != nil {
		parts = append(parts, fmt.Sprintf("START WITH %d", *start))
	}
	if minValue != nil {
		parts = append(parts, fmt.Sprintf("MINVALUE %d", *minValue))
	}
	if maxValue != nil {
		parts = append(parts, fmt.Sprintf("MAXVALUE %d", *maxValue))
	}
	if increment != nil {
		parts = append(parts, fmt.Sprintf("INCREMENT BY %d", *increment))
	}
	if cache != nil {
		parts = append(parts, fmt.Sprintf("CACHE %d", *cache))
	}
	if cycle != nil {
		// NOCYCLE, one word. `NO CYCLE` is ERROR 1064 on MariaDB 12.3.
		if *cycle {
			parts = append(parts, "CYCLE")
		} else {
			parts = append(parts, "NOCYCLE")
		}
	}
	return parts
}

// renderDropPolicy names the policy drop Ptah does not generate for this target,
// matching renderCreatePolicy above rather than aborting the DOWN half alone.
func (r *Renderer) renderDropPolicy(node *ast.DropPolicyNode) error {
	r.notGenerated("DROP POLICY", node.Name)
	return nil
}

// renderAlterTableDisableRLS names the row-level security change Ptah does not
// generate for this target, matching renderAlterTableEnableRLS above.
func (r *Renderer) renderAlterTableDisableRLS(node *ast.AlterTableDisableRLSNode) error {
	r.notGenerated("DISABLE ROW LEVEL SECURITY on", node.Table)
	return nil
}

// renderAlterTableForceRLS names the FORCE change Ptah does not generate for
// this target, matching the two above.
func (r *Renderer) renderAlterTableForceRLS(node *ast.AlterTableForceRLSNode) error {
	r.notGenerated("FORCE ROW LEVEL SECURITY on", node.Table)
	return nil
}

// notGenerated records that Ptah does not generate the named operation for
// this MySQL-family target, in the same sentence the SQL Server renderer uses.
//
// The sentence names the generator rather than the engine: some operations
// routed here have an engine-specific equivalent that Ptah does not model.
// Roles are deliberately not handled by this helper. A declared role is
// first-class state, and Ptah has no MySQL-family role reader or convergent
// planner, so its visitors fail closed instead of reporting comment-only
// success.
func (r *Renderer) notGenerated(kind, name string) {
	if name == "" {
		r.w.WriteLinef("-- %s: %s is not generated for this target; skipped.", r.dialectUpper, kind)
		r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: kind})
		return
	}
	r.w.WriteLinef("-- %s: %s %s is not generated for this target; skipped.", r.dialectUpper, kind, name)
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: kind, Name: name})
}

// renderRawSQL renders a literal SQL fragment verbatim. Dialect-specific
// routine nodes use this path to preserve executable routine bodies while
// keeping parser metadata available to callers.
func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	sql := strings.TrimSpace(node.SQL)
	if !strings.HasSuffix(sql, ";") {
		sql += ";"
	}
	r.w.WriteLine(sql)
	return nil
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
	r.notGenerated("COMMENT ON "+string(node.Object), node.Name)
	return nil
}

// notEnforcedClauses is the clause that follows a CHECK, keyed by whether it is
// NOT ENFORCED: kept by the server and not checked.
var notEnforcedClauses = map[bool]string{true: " NOT ENFORCED", false: ""}

// writePrimaryKeyReplacement keeps the key present throughout a paired drop
// and add. Splitting these operations makes AUTO_INCREMENT and incoming
// foreign keys reject the first statement before the replacement can run.
func (r *Renderer) writePrimaryKeyReplacement(node *ast.AlterTableNode) (bool, error) {
	if len(node.Operations) != 2 {
		return false, nil
	}
	drop, ok := node.Operations[0].(*ast.DropConstraintOperation)
	if !ok || !drop.PrimaryKey {
		return false, nil
	}
	add, ok := node.Operations[1].(*ast.AddConstraintOperation)
	if !ok || add.Constraint == nil || add.Constraint.Type != ast.PrimaryKeyConstraint {
		return false, nil
	}
	definition, err := r.renderConstraint(add.Constraint)
	if err != nil {
		return true, err
	}
	r.writeAlterStatementf(node, "%s, ADD %s", r.dropConstraintSQL(node.Name, drop), strings.TrimSpace(definition))
	r.w.WriteLine("")
	return true, nil
}
