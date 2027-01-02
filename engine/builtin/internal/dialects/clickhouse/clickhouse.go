// Package clickhouse provides a ClickHouse-specific SQL renderer.
//
// ClickHouse differs from the other dialects supported by Ptah in several
// fundamental ways:
//
//   - Tables require an explicit engine. The MergeTree family additionally
//     requires an ORDER BY clause (or, equivalently, a PRIMARY KEY).
//   - Foreign keys are never enforced, so a schema that declares one is
//     refused before it renders.
//   - There is no auto-increment / SERIAL.
//   - Secondary indexes are data-skipping (ADD INDEX … TYPE … GRANULARITY n).
//   - Triggers, sequences, standalone types and routines other than a lambda
//     have no form here. The renderer writes a -- CLICKHOUSE: ... is not
//     supported comment in their place and reports each as an omission.
//   - A shared row-level security node is refused. ClickHouse has row policies
//     of its own, which the ClickHouse owner declares and renders.
//   - Roles and grants exist with a syntax of their own, so rbac.go renders
//     them and refuses only what the server cannot represent.
//   - Materialized views exist and store their result, but they are dropped
//     with DROP VIEW and they have no REFRESH statement, so the three
//     materialized-view visitors do not share one spelling.
//
// Engine, ORDER BY, PARTITION BY, PRIMARY KEY, SAMPLE BY, SETTINGS and TTL
// come from an owned chschema.DesiredTable facet or the table's
// platform.clickhouse.<key> annotation overrides. The latter arrive as uppercase
// CreateTableNode.Options keys. A statement cannot use both representations.
package clickhouse

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/ddlparts"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chindexkey"
	"ptah.run/internal/chkey"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/chtype"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/sqlident"
)

// DialectName is the canonical dialect identifier for ClickHouse.
const DialectName = "clickhouse"

// Renderer renders an AST node tree to ClickHouse SQL.
type Renderer struct {
	w    *bufwriter.Writer
	caps capability.Capabilities

	// forceNotNullSet, when non-nil, lists the set of column names that must
	// not be wrapped in Nullable(...) regardless of their declared nullability.
	// It is set by renderCreateTable for the duration of a single table
	// rendering and cleared on return; it captures the columns the MergeTree
	// sorting key or PRIMARY KEY holds as an element of their own, which
	// ClickHouse rejects when wrapped in Nullable(...) ([chkey.KeyNotNullColumns]).
	forceNotNullSet map[string]bool
	// nullReachedSet lists, for the same table, the columns whose NULL would
	// reach a key element through an expression ([chkey.NullableReadColumns]),
	// which must not be Nullable either.
	nullReachedSet map[string]bool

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

// New constructs a ClickHouse renderer with an empty output buffer.
func New() *Renderer {
	return NewWithCapabilities(capability.ClickHouse24())
}

// NewWithCapabilities constructs a ClickHouse renderer for a concrete server
// capability set. The set is cloned so later caller mutations cannot change
// rendering behavior.
func NewWithCapabilities(caps capability.Capabilities) *Renderer {
	return &Renderer{w: &bufwriter.Writer{}, caps: caps}
}

func (r *Renderer) capabilities() capability.Capabilities {
	return r.caps
}

// Dialect returns the dialect identifier.
func (r *Renderer) Dialect() string { return DialectName }

// GetDialect is an alias for Dialect.
func (r *Renderer) GetDialect() string { return r.Dialect() }

// Reset clears the output buffer.
func (r *Renderer) Reset() { r.w.Reset() }

// Output returns the accumulated SQL.
func (r *Renderer) Output() string { return r.w.Output() }

// GetOutput is an alias for Output.
func (r *Renderer) GetOutput() string { return r.Output() }

// Render renders a single AST node into a fresh buffer and returns it.
func (r *Renderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := node.Accept(r); err != nil {
		r.Reset()
		return "", err
	}
	return r.Output(), nil
}

// notSupported writes a CLICKHOUSE-prefixed comment line explaining why a
// PostgreSQL/MySQL-shaped node is being dropped from the migration.
func (r *Renderer) notSupported(feature, name string) {
	if name == "" {
		r.w.WriteLinef("-- CLICKHOUSE: %s is not supported", feature)
		r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: feature})
		return
	}
	r.w.WriteLinef("-- CLICKHOUSE: %s %q is not supported", feature, name)
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Commented: true, Kind: feature, Name: name})
}

// renderCreateSchema renders schema creation as ClickHouse database creation.
func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	// Only the MySQL family has a schema-level character set and collation, so
	// a declared one reaches the output nowhere here.
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CharsetProperty, node.Charset)
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CollateProperty, node.Collate)
	return r.renderCreateDatabase(&ast.CreateDatabaseNode{Name: node.Name, IfNotExists: node.IfNotExists, Engine: node.Engine, Comment: node.Comment})
}

// renderCreateDatabase writes CREATE DATABASE with the engine and the comment
// declared for it. Without an engine the server takes its default, Atomic.
func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	guard, clauses := "", ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}
	if node.Engine != "" {
		clauses = " ENGINE = " + node.Engine
	}
	if node.Comment != "" {
		clauses += " COMMENT " + chcolumn.StringLiteral(node.Comment)
	}
	r.w.WriteLinef("CREATE DATABASE%s %s%s;", guard, quoteName(node.Name), clauses)
	return nil
}

// defaultClause is the DEFAULT clause of a column that declares a default, or
// empty. A computed column has none: MATERIALIZED or ALIAS stands where DEFAULT
// would, and ClickHouse refuses a column that carries both.
func defaultClause(col *ast.ColumnNode) string {
	if keyword, expression := chcolumn.Value(col); keyword == "DEFAULT" {
		return keyword + " " + expression
	}
	return ""
}

// renderColumn renders a single column definition for use inside a
// CREATE TABLE column list. If the column appears in the active table's sort
// key / PRIMARY KEY (via r.forceNotNullSet) AND the user declared it
// nullable, or its type is Nullable(T) or LowCardinality(Nullable(T)), an
// error is returned — ClickHouse rejects Nullable(T) sort-key columns and
// silently stripping Nullable would be a data-shape change.
//
// When the type mapping carries an advisory notice (e.g. JSON→String),
// renderColumn emits a leading `-- CLICKHOUSE: ...` line BEFORE returning the
// column DDL so users see why a column was rewritten.
func (r *Renderer) renderColumn(col *ast.ColumnNode) (string, error) {
	if !chcolumn.KnownKind(col.GeneratedKind) {
		return "", unknownKind(col)
	}
	forceNotNull := r.forceNotNullSet[col.Name]
	if forceNotNull && col.Nullable && !col.Primary {
		return "", fmt.Errorf("clickhouse: column %q is part of the sorting/primary key and must be NOT NULL (add not_null=\"true\" or remove it from order_by/primary_key)", col.Name)
	}

	typeOf := chcolumn.Type
	if forceNotNull {
		typeOf = chcolumn.KeyType
	}
	mapping, err := typeOf(col)
	if err != nil {
		return "", err
	}
	if forceNotNull && chtype.AdmitsNull(mapping.Type) {
		return "", fmt.Errorf("clickhouse: column %q is part of the sorting/primary key and its type %s holds NULL, which ClickHouse refuses in a key element unless the table sets allow_nullable_key = 1", col.Name, mapping.Type)
	}
	if !forceNotNull && r.nullReachedSet[col.Name] && (chcolumn.Nullable(col) || chtype.AdmitsNull(mapping.Type)) {
		return "", fmt.Errorf("clickhouse: column %q is Nullable and the sorting/primary key reads it where its NULL reaches a key element, which ClickHouse refuses "+
			"unless the table sets allow_nullable_key = 1; read it through ifNull, coalesce, isNull or assumeNotNull, or declare it NOT NULL", col.Name)
	}
	if mapping.Notice != "" {
		r.w.WriteLinef("-- CLICKHOUSE: column %q %s", col.Name, mapping.Notice)
	}
	keyword, expression := chcolumn.Value(col)
	subject := fmt.Sprintf("the %s expression of column %q", keyword, col.Name)
	if err := chkey.RefuseQuotedNot(r.caps, subject, expression); err != nil {
		return "", err
	}
	if err := chkey.RefuseNullSafeComparison(r.caps, subject, expression); err != nil {
		return "", err
	}
	storage, err := columnStorage(r.caps, col)
	if err != nil {
		return "", err
	}
	return "  " + chcolumn.Definition(col.Name, mapping.Type, keyword, expression, col.Comment) + storage, nil
}

// refuseKeyTTL refuses a column TTL on a column a key of the table reads;
// [chschema.RefuseKeyTTL] says why.
func refuseKeyTTL(node *ast.CreateTableNode, names []string, spec tableEngineSpec) error {
	var withTTL []string
	for _, column := range node.Columns {
		storage, err := chschema.Column(column.Facets)
		if err != nil {
			return fmt.Errorf("clickhouse: column %q: %w", column.Name, err)
		}
		if storage.TTL != "" {
			withTTL = append(withTTL, column.Name)
		}
	}
	return chschema.RefuseKeyTTL(withTTL, names, spec.orderBy, spec.primaryKey, spec.partitionBy)
}

// columnStorage is the CODEC and TTL clauses a column declares, as
// [chcolumn.StorageClauses] writes them.
func columnStorage(caps capability.Capabilities, col *ast.ColumnNode) (string, error) {
	storage, err := chschema.Column(col.Facets)
	if err != nil {
		return "", fmt.Errorf("clickhouse: column %q: %w", col.Name, err)
	}
	if err := chkey.RefuseNullSafeComparison(caps, fmt.Sprintf("the TTL of column %q", col.Name), storage.TTL); err != nil {
		return "", err
	}
	return chcolumn.StorageClauses(storage.Codec, storage.TTL), nil
}

// unknownKind refuses a generated kind ClickHouse has no clause for, such as
// SQL Server's PERSISTED. Written as MATERIALIZED, the column would compare as
// the declared kind against the MATERIALIZED one the server reports, and plan
// a change on every run.
func unknownKind(col *ast.ColumnNode) error {
	return &ptaherr.CapabilityError{
		Dialect: platform.ClickHouse,
		Feature: "generated column kind",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("column %s is generated as %s: ClickHouse takes MATERIALIZED, ALIAS or EPHEMERAL, "+
			"and reads STORED as MATERIALIZED and VIRTUAL as ALIAS", col.Name, col.GeneratedKind),
	}
}

// tableEngineSpec captures the parsed engine + family modifiers for a CH
// CREATE TABLE statement.
type tableEngineSpec struct {
	engine      string // e.g. "MergeTree", "ReplacingMergeTree(ver)"
	orderBy     string // raw ORDER BY expression, parenthesised if needed
	partitionBy string
	primaryKey  string
	sampleBy    string
	settings    string
	ttl         string
}

// isMergeTreeFamily reports whether the engine requires ORDER BY/PRIMARY KEY.
func (s tableEngineSpec) isMergeTreeFamily() bool {
	return chresolve.IsMergeTree(s.engine)
}

// mysqlFamilyOnlyEngines holds storage engine names that belong to the MySQL
// and MariaDB families and name no ClickHouse table engine.
//
// A table's engine reaches this renderer through the same ENGINE option key the
// MySQL family fills, so `engine="InnoDB"` on a struct, and `ENGINE=InnoDB` in
// a SQL source, arrive here indistinguishable from a value authored for this
// target. Rendering one produces syntactically valid ClickHouse that the server
// refuses with `Code: 56 ... Unknown table engine`, and because the whole
// CREATE TABLE is lost the author gets no table rather than a weaker one
// (stokaro/ptah#3002).
//
// A name check answers this only because this direction of the question is
// closed. ClickHouse's engine set is open-ended and grows with every release,
// so "is this a ClickHouse engine" cannot be decided here without a server; the
// MySQL and MariaDB storage-engine sets are fixed, and no name on this list
// will become a ClickHouse engine later. Refusing only these can therefore
// never refuse a valid ClickHouse engine, including one a future release adds
// -- which is the property that makes the list safe to pin.
//
// Measured against ClickHouse 25.8.33.6 on 2026-09-08: of the MySQL and MariaDB
// engine names, system.table_engines reports Memory, Merge and S3. Those three
// are deliberately absent below, because they are real ClickHouse engines and
// rendering them is correct.
// TestRenderSQL_KeepsTheEnginesClickHouseAlsoHas_HappyPath pins that absence
// by rendering each of them.
var mysqlFamilyOnlyEngines = map[string]bool{
	"aria":               true,
	"archive":            true,
	"blackhole":          true,
	"columnstore":        true,
	"connect":            true,
	"csv":                true,
	"example":            true,
	"federated":          true,
	"federatedx":         true,
	"innodb":             true,
	"mroonga":            true,
	"mrg_myisam":         true,
	"myisam":             true,
	"myrocks":            true,
	"ndb":                true,
	"ndbcluster":         true,
	"oqgraph":            true,
	"performance_schema": true,
	"sequence":           true,
	"sphinxse":           true,
	"spider":             true,
	"tokudb":             true,
}

// refuseMySQLFamilyEngine refuses a table whose engine names a MySQL-family
// storage engine, instead of rendering DDL this server cannot execute.
//
// The refusal names both routes to a working declaration, because which one an
// author has depends on where the schema came from: a Go struct sets
// platform.clickhouse.engine, and a SQL source writes the ClickHouse engine
// directly. Saying only one of them sends half the readers looking for a
// spelling their source has no room for.
//
// owner names the table or materialized view, such as `table "events"`.
func refuseMySQLFamilyEngine(owner, engine string) error {
	base, _, _ := strings.Cut(strings.TrimSpace(engine), "(")
	if !mysqlFamilyOnlyEngines[strings.ToLower(strings.TrimSpace(base))] {
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.ClickHouse,
		Feature: "table engines",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s declares engine %q, which names a MySQL-family storage engine and no"+
				" ClickHouse engine, so the server would refuse the statement and create nothing"+
				" — set platform.clickhouse.engine (or the ENGINE clause of a SQL source) to a"+
				" ClickHouse engine such as MergeTree, or drop the engine to take the MergeTree"+
				" default", owner, strings.TrimSpace(engine)),
	}
}

// resolveTableEngineSpec extracts the engine + modifier set for a table.
// Annotation overrides live in node.Options under uppercased keys; the
// table's own Engine string is used as a fallback (it's the documented
// `platform.mysql.engine=` channel and is mirrored on the AST node).
// tableEngineOptionKeys are the option keys resolveTableEngineSpec reads.
//
// It has to name every key that function consumes: a key missing here is
// reported as a loss it did not suffer, and a key present here that the
// function stopped reading is a loss nothing reports (stokaro/ptah#2976).
// TestRenderCreateTable_RendersEveryTableOptionItKeeps drives each one through
// the renderer rather than trusting the list.
var tableEngineOptionKeys = chresolve.StorageOptionKeys()

func resolveTableEngineSpec(node *ast.CreateTableNode) tableEngineSpec {
	spec := tableEngineSpec{engine: "MergeTree"}

	if engineOpt, ok := node.Options["ENGINE"]; ok && strings.TrimSpace(engineOpt) != "" {
		spec.engine = strings.TrimSpace(engineOpt)
	}
	if v, ok := node.Options["ORDER_BY"]; ok && strings.TrimSpace(v) != "" {
		spec.orderBy = strings.TrimSpace(v)
	}
	if v, ok := node.Options["PARTITION_BY"]; ok && strings.TrimSpace(v) != "" {
		spec.partitionBy = strings.TrimSpace(v)
	}
	if v, ok := node.Options["PRIMARY_KEY"]; ok && strings.TrimSpace(v) != "" {
		spec.primaryKey = strings.TrimSpace(v)
	}
	if v, ok := node.Options["SAMPLE_BY"]; ok && strings.TrimSpace(v) != "" {
		spec.sampleBy = strings.TrimSpace(v)
	}
	if v, ok := node.Options["SETTINGS"]; ok && strings.TrimSpace(v) != "" {
		spec.settings = strings.TrimSpace(v)
	}
	if v, ok := node.Options["TTL"]; ok && strings.TrimSpace(v) != "" {
		spec.ttl = strings.TrimSpace(v)
	}

	return spec
}

// tablePrimaryKeyColumns returns the columns that carry a column-level PRIMARY
// KEY, in the order they were declared, or the columns of a table-level PRIMARY
// KEY when no column carries one. This is the fallback ORDER BY for MergeTree
// tables whose annotation didn't specify one explicitly.
func tablePrimaryKeyColumns(node *ast.CreateTableNode) []string {
	var cols []string
	for _, col := range node.Columns {
		if col.Primary {
			cols = append(cols, col.Name)
		}
	}
	if len(cols) > 0 {
		return cols
	}
	// Also look at table-level PrimaryKey constraints.
	for _, c := range node.Constraints {
		if c.Type == ast.PrimaryKeyConstraint && len(c.Columns) > 0 {
			return c.Columns
		}
	}
	return nil
}

// parenList wraps a comma-separated expression in parentheses unless it
// already starts with one.
func parenList(expr string) string {
	expr = strings.TrimSpace(expr)
	if strings.HasPrefix(expr, "(") {
		return expr
	}
	return "(" + expr + ")"
}

// splitColumns parses a comma-separated column/expression list into
// individual trimmed entries. It is paren-aware: commas inside parentheses
// (e.g. `tuple(a, b)`, `intDiv(ts, 86400)`, `toYYYYMM(created_at)`) do NOT
// split the list. A single layer of outer parentheses wrapping the whole
// expression is stripped before splitting, so `(a, b, c)` parses identically
// to `a, b, c`, and so does `tuple(a, b, c)`, which is how the server stores a
// sorting key that gives a direction: `(id, d DESC)` as `tuple(id, d DESC)`.
//
// This is sufficient for ClickHouse ORDER BY / PRIMARY KEY expression lists,
// which are comma-separated function calls and identifiers, not arbitrary
// SQL.
func splitColumns(expr string) []string {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil
	}
	expr, _ = chkey.Ungroup(expr)

	var (
		out   []string
		depth int
		start int
	)
	for i, r := range unquotedRunes(expr) {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				if s := strings.TrimSpace(expr[start:i]); s != "" {
					out = append(out, s)
				}
				start = i + 1
			}
		}
	}
	if tail := strings.TrimSpace(expr[start:]); tail != "" {
		out = append(out, tail)
	}
	return out
}

// unquotedRunes returns expr with every byte inside a quoted name or a string
// literal replaced by a space, so a parenthesis or a comma a name holds, as in
// `a,b`, splits nothing. The result has the length of expr, so an index into
// it is an index into expr. A backslash escapes the byte after it and a
// doubled quote stands for the quote, as ClickHouse reads them.
func unquotedRunes(expr string) string {
	masked := []byte(expr)
	for i := 0; i < len(masked); i++ {
		if quote := masked[i]; quote == '`' || quote == '"' || quote == '\'' {
			i = maskQuoted(masked, i+1, quote)
		}
	}
	return string(masked)
}

// maskQuoted blanks the body of the quoted text that starts at masked[from]
// and returns the index of its closing quote, or the end of masked when the
// text is not closed.
func maskQuoted(masked []byte, from int, quote byte) int {
	for i := from; i < len(masked); i++ {
		switch {
		case masked[i] == '\\' && i+1 < len(masked), masked[i] == quote && i+1 < len(masked) && masked[i+1] == quote:
			masked[i], masked[i+1] = ' ', ' '
			i++
		case masked[i] == quote:
			return i
		default:
			masked[i] = ' '
		}
	}
	return len(masked)
}

// renderCreateTable renders a CREATE TABLE statement for ClickHouse.
//
// MergeTree-family engines require an ORDER BY; if the annotation does not
// supply one we fall back to the table's primary key columns and otherwise
// return an error. PRIMARY KEY must be a prefix of ORDER BY.
//
// Columns ORDER BY or PRIMARY KEY holds as an element of their own must be
// NOT NULL, unless the table turns allow_nullable_key on: ClickHouse rejects a
// Nullable(T) key element. The set is computed up front and threaded through
// r.forceNotNullSet so the per-column renderer can return a precise error
// rather than silently stripping Nullable. A column whose NULL an expression
// passes on to a key element is refused the same way through
// r.nullReachedSet, and a key that introduces NULL itself, through nullIf or
// a cast to Nullable ([chkey.NullSources]), is refused for the whole table.
func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	// Every option outside the engine spec is dropped. It was dropped before
	// this line too; what is new is that the loss is reported.
	r.sink.RecordDroppedTableOptions(node.Name, node.Options, tableEngineOptionKeys...)
	// ClickHouse generates no key values, so every identity clause is lost.
	for _, column := range node.Columns {
		r.recordColumnOmissions(node.Name, column)
	}
	guard := ""
	if node.IfNotExists {
		guard = " IF NOT EXISTS"
	}

	if node.StructureFrom != "" {
		return r.renderTableCopy(node, guard)
	}
	if len(node.Columns) == 0 && len(node.Constraints) == 0 && node.SelectBody != "" {
		spec, err := r.resolveAndValidateTableEngine(node)
		if err != nil {
			return err
		}
		r.w.Writef("CREATE TABLE%s %s", guard, quoteTable(node.Name))
		r.writeEngineSpec(spec)
		ddlparts.CustomSQL(r.w, node)
		r.w.WriteLine(" AS")
		r.w.WriteLine(strings.TrimSpace(node.SelectBody))
		r.w.WriteLine(";")
		r.w.WriteLine("")
		return r.renderOwnedRowPolicies(node)
	}

	spec, err := r.resolveAndValidateTableEngine(node)
	if err != nil {
		return err
	}

	names := make([]string, 0, len(node.Columns))
	for _, column := range node.Columns {
		names = append(names, column.Name)
	}
	// resolveAndValidateTableEngine refuses a PRIMARY KEY that is not a
	// prefix of ORDER BY, so ORDER BY holds every key element.
	if sources := chkey.NullSources(spec.orderBy, spec.settings); len(sources) != 0 {
		return fmt.Errorf("%w: ClickHouse: the key of table %q reads %s, which makes a key element Nullable; "+
			"ClickHouse refuses a Nullable key element unless the table sets allow_nullable_key = 1",
			ptaherr.ErrUnsupportedFeature, node.Name, sources[0])
	}
	if sources := chkey.ElementNullSources(spec.orderBy, spec.settings, keyTypes(node.Columns)); len(sources) != 0 {
		return fmt.Errorf("%w: ClickHouse: the key of table %q holds %s, whose value holds NULL inside it; "+
			"ClickHouse refuses such a key element unless the table sets allow_nullable_key = 1",
			ptaherr.ErrUnsupportedFeature, node.Name, sources[0])
	}
	r.forceNotNullSet = chkey.KeyNotNullColumns(spec.orderBy, spec.primaryKey, spec.settings, names)
	r.nullReachedSet = chkey.NullableReadColumns(spec.orderBy, spec.settings, names)
	defer func() { r.forceNotNullSet, r.nullReachedSet = nil, nil }()
	if err := refuseKeyTTL(node, names, spec); err != nil {
		return err
	}

	r.w.WriteLinef("CREATE TABLE%s %s (", guard, quoteTable(node.Name))
	lines, err := r.renderTableBody(node)
	if err != nil {
		return err
	}
	for i, line := range lines {
		if i == len(lines)-1 {
			r.w.WriteLine(line)
		} else {
			r.w.WriteLinef("%s,", line)
		}
	}
	r.writeEngineClause(spec)
	if node.Comment != "" {
		r.w.Writef(" COMMENT %s", chcolumn.StringLiteral(node.Comment))
	}
	// The author's own raw tail follows the engine clause and the comment, and
	// precedes any SELECT the table is populated from (stokaro/ptah#2590).
	ddlparts.CustomSQL(r.w, node)
	if node.SelectBody != "" {
		r.w.Write(" AS ")
		r.w.Write(strings.TrimSpace(node.SelectBody))
	}
	r.w.WriteLine(";")
	r.w.WriteLine("")
	return r.renderOwnedRowPolicies(node)
}

// renderTableCopy writes `CREATE TABLE a AS b` with the clauses the statement
// states. Only a parsed statement holds the form: a declared table states the
// columns it took.
func (r *Renderer) renderTableCopy(node *ast.CreateTableNode, guard string) error {
	r.w.Writef("CREATE TABLE%s %s AS %s", guard, quoteTable(node.Name), quoteTable(node.StructureFrom))
	if node.Options["ENGINE"] != "" {
		spec, err := r.resolveAndValidateTableEngine(node)
		if err != nil {
			return err
		}
		r.writeEngineSpec(spec)
	}
	if node.CommentStated {
		r.w.Writef(" COMMENT %s", chcolumn.StringLiteral(node.Comment))
	}
	ddlparts.CustomSQL(r.w, node)
	r.w.WriteLine(";")
	r.w.WriteLine("")
	return r.renderOwnedRowPolicies(node)
}

// renderOwnedRowPolicies writes the row policies a created table declares,
// each as its owner's CREATE ROW POLICY after the CREATE TABLE. A policy names
// its table, so it follows it; validation has already refused any other kind
// of owned object.
func (r *Renderer) renderOwnedRowPolicies(node *ast.CreateTableNode) error {
	objects, err := node.OwnedObjects.All()
	if err != nil {
		return err
	}
	for _, object := range objects {
		declared, ok := object.Value.(*chschema.DesiredRowPolicy)
		if !ok {
			return fmt.Errorf("%w: table %s owns %T, which ClickHouse does not create with a table", ptaherr.ErrUnsupportedFeature, node.Name, object.Value)
		}
		operation := chast.NewRowPolicy(object.Ref, *chdiff.NewRowPolicy(nil, declared))
		if err := r.renderOwnedExtension(nil, ast.StatementExtension, operation); err != nil {
			return err
		}
	}
	return nil
}

// keyColumn returns the column a sorting-key entry names when the entry is a
// column alone: a bare name, or a quoted one, read back the way the server
// reads it. An entry with a call or a group in it is an expression.
func keyColumn(entry string) (string, bool) {
	entry = strings.TrimSpace(entry)
	if strings.HasPrefix(entry, "`") || strings.HasPrefix(entry, `"`) {
		return chcolumn.UnquoteIdentifier(entry)
	}
	if entry == "" || strings.ContainsAny(entry, "()") {
		return "", false
	}
	return entry, true
}

// resolveAndValidateTableEngine extracts the engine spec from the node and
// runs the two MergeTree-family validation rules (ORDER BY presence, and
// PRIMARY KEY being a prefix of ORDER BY).
func (r *Renderer) resolveAndValidateTableEngine(node *ast.CreateTableNode) (tableEngineSpec, error) {
	spec, err := resolveOwnedTableEngineSpec(node)
	if err != nil {
		return spec, err
	}

	owner := fmt.Sprintf("table %q", node.Name)
	if err := refuseMySQLFamilyEngine(owner, spec.engine); err != nil {
		return spec, err
	}

	if spec.isMergeTreeFamily() && spec.orderBy == "" {
		pkCols := tablePrimaryKeyColumns(node)
		if len(pkCols) == 0 {
			return spec, fmt.Errorf("clickhouse: %s uses engine %s which requires ORDER BY; set platform.clickhouse.order_by or declare a primary key", owner, spec.engine)
		}
		spec.orderBy = chresolve.ColumnKey(pkCols)
	}
	return spec, r.validateEngineSpec(owner, spec)
}

// validateEngineSpec refuses storage of owner, a table or a materialized view
// named as in `table "events"`, that the server stores in a form it cannot
// read back or refuses outright: a column called not, a null-safe comparison
// where the server has none, and a primary key that is no prefix of the
// sorting key.
func (r *Renderer) validateEngineSpec(owner string, spec tableEngineSpec) error {
	if err := refuseStorageNot(r.caps, owner, spec); err != nil {
		return err
	}
	if err := refuseStorageNullSafe(r.caps, owner, spec); err != nil {
		return err
	}
	if spec.primaryKey == "" || spec.primaryKey == "tuple()" || spec.orderBy == "" {
		return nil
	}
	pkCols := splitColumns(spec.primaryKey)
	obCols := splitColumns(spec.orderBy)
	if len(pkCols) > len(obCols) {
		return fmt.Errorf("clickhouse: %s PRIMARY KEY must be a prefix of ORDER BY", owner)
	}
	for i, pkCol := range pkCols {
		if !strings.EqualFold(keyEntry(pkCol), keyEntry(obCols[i])) {
			return fmt.Errorf("clickhouse: %s PRIMARY KEY must be a prefix of ORDER BY (got PK=%v, ORDER BY=%v)", owner, pkCols, obCols)
		}
	}
	return nil
}

// refuseStorageNot refuses a storage clause of owner that names a column
// called not, which the server stores in a form it cannot read back; see
// [chkey.QuotedNot]. The engine's arguments are a clause like the others:
// SummingMergeTree((`not`)) and ReplacingMergeTree(`not`) are stored bare on
// 24.10 and 26.10, and every read of the schema then fails with code 62. A
// sorting key derived from the primary-key columns is checked too: it quotes
// every name, so a column not is a column there.
func refuseStorageNot(caps capability.Capabilities, owner string, spec tableEngineSpec) error {
	for _, clause := range []struct{ name, text string }{
		{"ENGINE", spec.engine}, {"ORDER BY", spec.orderBy}, {"PRIMARY KEY", spec.primaryKey},
		{"PARTITION BY", spec.partitionBy}, {"SAMPLE BY", spec.sampleBy}, {"TTL", spec.ttl},
	} {
		if err := chkey.RefuseQuotedNot(caps, fmt.Sprintf("the %s of %s", clause.name, owner), clause.text); err != nil {
			return err
		}
	}
	return nil
}

// refuseStorageNullSafe refuses a key or TTL clause of owner that holds the
// null-safe comparison where caps say the server evaluates it only in JOIN ON;
// see [chkey.RefuseNullSafeComparison]. The engine's arguments name columns
// and are not read.
func refuseStorageNullSafe(caps capability.Capabilities, owner string, spec tableEngineSpec) error {
	for _, clause := range []struct{ name, text string }{
		{"ORDER BY", spec.orderBy}, {"PRIMARY KEY", spec.primaryKey},
		{"PARTITION BY", spec.partitionBy}, {"SAMPLE BY", spec.sampleBy}, {"TTL", spec.ttl},
	} {
		if err := chkey.RefuseNullSafeComparison(caps, fmt.Sprintf("the %s of %s", clause.name, owner), clause.text); err != nil {
			return err
		}
	}
	return nil
}

// keyEntry is a sorting-key entry as the prefix comparison reads it: the name
// of a column entry, so a quoted and a bare spelling of one column agree, also
// where each part of a dotted name has its own quotes, and the trimmed text of
// an expression.
func keyEntry(entry string) string {
	if name, ok := chkey.DottedName(entry); ok {
		return name
	}
	if name, ok := keyColumn(entry); ok {
		return name
	}
	return strings.TrimSpace(entry)
}

// renderTableBody renders the column list and any CHECK constraints for a
// CREATE TABLE statement. A UNIQUE constraint is refused, because ClickHouse
// has no form for it; a table-level PRIMARY KEY reaches the engine clause
// through [tablePrimaryKeyColumns] instead of the body.
//
// Column-level CHECKs are promoted to table-level constraints. ClickHouse has
// no column-level CHECK clause but does have `CONSTRAINT <name> CHECK <expr>`,
// so the constraint is kept rather than dropped: dropping it makes the
// constraint vanish from the rendered table with no comment
// (stokaro/ptah#931 item 7).
func (r *Renderer) renderTableBody(node *ast.CreateTableNode) ([]string, error) {
	lines := make([]string, 0, len(node.Columns)+len(node.Constraints))
	for _, col := range node.Columns {
		line, err := r.renderColumn(col)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: rendering column %q on table %q: %w", col.Name, node.Name, err)
		}
		lines = append(lines, line)
	}
	for _, col := range node.Columns {
		if col.Check == "" {
			continue
		}
		name := chcolumn.CheckName(col.CheckName, node.Name, col.Name)
		subject := fmt.Sprintf("the CHECK %q of table %q", name, node.Name)
		if err := chkey.RefuseQuotedNot(r.caps, subject, col.Check); err != nil {
			return nil, err
		}
		if err := chkey.RefuseNullSafeComparison(r.caps, subject, col.Check); err != nil {
			return nil, err
		}
		lines = append(lines, checkConstraintLine(name, col.Check))
	}
	for _, c := range node.Constraints {
		if err := r.refuseUnrepresentableConstraint(c); err != nil {
			return nil, err
		}
		if c.Type == ast.AssumeConstraint {
			if err := r.refuseAssumption(node.Name, c); err != nil {
				return nil, err
			}
			lines = append(lines, "  "+assumptionLine(c))
			continue
		}
		if c.Type != ast.CheckConstraint || c.Expression == "" {
			continue
		}
		name := chcolumn.CheckName(c.Name, node.Name, "")
		subject := fmt.Sprintf("the CHECK %q of table %q", name, node.Name)
		if err := chkey.RefuseQuotedNot(r.caps, subject, c.Expression); err != nil {
			return nil, err
		}
		if err := chkey.RefuseNullSafeComparison(r.caps, subject, c.Expression); err != nil {
			return nil, err
		}
		lines = append(lines, checkConstraintLine(name, c.Expression))
	}
	for _, projection := range node.Projections {
		if err := chcolumn.ProjectionQuery(projection.Definition); err != nil {
			return nil, fmt.Errorf("projection %s: %w", projection.Name, err)
		}
		lines = append(lines, "PROJECTION "+quoteName(projection.Name)+" "+projection.Definition)
	}
	return lines, nil
}

// refuseAssumption refuses an ASSUME constraint the server cannot hold as
// declared, for the reasons a CHECK is refused for.
func (r *Renderer) refuseAssumption(table string, constraint *ast.ConstraintNode) error {
	assumption := schemaext.TableAssumption{Name: constraint.Name, Expression: constraint.Expression}
	if err := assumption.Validate(); err != nil {
		return fmt.Errorf("table %q: %w", table, err)
	}
	subject := fmt.Sprintf("the ASSUME constraint %q of table %q", assumption.Name, table)
	if err := chkey.RefuseQuotedNot(r.caps, subject, assumption.Expression); err != nil {
		return err
	}
	return chkey.RefuseNullSafeComparison(r.caps, subject, assumption.Expression)
}

// assumptionLine is an ASSUME constraint as CREATE TABLE and ALTER TABLE ADD
// take it. The server stores the condition without the parentheses, as it does
// a CHECK's.
func assumptionLine(constraint *ast.ConstraintNode) string {
	return fmt.Sprintf("CONSTRAINT %s ASSUME %s", quoteName(constraint.Name), parenList(constraint.Expression))
}

// refuseUnrepresentableConstraint refuses a declared table constraint this
// target has no form for, instead of dropping it from the column list.
//
// ClickHouse's whole table-constraint grammar is CHECK and ASSUME -- measured,
// the server answers `Expected one of: CHECK, ASSUME` for anything else -- so a
// UNIQUE constraint has no spelling to lower it to. Dropping it is the worst
// available answer: the author believes the column is unique, the table accepts
// duplicates, and nothing between the annotation and the data says otherwise
// (stokaro/ptah#2586).
//
// The gate is [capability.UniqueConstraints] rather than a dialect name,
// because that key already carries this answer and the PostgreSQL-family
// renderer already refuses on it -- which is why the same declaration is
// refused on Spanner and was dropped here (stokaro/ptah#2585).
//
// A PRIMARY KEY constraint is deliberately not refused. ClickHouse expresses a
// table key through the engine clause, and the primary-key reader above takes a
// table-level PRIMARY KEY into `ORDER BY`, so it is a declaration this target
// does host. The remaining kinds are left alone rather than swept in: a foreign
// key is already refused before this point, and nothing has measured what the
// others would need.
func (r *Renderer) refuseUnrepresentableConstraint(c *ast.ConstraintNode) error {
	if c == nil || c.Type != ast.UniqueConstraint {
		return nil
	}
	if r.capabilities().Has(capability.UniqueConstraints) {
		return nil
	}
	subject := fmt.Sprintf("the UNIQUE constraint on (%s)", strings.Join(c.Columns, ", "))
	if c.Name != "" {
		subject = fmt.Sprintf("UNIQUE constraint %q", c.Name)
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.ClickHouse,
		Feature: "unique constraints",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s cannot be rendered: this target's table constraints are CHECK and ASSUME only,"+
				" and it enforces no uniqueness — remove the constraint or move the guarantee"+
				" to the ingestion side", subject),
	}
}

// checkConstraintLine renders one ClickHouse CHECK constraint.
//
// The name is mandatory: measured on ClickHouse, an unnamed `CHECK (expr)` in a
// column list is rejected with `Code: 62 ... SYNTAX_ERROR`, so an unnamed
// fallback here produces DDL the server will not accept.
func checkConstraintLine(name, expression string) string {
	return fmt.Sprintf("  CONSTRAINT %s CHECK (%s)", quoteName(name), expression)
}

// writeEngineClause emits the trailing ENGINE/PARTITION BY/... clause for a
// CREATE TABLE statement, in the order ClickHouse expects.
func (r *Renderer) writeEngineClause(spec tableEngineSpec) {
	r.w.Write(")")
	r.writeEngineSpec(spec)
}

func (r *Renderer) writeEngineSpec(spec tableEngineSpec) {
	r.w.Writef(" ENGINE = %s", spec.engine)
	if spec.partitionBy != "" {
		r.w.Writef(" PARTITION BY %s", spec.partitionBy)
	}
	if spec.orderBy != "" {
		r.w.Writef(" ORDER BY %s", chkey.Expression(spec.orderBy))
	}
	if spec.primaryKey != "" {
		r.w.Writef(" PRIMARY KEY %s", chkey.Expression(spec.primaryKey))
	}
	if spec.sampleBy != "" {
		r.w.Writef(" SAMPLE BY %s", spec.sampleBy)
	}
	if spec.ttl != "" {
		r.w.Writef(" TTL %s", spec.ttl)
	}
	if spec.settings != "" {
		r.w.Writef(" SETTINGS %s", spec.settings)
	}
}

// renderAlterTable renders ALTER TABLE statements for ClickHouse.
//
// ClickHouse supports ADD/DROP/MODIFY COLUMN against MergeTree tables,
// though MODIFY COLUMN has restrictions on type changes that affect the
// sort key. Constraints translate to ADD/DROP CONSTRAINT (CHECK and ASSUME);
// foreign keys, primary keys and unique constraints have no equivalent.
func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	table := quoteTable(node.Name)
	for _, op := range node.Operations {
		switch op := op.(type) {
		case *ast.ExtensionAlterOperation:
			if err := r.renderOwnedExtension(node, ast.AlterExtension, op.Payload); err != nil {
				return err
			}
		case *ast.AddColumnOperation:
			r.recordColumnOmissions(node.Name, op.Column)
			colLine, err := r.renderColumn(op.Column)
			if err != nil {
				return fmt.Errorf("clickhouse: add column on %q: %w", node.Name, err)
			}
			colLine = strings.TrimPrefix(colLine, "  ")
			guard := ""
			if op.IfNotExists {
				guard = "IF NOT EXISTS "
			}
			r.w.WriteLinef("ALTER TABLE %s ADD COLUMN %s%s;", table, guard, colLine)
		case *ast.DropColumnOperation:
			r.w.WriteLinef("ALTER TABLE %s DROP COLUMN %s;", table, quoteName(op.ColumnName))
		case *ast.ModifyColumnOperation:
			if err := r.renderModifyColumn(node.Name, op); err != nil {
				return err
			}
		case *ast.AddConstraintOperation:
			if err := r.renderAddConstraint(node.Name, op.Constraint); err != nil {
				return err
			}
		case *ast.DropConstraintOperation:
			r.w.WriteLinef("ALTER TABLE %s DROP CONSTRAINT %s;", table, quoteName(op.ConstraintName))
		case *ast.RenameColumnOperation:
			// ClickHouse 22.6+ supports `ALTER TABLE x RENAME COLUMN old TO new`
			// on MergeTree-family engines. The runtime DB version is the
			// user's problem; we emit the canonical spelling unconditionally.
			r.w.WriteLinef("ALTER TABLE %s RENAME COLUMN %s TO %s;", table, quoteName(op.OldName), quoteName(op.NewName))
		case *ast.RenameTableOperation:
			r.w.WriteLinef("RENAME TABLE %s TO %s;", table, quoteTable(op.NewName))
		case *ast.SetCommentOperation:
			// An empty comment clears it: measured on 26.10, both statements
			// take '' and the catalog then reports no comment.
			if op.Column == "" {
				r.w.WriteLinef("ALTER TABLE %s MODIFY COMMENT %s;", table, chcolumn.StringLiteral(op.Comment))
				continue
			}
			r.w.WriteLinef("ALTER TABLE %s COMMENT COLUMN %s %s;", table, quoteName(op.Column), chcolumn.StringLiteral(op.Comment))
		default:
			return fmt.Errorf("%w: %s: this renderer has no ALTER TABLE spelling for %T", ptaherr.ErrUnsupportedFeature, DialectName, op)
		}
	}
	return nil
}

// renderAddConstraint writes ALTER TABLE ... ADD CONSTRAINT for a CHECK or an
// ASSUME. ClickHouse has no other kind.
func (r *Renderer) renderAddConstraint(table string, constraint *ast.ConstraintNode) error {
	if constraint.Type == ast.AssumeConstraint {
		if err := r.refuseAssumption(table, constraint); err != nil {
			return err
		}
		r.w.WriteLinef("ALTER TABLE %s ADD %s;", quoteTable(table), assumptionLine(constraint))
		return nil
	}
	if constraint.Type != ast.CheckConstraint {
		r.notSupported(fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT (non-CHECK)", table), constraint.Name)
		return nil
	}
	if constraint.Name == "" {
		// Planning names every CHECK it adds, so an unnamed one is a caller's
		// mistake; written as a comment it would vanish from the plan with
		// nothing saying so.
		return fmt.Errorf("%w: %s: ALTER TABLE %s ADD CONSTRAINT needs a name for its CHECK (%s); ClickHouse refuses a constraint without one",
			ptaherr.ErrUnsupportedFeature, DialectName, table, constraint.Expression)
	}
	subject := fmt.Sprintf("the CHECK %q of table %q", constraint.Name, table)
	if err := chkey.RefuseQuotedNot(r.caps, subject, constraint.Expression); err != nil {
		return err
	}
	if err := chkey.RefuseNullSafeComparison(r.caps, subject, constraint.Expression); err != nil {
		return err
	}
	// The statement checks only the rows written after it; the planner scans
	// for the held rows it refuses around it.
	r.w.WriteLinef("ALTER TABLE %s ADD CONSTRAINT %s CHECK %s;", quoteTable(table), quoteName(constraint.Name), parenList(constraint.Expression))
	return nil
}

// renderModifyColumn writes MODIFY COLUMN with the column's type and, when the
// column declares one, its default.
//
// A MODIFY COLUMN that names only a type keeps the default the column already
// had, so it cannot set a default the declaration changed.
//
// A nullable column made non-nullable is where the server lines part, measured
// with a table holding a NULL row on 24.10, 25.8, 26.3, 26.7, 26.8 and 26.9
// (stokaro/ptah#4025):
//   - 26.3 and later refuse `MODIFY COLUMN n Int32` without a DEFAULT, even on
//     an empty table, and with a DEFAULT fill every NULL row from it;
//   - 24.10 and 25.8 accept the statement with or without a DEFAULT, change the
//     column's type, and then fail the mutation that converts the rows with
//     `Cannot convert NULL value to non-Nullable type`. The table is left with
//     the new type and a mutation that cannot finish, and every SELECT of the
//     column fails.
//
// So a column with a declared default has its NULL rows filled first, by an
// UPDATE that waits for its mutation, and the MODIFY COLUMN that follows finds
// none on every line. The fill is written on every line rather than chosen by
// one: it is redundant on 26.3 and later, where the MODIFY fills them too, and
// costs a mutation over the parts that hold a NULL. A value the type suggests,
// such as 0, is not written for a column without a default: it is data nobody
// wrote, which is why the PostgreSQL plan does not fill such a column either
// (stokaro/ptah#3648). That change is refused on every line, since 26.3 and
// later refuse the statement and 24.10 and 25.8 break the table when a row
// holds NULL.
//
// A column named not, in any case, is refused even with a default. Measured
// on 25.8, 26.3, 26.7, 26.8, 26.9 and 26.10, the UPDATE fails with code 62
// when it names such a column, in backticks, in double quotes or escaped, and
// 24.10 and 26.11 run it. Qualified with the table, the name gets through 26.7
// and later, and 24.10, 25.8 and 26.3 answer that the column is missing, so no
// spelling runs on every line. Without the UPDATE, the MODIFY COLUMN breaks
// the table on 24.10 and 25.8.
//
// A MATERIALIZED column is replaced instead; see [Renderer.replaceMaterialized].
// An ALIAS column stores nothing, and MODIFY COLUMN changes its type on every
// line measured.
func (r *Renderer) renderModifyColumn(table string, op *ast.ModifyColumnOperation) error {
	mapping, err := chcolumn.Type(op.Column)
	if err != nil {
		return fmt.Errorf("clickhouse: modify column on %q: %w", table, err)
	}
	if !chcolumn.KnownKind(op.Column.GeneratedKind) {
		return unknownKind(op.Column)
	}
	keyword, expression := chcolumn.Value(op.Column)
	quotedTable, column := quoteTable(table), quoteName(op.Column.Name)
	if changesOnlyTheDefault(op, keyword) {
		return r.modifyDefault(quotedTable, column, op, keyword, expression)
	}
	clause := defaultClause(op.Column)
	setsNotNull := op.HasPreviousNullable && op.PreviousNullable && !chcolumn.Nullable(op.Column)
	computed := keyword != "" && keyword != "DEFAULT"
	if setsNotNull {
		if err := refuseSetNotNull(r.caps, table, op.Column.Name, mapping.Type, computed, clause); err != nil {
			return err
		}
	}
	if setsNotNull && computed && keyword == "MATERIALIZED" {
		return r.replaceMaterialized(table, op.Column)
	}
	subject := fmt.Sprintf("the %s expression of column %q", keyword, op.Column.Name)
	if err := chkey.RefuseQuotedNot(r.caps, subject, expression); err != nil {
		return err
	}
	if err := chkey.RefuseNullSafeComparison(r.caps, subject, expression); err != nil {
		return err
	}
	if mapping.Notice != "" {
		r.w.WriteLinef("-- CLICKHOUSE: column %q %s", op.Column.Name, mapping.Notice)
	}
	if removesDefault(op, keyword) {
		r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s REMOVE DEFAULT;", quotedTable, column)
	}
	if keyword == "" {
		r.removeGeneration(quotedTable, column, mapping.Type, op.PreviousGeneratedKind)
	}
	if setsNotNull && clause != "" {
		r.w.WriteLinef("ALTER TABLE %s UPDATE %s = %s WHERE %s IS NULL SETTINGS mutations_sync = 2;",
			quotedTable, column, strings.TrimPrefix(clause, "DEFAULT "), column)
	}
	statement := fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN %s %s", quotedTable, column, mapping.Type)
	if valueClause := chcolumn.Clause(keyword, expression, mapping.Type); valueClause != "" {
		statement += " " + valueClause
	}
	r.w.WriteLinef("%s;", statement)
	return nil
}

// refuseSetNotNull refuses making the nullable column of table NOT NULL when
// its NULL rows cannot be filled: an ordinary column with no default clause to
// fill them from, and a column named not, in any case, whose fill 25.8 to 26.10
// refuse where caps lack [capability.StoredQuotedNot]. Measured on 26.11.9,
// the fill runs and the column takes its default. typ is the type the column
// takes; computed reports a generated kind other than DEFAULT. See
// [Renderer.renderModifyColumn] for the measurements.
func refuseSetNotNull(caps capability.Capabilities, table, column, typ string, computed bool, clause string) error {
	var message string
	switch {
	case !computed && clause == "":
		message = fmt.Sprintf(
			"column %s.%s cannot be made NOT NULL without a default: ClickHouse 26.3 and later refuse"+
				" MODIFY COLUMN to %s unless it names a DEFAULT, and 24.10 and 25.8 accept it and then"+
				" fail on a row holding NULL, which leaves the table unreadable; give the column a"+
				" default for its NULL rows to take",
			table, column, typ)
	case clause != "" && strings.EqualFold(column, "not") && !caps.Has(capability.StoredQuotedNot):
		message = fmt.Sprintf(
			"column %s.%s cannot be made NOT NULL: its NULL rows take the default through ALTER TABLE ... UPDATE,"+
				" and ClickHouse 25.8 to 26.10 refuse that statement for a column named not, however the name is"+
				" quoted; rename the column first",
			table, column)
	default:
		return nil
	}
	return &ptaherr.CapabilityError{
		Dialect: platform.ClickHouse,
		Feature: "NOT NULL on an existing column",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: message,
	}
}

// removeGeneration makes a generated column ordinary, before the MODIFY
// COLUMN that restates its type. table and column arrive quoted. previous is
// the generated kind the column holds, as the catalog names it.
//
// A MODIFY COLUMN that names only the type keeps the expression, so each kind
// takes a statement of its own. Measured on 24.10 and 26.10:
//   - MATERIALIZED and ALIAS take `REMOVE MATERIALIZED` and `REMOVE ALIAS`. A
//     MATERIALIZED column keeps the values it stored; an ALIAS column stored
//     none, and reads the type's default for the rows it has.
//   - EPHEMERAL has no REMOVE: `REMOVE EPHEMERAL` is a syntax error, and
//     `REMOVE DEFAULT` answers `Cannot remove DEFAULT from column, because
//     column default type is EPHEMERAL`. The column becomes a DEFAULT one,
//     which MODIFY COLUMN accepts, and loses that default. It stored nothing,
//     and reads the type's default for the rows it has. A column another
//     column's expression reads stays readable throughout, where dropping it
//     is refused with `Cannot drop column, because column depends on it`.
//
// A column created as a bare `e Int64 EPHEMERAL` refuses any other kind, with
// `Syntax error (after altering table)`; the renderer never creates one
// ([chcolumn.Clause]).
func (r *Renderer) removeGeneration(table, column, typ, previous string) {
	switch strings.ToUpper(strings.TrimSpace(previous)) {
	case "MATERIALIZED", "ALIAS":
		r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s REMOVE %s;", table, column, strings.ToUpper(strings.TrimSpace(previous)))
	case "EPHEMERAL":
		r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s %s DEFAULT %s;", table, column, typ, chcolumn.TypeDefault(typ))
		r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s REMOVE DEFAULT;", table, column)
	}
}

// replaceMaterialized makes a nullable MATERIALIZED column non-nullable by
// dropping it and adding it back as declared.
//
// MODIFY COLUMN cannot do it on every line. Measured on 26.3, 26.7, 26.8 and
// 26.9, `MODIFY COLUMN x Int32` on `x Nullable(Int32) MATERIALIZED id + 1`
// fails its mutation with “Unknown expression or function identifier `id` “,
// with or without the expression restated, and leaves the column unreadable and
// the mutation unfinished (stokaro/ptah#4025). Dropping the column and adding
// it back is accepted on 24.10, 25.8, 26.3 and 26.9 and reads back the values
// the expression gives. Nothing is lost: a MATERIALIZED column holds only what
// its expression computes, and the server computes it for the existing rows.
//
// An expression that can yield NULL, such as `s + 1` over a nullable `s`, makes
// a non-nullable column that cannot be read, whichever statement creates it:
// CREATE TABLE and ADD COLUMN accept it, and reading a row whose `s` is NULL
// fails with `Cannot convert NULL value`. That is the declaration's
// contradiction, and the plan carries it out as written.
func (r *Renderer) replaceMaterialized(table string, column *ast.ColumnNode) error {
	line, err := r.renderColumn(column)
	if err != nil {
		return fmt.Errorf("clickhouse: modify column on %q: %w", table, err)
	}
	r.w.WriteLinef("ALTER TABLE %s DROP COLUMN %s;", quoteTable(table), quoteName(column.Name))
	r.w.WriteLinef("ALTER TABLE %s ADD COLUMN %s;", quoteTable(table), strings.TrimPrefix(line, "  "))
	return nil
}

// removesDefault reports whether a modification takes away the default the
// column had and gives it no other value clause, so the plan has to say
// REMOVE DEFAULT.
//
// A MODIFY COLUMN that names only a type keeps the column's default: measured
// on 24.10 and 26.9, `MODIFY COLUMN n Int64` on `n Int32 DEFAULT 5` leaves
// `DEFAULT 5`, and a migration that meant to remove it reported success
// (stokaro/ptah#4030). REMOVE DEFAULT is written before the type change and as
// a statement of its own, for reasons measured on both lines:
//   - a type the old default cannot take fails while the default is there:
//     `MODIFY COLUMN s Int32` on `s String DEFAULT 'abc'` answers `Cannot parse
//     string 'abc' as Int32` and changes nothing, and the same change after
//     REMOVE DEFAULT is accepted;
//   - both actions in one ALTER keep the default on 24.10, with no error, while
//     26.9 removes it.
//
// The MODIFY COLUMN that restates the declared type still follows, even when
// the default is the only change the comparison recorded. The recorded changes
// are not a complete account of the type here: measured on 26.9, a live column
// `d Int32 DEFAULT 5` compared with a declared `d Int64` records only the
// default, so a plan that skipped the restatement would drop the type change
// the old statement made in passing. Restating a type the column already has
// is accepted and changes nothing.
//
// The previous default has to be known to exist, since REMOVE DEFAULT on a
// column without one answers `Column n doesn't have DEFAULT, cannot remove it`.
// keyword is the keyword of the value clause the declaration writes
// ([chcolumn.Value]). A column that becomes MATERIALIZED, ALIAS or EPHEMERAL is left alone: measured
// on 24.10 and 26.10, MODIFY COLUMN with the new clause replaces the DEFAULT.
func removesDefault(op *ast.ModifyColumnOperation, keyword string) bool {
	return op.HasPreviousDefault && op.PreviousDefault != "" && keyword == ""
}

// keyTypes maps each column to the type it renders with as a key column. A
// column whose type does not map is left out: rendering its definition
// reports that.
func keyTypes(columns []*ast.ColumnNode) map[string]string {
	types := make(map[string]string, len(columns))
	for _, column := range columns {
		if mapping, err := chcolumn.KeyType(column); err == nil {
			types[column.Name] = mapping.Type
		}
	}
	return types
}

// changesOnlyTheDefault reports that op sets or removes the DEFAULT of an
// ordinary column and changes nothing else: among the properties a column
// clause carries the comparison named only the default ([ast.ColumnProperties]),
// the column's generation stays, and the declaration writes a DEFAULT or, where
// the column had one, none. keyword is the keyword of the value clause the
// declaration writes ([chcolumn.Value]).
//
// Such a change is written without the type. Measured on 24.10, 26.3 and
// 26.11, MODIFY COLUMN with a DEFAULT and no type, and MODIFY COLUMN ...
// REMOVE DEFAULT, keep the column's type, Nullable and LowCardinality(Nullable)
// included, on a column the sorting key reads and on any other. A restated type
// is the type the declaration maps to, and for a nullable column the key reads
// inside an expression that type has no Nullable: the column is marked as a
// key member, which [chcolumn.Nullable] reads as NOT NULL. ClickHouse then
// refuses the statement as an ALTER of a key column, after the plan's earlier
// statements ran.
func changesOnlyTheDefault(op *ast.ModifyColumnOperation, keyword string) bool {
	if !op.HasChanged || op.Changed != (ast.ColumnProperties{Default: true}) || op.PreviousGeneratedKind != "" {
		return false
	}
	return keyword == "DEFAULT" || removesDefault(op, keyword)
}

// modifyDefault writes the change [changesOnlyTheDefault] reports, to the
// DEFAULT expression of column of quotedTable or to none. The nullability
// stays as it is, so the NOT NULL checks of [Renderer.renderModifyColumn] do
// not apply: for a nullable column the key reads inside an expression,
// [chcolumn.Nullable] answers NOT NULL, and the removal of its default would
// read as making it NOT NULL without one.
func (r *Renderer) modifyDefault(quotedTable, column string, op *ast.ModifyColumnOperation, keyword, expression string) error {
	if removesDefault(op, keyword) {
		r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s REMOVE DEFAULT;", quotedTable, column)
		return nil
	}
	subject := fmt.Sprintf("the %s expression of column %q", keyword, op.Column.Name)
	if err := chkey.RefuseQuotedNot(r.caps, subject, expression); err != nil {
		return err
	}
	if err := chkey.RefuseNullSafeComparison(r.caps, subject, expression); err != nil {
		return err
	}
	r.w.WriteLinef("ALTER TABLE %s MODIFY COLUMN %s DEFAULT %s;", quotedTable, column, expression)
	return nil
}

// renderIndex emits a ClickHouse data-skipping index. The type and granularity
// come from the ClickHouse owner's index settings; without them the index is a
// `minmax` index with GRANULARITY 1. A declaration states `set(N)`,
// `bloom_filter(p)`, `tokenbf_v1(...)` and other types through the `type`
// attribute or `platform.clickhouse.type`, and the granularity through
// `platform.clickhouse.granularity`.
func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	// Source decoding moves a declared type into the owner's settings, so a
	// common type here is a second spelling nothing decoded: an AST built by
	// hand, or a lowering path that skipped the selected target's decoding.
	if node.Type != "" {
		return fmt.Errorf("%w: ClickHouse index %q carries type %q in the common index type; "+
			"a data-skipping type is a ClickHouse index setting", ptaherr.ErrInvalidSchemaDiff, node.Name, node.Type)
	}
	// Before anything is recorded or written: resolving the settings refuses
	// a type this server cannot read, which would make the whole ALTER fail,
	// so the author gets no index rather than a weaker one, and a record about
	// a lesser loss would describe the wrong problem.
	settings, err := skippingIndexSettings(node)
	if err != nil {
		return err
	}
	// A data-skipping index carries no comment clause, so the declaration
	// reaches the output nowhere at all.
	r.sink.RecordLostComment(renderdiag.IndexKind, node.Name, node.Comment)
	// The condition is dropped, so the index covers every row rather than the
	// declared subset. On a unique index that changes which rows the server
	// accepts, which is why it is reported rather than left to the reader to
	// notice.
	if omission, ok := renderdiag.OmittedIndexPredicate(r.Dialect(), node.Name, node.Condition); ok {
		r.sink.Record(omission)
	}
	// Only the PostgreSQL family has an operator-class clause, so a declared
	// class reaches the output nowhere here.
	ddlparts.LostOperatorClasses(r.sink, node)
	// Storage parameters are a PostgreSQL clause; this target has none.
	r.sink.RecordLostStorageParams(node.Name, node.StorageParams)
	// The statement below reads node.Columns, which carries each part's
	// expression and not its direction, so a descending part is built
	// ascending and a query written for the declared order scans.
	r.recordLostPartOrder(node)
	// A data-skipping index enforces nothing. The renderer writes a `--`
	// line saying so, which the server does not store, so the author reads
	// "downgraded" in a file while the database accepts every duplicate.
	if node.Unique {
		r.sink.RecordLostUniqueIndex(node.Name)
	}
	if node.Table == "" {
		r.w.WriteLinef("-- CLICKHOUSE: secondary index %q skipped (no target table)", node.Name)
		return nil
	}
	if len(node.Columns) == 0 {
		r.w.WriteLinef("-- CLICKHOUSE: secondary index %q skipped (no columns)", node.Name)
		return nil
	}
	if node.Unique {
		r.w.WriteLinef("-- CLICKHOUSE: UNIQUE index %q downgraded to a minmax skipping index; uniqueness is not enforced by ClickHouse", node.Name)
	}
	return r.renderOwnedExtension(&ast.AlterTableNode{Name: node.Table}, ast.AlterExtension, &chast.AddSkippingIndex{
		IfNotExists: node.IfNotExists && node.ExplicitGuard, Name: node.Name, Expression: chast.SkippingIndexExpression(skippingIndexKey(node)), IndexType: settings.IndexType, Granularity: settings.Granularity,
	})
}

// skippingIndexKey returns the key parts of node as ADD INDEX takes them: a
// column quoted, an expression as written. node.Columns holds both kinds as
// text, so a column named x-y would be the expression x - y there; the
// structured parts say which a part is.
func skippingIndexKey(node *ast.IndexNode) []string {
	effective := node.EffectiveParts()
	parts := make([]schemamodel.IndexPart, 0, len(effective))
	for _, part := range effective {
		parts = append(parts, schemamodel.IndexPart{Name: part.Name, Expr: part.Expr})
	}
	return chindexkey.Written(parts)
}

// recordLostPartOrder names every index part whose declared direction is gone.
//
// One record per descending part rather than one for the index, so an index
// that fixes some of them shortens the report. An ascending part records
// nothing: ascending is what this target builds, so nothing was lost.
func (r *Renderer) recordLostPartOrder(node *ast.IndexNode) {
	for _, part := range node.EffectiveParts() {
		if !part.Desc {
			continue
		}
		// Reference is the column name or the expression, whichever the part
		// carries; reading one field would leave the other's record nameless.
		r.sink.Record(renderdiag.PropertyOmission(
			renderdiag.IndexKind, node.Name, renderdiag.PartOrderProperty, part.Reference()+" DESC"))
	}
}

// renderDropIndex emits ALTER TABLE … DROP INDEX. The table name is
// required; without it we emit a self-explanatory comment.
func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	if node.Table == "" {
		r.w.WriteLinef("-- CLICKHOUSE: DROP INDEX %s skipped (no target table; ClickHouse requires ALTER TABLE ... DROP INDEX)", node.Name)
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.w.WriteLinef("ALTER TABLE %s DROP INDEX %s;", quoteTable(node.Table), quoteName(node.Name))
	return nil
}

// quoteName quotes a database, column, index or constraint name. Every name
// this renderer writes is quoted, so a name holding `--`, a space, a backtick,
// a backslash or a keyword reaches the server as the name: written bare,
// `DROP COLUMN c -- d` drops the column c and comments the rest out.
func quoteName(name string) string { return sqlident.Quote(platform.ClickHouse, name) }

// quoteTable quotes a table or view name the model holds, qualified by its
// database when the name carries one.
func quoteTable(name string) string { return sqlident.TableReference(platform.ClickHouse, name) }

func (r *Renderer) renderUpsert(_ *ast.UpsertNode) error {
	return fmt.Errorf("%w: clickhouse: upsert rendering is not implemented", ptaherr.ErrUnsupportedFeature)
}

// renderDropTable emits DROP TABLE [IF EXISTS] name. The SYNC modifier is
// not added here because it changes durability semantics; callers wanting
// it can opt in by raising a separate AST hook in the future.
func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	names := node.TableNames()
	for i, name := range names {
		names[i] = quoteTable(name)
	}
	if node.IfExists {
		r.w.WriteLinef("DROP TABLE IF EXISTS %s;", strings.Join(names, ", "))
	} else {
		r.w.WriteLinef("DROP TABLE %s;", strings.Join(names, ", "))
	}
	return nil
}

// renderComment passes through SQL comments verbatim.
// renderComment writes a comment node -- a planner's note or warning -- as a
// plain line comment. It is not closed with a trailing marker the way a table
// banner is: a script writer may put a semicolon after a statement, and a note
// that ends in " --" then reads as "--;" (stokaro/ptah#3903). An empty comment
// is a separator line.
func (r *Renderer) renderComment(node *ast.CommentNode) error {
	return ddlparts.Comment(r.w, node)
}

// renderRawSQL passes through raw SQL verbatim.
//
// ClickHouse-targeted migrations should not normally produce RawSQLNodes —
// those are emitted by the PostgreSQL planner for its DO-block constraint
// drop — but if a future caller routes one through, we just let it pass.
// Callers responsible for the raw text are also responsible for it being
// compatible with ClickHouse.
func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	r.w.WriteLine(node.SQL)
	return nil
}

// renderEnum is a no-op for ClickHouse. ClickHouse has Enum8 / Enum16 column
// types, but they are declared inline at the column level (not as a
// separately-defined type), so emitting a top-level `CREATE TYPE … ENUM`
// statement here would be invalid SQL.
func (r *Renderer) renderEnum(node *ast.EnumNode) error {
	r.notSupported("CREATE TYPE ... AS ENUM (use Enum8/Enum16 inline at the column level)", node.Name)
	return nil
}

// renderCreateType emits a not-supported comment. ClickHouse has neither
// CREATE TYPE nor named domain types.
func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	r.notSupported("CREATE TYPE", node.Name)
	return nil
}

// renderAlterType is a no-op (see renderCreateType).
func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	r.notSupported("ALTER TYPE", node.Name)
	return nil
}

// renderDropType is a no-op (see renderCreateType), and names the type it
// declined (stokaro/ptah#1708).
func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	r.notSupported("DROP TYPE", node.Name)
	return nil
}

// renderCreateFunction is a no-op for ClickHouse. ClickHouse has UDFs but
// the syntax is incompatible with the PostgreSQL-shaped CreateFunctionNode.
func (r *Renderer) renderCreateFunction(node *ast.CreateFunctionNode) error {
	if node.IsProcedure() || node.Returns != "" || node.Parameters != "" || node.Language != "" || !strings.Contains(node.Body, "->") {
		r.notSupported("CREATE FUNCTION", node.Name)
		return nil
	}
	if err := chlambda.Validate(node.Name, node.Body); err != nil {
		return err
	}
	if node.Security != "" || node.Comment != "" || node.DataAccess != "" || len(node.Settings) > 0 || node.SQLMode != nil || node.Volatility != "" && node.Volatility != "VOLATILE" {
		return fmt.Errorf("ClickHouse SQL function %q accepts only a lambda", node.Name)
	}
	verb := "CREATE"
	if node.Replace {
		verb += " OR REPLACE"
	}
	r.w.WriteLinef("%s FUNCTION %s AS %s;", verb, quoteName(node.Name), node.Body)
	return nil
}

// renderDropFunction mirrors renderCreateFunction.
func (r *Renderer) renderDropFunction(node *ast.DropFunctionNode) error {
	r.notSupported("DROP FUNCTION", node.Name)
	return nil
}

// renderCreateSequence is a no-op for ClickHouse (no standalone sequences).
func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	r.notSupported("CREATE SEQUENCE", node.Name)
	return nil
}

// renderAlterSequence mirrors renderCreateSequence.
func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	r.notSupported("ALTER SEQUENCE", node.Name)
	return nil
}

// renderDropSequence mirrors renderCreateSequence.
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
	statement := "CREATE VIEW"
	if node.Replace {
		statement = "CREATE OR REPLACE VIEW"
	}
	if !r.capabilities().Has(capability.Views) {
		r.notSupported(statement, node.Name)
		return nil
	}
	if strings.TrimSpace(node.Body) == "" {
		return fmt.Errorf(
			"%w: clickhouse: %s %q requires a non-empty body",
			ptaherr.ErrInvalidSchemaDiff,
			statement,
			node.Name,
		)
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
	if node.WithCheck {
		return fmt.Errorf(
			"%w: clickhouse: WITH CHECK OPTION is not supported for views",
			ptaherr.ErrUnsupportedFeature,
		)
	}
	if err := chkey.RefuseQuotedNot(r.caps, fmt.Sprintf("the body of view %q", node.Name), node.Body); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	security, err := viewSecurityClause(node.Facets)
	if err != nil {
		return fmt.Errorf("clickhouse: view %q: %w", node.Name, err)
	}
	columns, err := plainViewColumns(node.Facets)
	if err != nil {
		return fmt.Errorf("clickhouse: view %q: %w", node.Name, err)
	}
	if err := chkey.RefuseQuotedNot(r.caps, "the column list of view "+node.Name, columns); err != nil {
		return err
	}
	r.w.WriteLinef("%s %s %s%sAS", statement, quoteTable(node.Name), columns, security)
	r.w.WriteLine(strings.TrimSpace(node.Body))
	r.w.WriteLine(";")
	return nil
}

func (r *Renderer) renderDropView(node *ast.DropViewNode) error {
	if !r.capabilities().Has(capability.Views) {
		r.notSupported("DROP VIEW", node.Name)
		return nil
	}
	if node.Cascade {
		return fmt.Errorf(
			"%w: clickhouse: DROP VIEW CASCADE is not supported",
			ptaherr.ErrUnsupportedFeature,
		)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, quoteTable(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateMaterializedView renders ClickHouse's materialized view, which
// stores its result in an inner table the server creates alongside it.
//
// The stored-versus-recomputed reading capability.MaterializedViews names was
// measured on 26.7.3.19: with a plain view and a materialized view over the
// same "SELECT count(*) AS c FROM users", an INSERT moved both to 1, and a
// following TRUNCATE TABLE users left the materialized view at 1 while the
// plain view fell back to 0. The materialized result survives the source rows,
// so it is stored.
//
// The storage clause is always written, although the server accepts a view
// without one. Measured on 26.7.3.19, it then stores `ENGINE = MergeTree ORDER
// BY tuple()`, the clause a view that declares no storage is written with, so
// the statement says what the server would choose instead of depending on a
// default. The common node carries no column list, so the renderer has no
// column to sort by unless the view states one.
//
// POPULATE is deliberately never written. It backfills the rows that already
// exist at creation time, and it is a one-shot argument to the statement
// rather than a property of the object: two views created with and without it
// report byte-identical as_select in system.tables, so nothing Ptah reads back
// could tell them apart or diff them.
//
// No refresh strategy is written. ClickHouse spells a scheduled refresh as
// "REFRESH EVERY|AFTER ..." inside the CREATE statement, which makes the
// schedule engine-native DDL a reader can observe and a diff can reconcile, so
// it is the ClickHouse owner's setting of the view rather than a value of the
// shared refresh_strategy attribute (stokaro/ptah#1625); the clause is written
// from that setting.
func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	if !r.capabilities().Has(capability.MaterializedViews) {
		r.notSupported("CREATE MATERIALIZED VIEW", node.Name)
		return nil
	}
	if strings.TrimSpace(node.Body) == "" {
		return fmt.Errorf(
			"%w: clickhouse: CREATE MATERIALIZED VIEW %q requires a non-empty body",
			ptaherr.ErrInvalidSchemaDiff,
			node.Name,
		)
	}
	if err := viewrefusal.Options(DialectName, "materialized view", node.Name, node.Options); err != nil {
		return err
	}
	if err := viewrefusal.Owner(DialectName, "materialized view", node.Name, node.Owner); err != nil {
		return err
	}
	if err := chkey.RefuseQuotedNot(r.caps, fmt.Sprintf("the body of materialized view %q", node.Name), node.Body); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The REFRESH clause sits between the name and the storage clause, which
	// is where the server prints it back (stokaro/ptah#1802). The schedule is
	// the ClickHouse owner's setting of the view; a view with none renders
	// without the clause.
	schedule, err := declaredRefresh(node.Facets)
	if err != nil {
		return fmt.Errorf("clickhouse: materialized view %q: %w", node.Name, err)
	}
	refresh := ""
	if schedule != nil {
		refresh = "REFRESH " + schedule.Clause() + " "
	}
	storage, err := r.viewStorageClause(node.Name, node.Facets)
	if err != nil {
		return err
	}
	security, err := viewSecurityClause(node.Facets)
	if err != nil {
		return fmt.Errorf("clickhouse: materialized view %q: %w", node.Name, err)
	}
	r.w.WriteLinef(
		"CREATE MATERIALIZED VIEW %s %s%s %sAS",
		quoteTable(node.Name),
		refresh,
		storage,
		security,
	)
	r.w.WriteLine(strings.TrimSpace(node.Body))
	r.w.WriteLine(";")
	return nil
}

// renderDropMaterializedView renders the drop as DROP VIEW.
//
// ClickHouse has no DROP MATERIALIZED VIEW: on 26.7.3.19 that spelling is
// "Syntax error: failed at position 6 (MATERIALIZED)" and the server's own
// list of what DROP accepts contains VIEW and not MATERIALIZED VIEW.
// DROP VIEW removes the materialized view and the inner table that stores its
// result together, and DROP VIEW IF EXISTS is accepted twice in a row.
func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	if !r.capabilities().Has(capability.MaterializedViews) {
		r.notSupported("DROP MATERIALIZED VIEW", node.Name)
		return nil
	}
	if node.Cascade {
		return fmt.Errorf(
			"%w: clickhouse: DROP MATERIALIZED VIEW CASCADE is not supported",
			ptaherr.ErrUnsupportedFeature,
		)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, quoteTable(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderRefreshMaterializedView stays a named diagnostic even where the create
// and drop arms emit.
//
// ClickHouse keeps a materialized view current by consuming inserts into its
// source table, so there is nothing for a manual refresh to do, and the
// statement does not exist: on 26.7.3.19 "REFRESH MATERIALIZED VIEW mv" is
// "Syntax error: failed at position 1 (REFRESH)". The server's refreshable
// materialized views are driven by a REFRESH EVERY clause on CREATE and by
// SYSTEM REFRESH VIEW, neither of which this node describes.
func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	r.notSupported("REFRESH MATERIALIZED VIEW", node.Name)
	return nil
}

func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	r.notSupported("CREATE TRIGGER", node.Name)
	return nil
}

func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	r.notSupported("DROP TRIGGER", node.Name)
	return nil
}

// The five role and privilege visitors live in rbac.go. ClickHouse has roles and
// grants, so they render SQL rather than a diagnostic; the syntax they render,
// and what it refuses, is documented there.

// renderObjectComment names a comment statement this dialect has no spelling
// of. COMMENT ON is the PostgreSQL family's, and only its planner emits the
// node, so a caller that builds one for this target is told what was left out.
func (r *Renderer) renderObjectComment(node *ast.ObjectCommentNode) error {
	r.notSupported("COMMENT ON "+string(node.Object), node.Name)
	return nil
}

// recordColumnOmissions applies the same checks to CREATE TABLE and ADD COLUMN.
func (r *Renderer) recordColumnOmissions(table string, column *ast.ColumnNode) {
	r.sink.RecordLostIdentity(renderdiag.ColumnName(table, column.Name), renderdiag.Identity{
		Generation: column.IdentityGeneration,
		Start:      column.IdentityStart,
		Increment:  column.IdentityIncrement,
		Options:    column.IdentityOptions,
	})
	// This target keeps none of the column properties. Two of them decide
	// what the database accepts rather than how it stores: a dropped UNIQUE
	// admits rows the author meant to exclude, and a column declared to
	// generate its own values generates none. Neither is refused, because a
	// schema written for several engines is expected to reach this one, and
	// #2983 widens the report without changing what render writes.
	r.sink.RecordLostColumnProperties(
		renderdiag.ColumnName(table, column.Name),
		renderdiag.ColumnProperties{
			Collate:               column.Collate,
			NotNullConstraintName: column.NotNullConstraintName,
			Unique:                column.Unique,
			AutoIncrement:         column.AutoInc,
		},
	)
}
