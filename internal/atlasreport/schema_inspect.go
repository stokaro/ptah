package atlasreport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"text/template"
	"text/template/parse"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemaproperties"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/chstated"
	"ptah.run/internal/dbmlrender"
	"ptah.run/internal/facetsplit"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemaviz"
	"ptah.run/internal/sqlscript"
)

// InspectRuntime provides feature reporting, source-property export,
// whole-schema SQL rendering and the HCL owners that write their objects from
// one explicit selection. Format adapters do not choose built-in targets.
type InspectRuntime interface {
	schemaext.ReportingRuntime
	renderer.SchemaService
	schemaproperties.Runtime
	coverage.Runtime
	hclext.Runtime
	sqlext.Runtime
}

type SchemaInspectReport struct {
	ctx         context.Context
	runtime     InspectRuntime
	db          *schemamodel.Database
	info        catalog.ServerInfo
	diagnostics io.Writer
	// databasePath is where the inspected database is, which the SQL format
	// names a YDB grant on the database itself by.
	databasePath string
	// omitAtlasRefusedBlocks renders HCL for the Atlas-compatible surface,
	// which leaves out the block types the pinned Atlas community binary
	// refuses to read where nothing in the document names them; see
	// [ptah.run/internal/atlashclrender.RenderInspectedForAtlasCLI].
	omitAtlasRefusedBlocks bool
	// compatibilityHCLFraming applies the Atlas-compatible single-document
	// frame independently of block omission: the Ptah generated-code marker is
	// absent and a nonempty HCL document ends in exactly one line feed.
	compatibilityHCLFraming bool
	// creationPlan is what the `sql` helper writes when it is set; see
	// [SchemaInspectReportOptions.CreationPlan].
	creationPlan func(context.Context) ([]SchemaChange, []int, error)
	// describeSchemas renders the schema itself -- CREATE SCHEMA, its comment,
	// its charset and collation -- into the SQL format. It is false when the
	// connection URL chose the scope rather than the run choosing it.
	//
	// The distinction is the pinned community binary v1.3.0's, measured on
	// PostgreSQL 17.10 against a database holding `public` and `extra`, counting
	// `CREATE SCHEMA` in `--format '{{ sql . }}'`:
	//
	//	plain URL                    2
	//	?search_path=public          0
	//	--schema public              1
	//	--schema public --schema extra   2
	//	MySQL 9.7, connected database    0
	//
	// So it is not "realm scope only": naming a schema explicitly renders it.
	// What that binary leaves out is the schema it was merely connected to. The
	// JSON format does list that schema (stokaro/ptah#1264), so the two surfaces
	// genuinely disagree and only the SQL one is gated here.
	describeSchemas bool
	Realm           atlasSchemaInspectJSONRealm `json:"-"`
}

// SchemaInspectReportOptions selects policies for one inspect report.
type SchemaInspectReportOptions struct {
	// OmitAtlasRefusedBlocks selects the Atlas-compatible HCL block policy.
	OmitAtlasRefusedBlocks bool
	// DescribeSchemas includes schema DDL in SQL output when the caller chose
	// its schema scope explicitly.
	DescribeSchemas bool
	// CompatibilityHCLFraming selects the Atlas-compatible single-document HCL
	// frame. It does not change which blocks the document contains.
	CompatibilityHCLFraming bool
	// CreationPlan, when set, is what the `sql` helper writes in place of the
	// rendered schema: the plan that creates the inspected schema on a new
	// database, each statement under the comment naming its change and on one
	// line unless the helper is given an indent, as [SchemaDiff.MarshalSQL]
	// writes a plan. Its second result is [SchemaDiffOptions.ExplainingLines]
	// for the changes. It is called only when a template calls the helper.
	CreationPlan func(context.Context) ([]SchemaChange, []int, error)
}

type atlasSchemaInspectJSONRealm struct {
	loss    *inspectJSONLoss
	Schemas []atlasSchemaInspectJSONSchema `json:"schemas,omitempty"`
}

// atlasSchemaInspectJSONSchema and atlasSchemaInspectJSONTable both carry their
// attributes AFTER their children, because that is where the pinned community
// binary v1.3.0 puts them. Measured on PostgreSQL 17 and MySQL 9.7:
//
//	{"name":"public","tables":[…],"comment":"standard public schema"}
//	{"name":"t","columns":[…],"comment":"table comment"}
//	{"name":"adv_dev","tables":[…],"charset":"utf8mb4","collate":"utf8mb4_0900_ai_ci"}
//
// Go emits object keys in field order, embedded fields included, so the field
// order here is the byte order of the document a consumer diffs.
type atlasSchemaInspectJSONSchema struct {
	loss   *inspectJSONLoss
	Name   string                        `json:"name"`
	Tables []atlasSchemaInspectJSONTable `json:"tables,omitempty"`
	atlasSchemaInspectJSONAttrs
}

type atlasSchemaInspectJSONTable struct {
	loss        *inspectJSONLoss
	Name        string                             `json:"name"`
	Columns     []atlasSchemaInspectJSONColumn     `json:"columns,omitempty"`
	Indexes     []atlasSchemaInspectJSONIndex      `json:"indexes,omitempty"`
	PrimaryKey  *atlasSchemaInspectJSONIndex       `json:"primary_key,omitempty"`
	ForeignKeys []atlasSchemaInspectJSONForeignKey `json:"foreign_keys,omitempty"`
	atlasSchemaInspectJSONAttrs
}

type atlasSchemaInspectJSONAttrs struct {
	Comment string `json:"comment,omitempty"`
	Charset string `json:"charset,omitempty"`
	Collate string `json:"collate,omitempty"`
}

type atlasSchemaInspectJSONColumn struct {
	loss *inspectJSONLoss
	Name string `json:"name"`
	Type string `json:"type,omitempty"`
	Null bool   `json:"null,omitempty"`
	atlasSchemaInspectJSONAttrs
}

type atlasSchemaInspectJSONIndex struct {
	loss   *inspectJSONLoss
	Name   string                            `json:"name,omitempty"`
	Unique bool                              `json:"unique,omitempty"`
	Parts  []atlasSchemaInspectJSONIndexPart `json:"parts,omitempty"`
}

type atlasSchemaInspectJSONIndexPart struct {
	Desc   bool   `json:"desc,omitempty"`
	Column string `json:"column,omitempty"`
	Expr   string `json:"expr,omitempty"`
}

type atlasSchemaInspectJSONForeignKey struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns,omitempty"`
	References struct {
		Table   string   `json:"table"`
		Columns []string `json:"columns,omitempty"`
	} `json:"references"`
}

// SchemaInspectFile is one output file planned by a split/write --format
// template. Path is slash-separated and relative to Dir; Dir is the output
// directory exactly as the template's write call named it.
type SchemaInspectFile struct {
	Dir  string
	Path string
	Data string
}

// SchemaInspectOutput is the explicit result of rendering one schema inspect
// format. Every inspect format — HCL, SQL, JSON, custom templates, Mermaid
// helpers, and split/write exports — flows through this one model: Text is
// what the CLI prints, Files are the write calls the template planned.
// Rendering is pure; the caller decides whether and how to apply Files.
type SchemaInspectOutput struct {
	Text  string
	Files []SchemaInspectFile
}

// RenderSchemaInspect executes the Atlas schema inspect --format template and
// returns the rendered text together with the planned file writes. It never
// touches the filesystem.
func RenderSchemaInspect(format string, report *SchemaInspectReport) (SchemaInspectOutput, error) {
	var files []SchemaInspectFile
	tmpl, err := newAtlasSchemaInspectTemplate(format, report, &files)
	if err != nil {
		return SchemaInspectOutput{}, err
	}
	var out strings.Builder
	if err := tmpl.Execute(&out, report); err != nil {
		return SchemaInspectOutput{}, atlasSchemaVerbTemplateWording.executeError(err)
	}
	return SchemaInspectOutput{Text: out.String(), Files: files}, nil
}

// NewSchemaInspectReport builds the report one schema inspect renders from.
//
// Options.OmitAtlasRefusedBlocks selects the Atlas-compatible HCL rendering, which
// leaves out the block types the pinned Atlas community binary refuses where
// nothing else in the document names them, and reports every decision on
// diagnostics. It is false on the native surface, which describes every
// construct Ptah models.
//
// Options.DescribeSchemas gates schema DDL out of the SQL format for a run whose scope
// came from the connection URL; see the field's own documentation.
func NewSchemaInspectReport(
	ctx context.Context,
	db *schemamodel.Database,
	schema *catalog.Database,
	info catalog.ServerInfo,
	diagnostics io.Writer,
	opts SchemaInspectReportOptions,
	runtime InspectRuntime,
) (*SchemaInspectReport, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	realm := atlasSchemaInspectJSON(schema, info)
	attachExtensionJSONLoss(&realm, db, schema, info, diagnostics)
	if err := attachFeatureJSONLoss(ctx, &realm, db, info, diagnostics, runtime); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &SchemaInspectReport{
		ctx:                     ctx,
		runtime:                 runtime,
		db:                      db,
		info:                    info,
		diagnostics:             diagnostics,
		databasePath:            schema.DatabasePath,
		omitAtlasRefusedBlocks:  opts.OmitAtlasRefusedBlocks,
		compatibilityHCLFraming: opts.CompatibilityHCLFraming,
		describeSchemas:         opts.DescribeSchemas,
		creationPlan:            opts.CreationPlan,
		Realm:                   realm,
	}, nil
}

func ValidateSchemaInspectTemplate(format string) error {
	var files []SchemaInspectFile
	_, err := newAtlasSchemaInspectTemplate(format, nil, &files)
	return err
}

// SchemaInspectTemplateFunctions returns the named functions referenced by a
// valid schema-inspect template. String literals, fields, variables, and text
// are not function references, so callers can apply a helper policy without
// substring matching authored template text.
func SchemaInspectTemplateFunctions(format string) ([]string, error) {
	var files []SchemaInspectFile
	tmpl, err := newAtlasSchemaInspectTemplate(format, nil, &files)
	if err != nil {
		return nil, err
	}
	functions := make(map[string]struct{})
	for _, associated := range tmpl.Templates() {
		if associated.Tree != nil {
			collectTemplateFunctions(associated.Tree.Root, functions)
		}
	}
	names := make([]string, 0, len(functions))
	for name := range functions {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func collectTemplateFunctions(node parse.Node, functions map[string]struct{}) {
	switch current := node.(type) {
	case *parse.ListNode:
		for _, child := range current.Nodes {
			collectTemplateFunctions(child, functions)
		}
	case *parse.ActionNode:
		collectTemplateFunctions(current.Pipe, functions)
	case *parse.PipeNode:
		for _, command := range current.Cmds {
			collectTemplateFunctions(command, functions)
		}
	case *parse.CommandNode:
		for _, argument := range current.Args {
			collectTemplateFunctions(argument, functions)
		}
	case *parse.IdentifierNode:
		functions[current.Ident] = struct{}{}
	case *parse.ChainNode:
		collectTemplateFunctions(current.Node, functions)
	case *parse.IfNode:
		collectTemplateBranch(&current.BranchNode, functions)
	case *parse.RangeNode:
		collectTemplateBranch(&current.BranchNode, functions)
	case *parse.WithNode:
		collectTemplateBranch(&current.BranchNode, functions)
	case *parse.TemplateNode:
		collectTemplateFunctions(current.Pipe, functions)
	}
}

func collectTemplateBranch(branch *parse.BranchNode, functions map[string]struct{}) {
	collectTemplateFunctions(branch.Pipe, functions)
	collectTemplateFunctions(branch.List, functions)
	if branch.ElseList != nil {
		collectTemplateFunctions(branch.ElseList, functions)
	}
}

func NormalizeSchemaInspectFormat(format string) (string, error) {
	trimmed := strings.TrimSpace(format)
	if trimmed == "" || trimmed == "hcl" {
		return "{{ $.MarshalHCL }}", nil
	}
	if trimmed == "sql" {
		return "{{ sql . }}", nil
	}
	if trimmed == "json" {
		return "{{ json . }}", nil
	}
	if trimmed == "dbml" {
		return "{{ dbml . }}", nil
	}
	return format, nil
}

// newAtlasSchemaInspectTemplate parses the --format template with split/write
// bound to this render: split groups against the report's default schema and
// write appends planned files to files instead of touching the filesystem.
// report may be nil for parse-only validation.
func newAtlasSchemaInspectTemplate(
	format string,
	report *SchemaInspectReport,
	files *[]SchemaInspectFile,
) (*template.Template, error) {
	return parseSchemaInspectTemplate(format, schemaInspectTemplateFuncs(report, files))
}

func parseSchemaInspectTemplate(format string, funcs template.FuncMap) (*template.Template, error) {
	wording := atlasSchemaVerbTemplateWording
	tmpl, err := template.New(wording.name).Funcs(funcs).Parse(format)
	if err != nil {
		return nil, wording.parseError(err)
	}
	return tmpl, nil
}

// schemaInspectTemplateFuncs is every helper a `schema inspect` template may
// call: the community binary's, and `dbml`, which is Ptah's alone.
func schemaInspectTemplateFuncs(report *SchemaInspectReport, files *[]SchemaInspectFile) template.FuncMap {
	return template.FuncMap{
		"base64url": atlasSchemaInspectBase64URL,
		"hcl":       atlasSchemaInspectHCL,
		"json":      atlasTemplateJSON,
		"mermaid":   atlasSchemaInspectMermaid,
		"dbml":      atlasSchemaInspectDBML,
		"sql":       atlasSchemaInspectSQL,
		"split":     report.split,
		"write": func(args ...any) (string, error) {
			return atlasSchemaInspectWrite(files, args...)
		},
	}
}

// ValidateCompatSchemaInspectTemplate parses a `ptah-compat schema inspect`
// template with the helpers the community binary defines there, and `dbml` as
// well when [TemplateExtensionsEnvVar] is on. Measured on v1.3.0 against
// PostgreSQL 18, `{{ dbml . }}` exits 1 there with `parse log format: template:
// format:1: function "dbml" not defined`, before the database is read. It
// resolves the variable whatever the template is.
func ValidateCompatSchemaInspectTemplate(format string) error {
	extended, err := ResolveTemplateExtensions()
	if err != nil {
		return err
	}
	var files []SchemaInspectFile
	funcs := schemaInspectTemplateFuncs(nil, &files)
	if !extended {
		delete(funcs, "dbml")
	}
	_, err = parseSchemaInspectTemplate(format, funcs)
	return err
}

// defaultSchemaName resolves the schema that owns unqualified objects for
// split grouping. It is nil-safe so template validation can parse formats
// without a report.
// coverageVocabulary is the coverage kinds the report's runtime accepts, or
// the common kinds alone for a report built without one.
func (r *SchemaInspectReport) coverageVocabulary() coverage.Vocabulary {
	if r == nil || r.runtime == nil {
		return coverage.Vocabulary{}
	}
	return r.runtime.CoverageVocabulary()
}

// hclOwners is the HCL owners of the report's runtime, whose header records
// splitting transports without adding common claims, or none for a report
// built without one.
func (r *SchemaInspectReport) hclOwners() hclext.Set {
	if r == nil || r.runtime == nil {
		return hclext.Set{}
	}
	return r.runtime.HCL()
}

func (r *SchemaInspectReport) readsSQLHeader(kind coverage.Kind) bool {
	return r != nil && r.runtime != nil && r.runtime.SQL().ReadsHeader(r.info.Dialect, kind)
}

func (r *SchemaInspectReport) defaultSchemaName() string {
	if r == nil {
		return ""
	}
	return atlasSchemaInspectSchemaName("", r.info)
}

func (r *SchemaInspectReport) MarshalHCL() (string, error) {
	if err := r.requireStated("an HCL schema"); err != nil {
		return "", err
	}
	rendered, err := r.renderHCL()
	if err != nil {
		return "", fmt.Errorf("render HCL schema: %w", err)
	}
	for _, diagnostic := range rendered.Diagnostics {
		_ = rundiag.Warn(r.ctx, r.diagnostics, hclCategory(diagnostic), hclRecord(diagnostic))
	}
	document := string(rendered.Data)
	if r.compatibilityHCLFraming {
		document = FrameCompatibilityHCL(document)
	}
	return document, nil
}

// hclCategory is the run category of an HCL rendering diagnostic: a block the
// Atlas community CLI refuses, omitted or kept, or a detail the document leaves
// out. Every diagnostic the renderer raises is a warning.
func hclCategory(diagnostic atlashclrender.Diagnostic) *rundiag.Category {
	switch diagnostic.AtlasBlock {
	case atlashclrender.AtlasBlockOmitted:
		return rundiag.AtlasOmittedBlocks
	case atlashclrender.AtlasBlockKept:
		return rundiag.AtlasKeptBlocks
	default:
		return rundiag.HCLLosses
	}
}

// hclRecord is the run record of an HCL rendering diagnostic. It is keyed by
// its whole text, so a document rendered twice in one run, or a role whose
// grants each raise the same diagnostic, counts it once.
func hclRecord(diagnostic atlashclrender.Diagnostic) rundiag.Record {
	attrs := []slog.Attr{slog.String("path", diagnostic.Path), slog.String("message", diagnostic.Message)}
	if diagnostic.AtlasBlock == atlashclrender.AtlasBlockOmitted {
		attrs = append(attrs, slog.String("variable", atlashclrender.KeepAtlasRefusedBlocksEnvVar))
	}
	return rundiag.Record{
		Key:   diagnostic.Path + "\x00" + diagnostic.Message,
		Line:  diagnostic.Path + ": " + diagnostic.Message,
		Attrs: attrs,
	}
}

// FrameCompatibilityHCL removes only Ptah's generated-code marker and its
// empty separator line, when present, then gives nonempty HCL exactly one
// trailing line feed. Coverage directives remain at the start of the document.
func FrameCompatibilityHCL(document string) string {
	document, removedMarker := strings.CutPrefix(document, atlashclrender.GeneratedCodeMarker+"\n")
	if removedMarker {
		document = strings.TrimPrefix(document, "\n")
	}
	if document == "" {
		return ""
	}
	return strings.TrimRight(document, "\n") + "\n"
}

// renderHCL picks the rendering the surface asked for. Only the HCL output is
// split this way: what the compatibility surface omits, it omits because the
// binary it stands in for cannot PARSE the block, and that is a question only
// the HCL document raises. SQL output is read by a database.
func (r *SchemaInspectReport) renderHCL() (atlashclrender.Result, error) {
	db, err := r.hclSource()
	if err != nil {
		return atlashclrender.Result{}, err
	}
	if r.omitAtlasRefusedBlocks {
		return atlashclrender.RenderInspectedForAtlasCLI(db, r.defaultSchemaName(), r.hclOptions())
	}
	return atlashclrender.RenderInspected(db, r.defaultSchemaName(), r.hclOptions())
}

// hclOptions writes the document for the inspected target: its column types,
// and the owners' blocks scoped to it without a dialect selector.
func (r *SchemaInspectReport) hclOptions() atlashclrender.Options {
	return atlashclrender.Options{HCL: r.runtime.HCL(), CoverageVocabulary: r.coverageVocabulary(), Dialect: r.info.Dialect, AtlasConstraints: r.compatibilityHCLFraming,
		Target: r.info.Dialect}
}

// hclSource exports typed table and index settings as the platform properties
// HCL can carry, so a ClickHouse skipping index keeps its type and granularity
// in the document. A model without a source-property codec stays a facet, and
// the renderer reports it as a loss rather than writing a partial block. The
// table and index facets an HCL owner writes or reports are set aside first:
// the encoder refuses every table while one facet has no property spelling,
// and every YDB table read holds column families beside any TTL it has. A YDB
// index's partitioning is set aside for the same reason.
func (r *SchemaInspectReport) hclSource() (*schemamodel.Database, error) {
	if r.db == nil || r.info.Dialect == "" {
		return r.db, nil
	}
	db, written := facetsplit.SetAside(r.db, r.runtime.HCL().Encodes)
	db, writtenIndexes := facetsplit.SetAsideIndexes(db, r.runtime.HCL().Encodes)
	for _, encode := range []func(context.Context, *schemamodel.Database, string, schemaproperties.Runtime) (*schemamodel.Database, error){
		schemaproperties.EncodeTables, schemaproperties.EncodeIndexes,
	} {
		encoded, err := encode(r.ctx, db, r.info.Dialect, r.runtime)
		switch {
		case errors.Is(err, ptaherr.ErrUnsupportedFeature):
			continue
		case err != nil:
			return nil, err
		}
		db = encoded
	}
	db, err := facetsplit.RestoreIndexes(db, writtenIndexes)
	if err != nil {
		return nil, err
	}
	return facetsplit.Restore(db, written)
}

// sqlSource is the database the SQL format renders, which is the inspected one
// minus the schema rows when the run did not choose its own scope.
//
// Dropping the rows here rather than never reading them keeps the JSON and HCL
// formats seeing everything the reader described: the schema row an empty
// database needs in JSON (stokaro/ptah#1264) is the same row that would put a
// `CREATE SCHEMA` in front of SQL output the pinned binary emits without one.
//
// The copy is shallow on purpose -- only the Schemas slice header is replaced,
// and nothing downstream writes through it.
func (r *SchemaInspectReport) sqlSource() *schemamodel.Database {
	if r.describeSchemas || r.db == nil || len(r.db.Schemas) == 0 {
		return r.db
	}
	source := *r.db
	source.Schemas = nil
	return &source
}

// MarshalSQL is the `sql` helper: the creation plan where
// [SchemaInspectReportOptions.CreationPlan] is set, and the rendered schema
// otherwise. An indent argument lays each statement out with it.
func (r *SchemaInspectReport) MarshalSQL(indent ...string) (string, error) {
	if len(indent) > 1 {
		return "", fmt.Errorf("unexpected number of arguments: %d", len(indent))
	}
	if err := r.requireStated("a SQL document"); err != nil {
		return "", err
	}
	if r.creationPlan != nil {
		changes, explaining, err := r.creationPlan(r.ctx)
		if err != nil {
			return "", fmt.Errorf("plan SQL: %w", err)
		}
		plan, err := NewSchemaDiff(SchemaDiffOptions{Dialect: r.info.Dialect, Changes: changes, ExplainingLines: explaining}).MarshalSQL(indent...)
		if err != nil {
			return "", err
		}
		// The plan describes what the rendered schema describes, so it
		// carries the same record: without it, an export of a read that left
		// the ClickHouse row policies out declares none, and applying it
		// drops every policy the server holds.
		header, err := r.sqlCoverageHeader()
		if err != nil {
			return "", err
		}
		return header + plan, nil
	}
	// The SQL is printed and run later, on a session nobody knows yet, so it
	// is written for the default sql_mode; see [backslashmode.ForLater].
	rendered, err := renderer.RenderSchema(r.ctx, r.runtime, renderer.SchemaRequest{
		Target: r.info.Dialect, Schema: r.sqlSource(), Capabilities: backslashmode.ForLater(r.info.Capabilities),
		Identifiers: r.info.IdentifierSemantics, DatabasePath: r.databasePath,
	})
	if err != nil {
		return "", fmt.Errorf("render SQL: %w", err)
	}
	header, err := r.sqlCoverageHeader()
	if err != nil {
		return "", err
	}
	sql := statementLines(r.info.Dialect, rendered.Statements)
	if sql == "" || len(indent) == 0 || indent[0] == "" {
		return header + sql, nil
	}
	return header + indentSQL(r.info.Dialect, sql, indent[0]), nil
}

// requireStated refuses a document of format, which states every skipping
// index and every refresh schedule, when the read could not establish either
// ([chstated]): the document would write the part as absent, and a plan from
// it would remove the part from the database.
func (r *SchemaInspectReport) requireStated(format string) error {
	return chstated.Require(r.db.FeatureCoverage, format, chstated.Schedules, chstated.Indexes)
}

// sqlCoverageHeader is the document's record of what it does not describe, as
// `--` directives, which the SQL schema reader reads back
// ([ptah.run/core/coverage]): the common records, then the entries the owners
// of the dialect write for their own models ([sqlext.Set.Limits]). The HCL
// document carries the same record. Left
// out of the SQL, a role the read could not describe, such as a MySQL role on
// a host other than %, is gone from the file without a word, and a plan from
// the file reads the silence as complete.
func (r *SchemaInspectReport) sqlCoverageHeader() (string, error) {
	source := r.sqlSource()
	if source == nil {
		return "", nil
	}
	documented, err := atlashclrender.DocumentedLimits(source.NotDescribed, r.coverageVocabulary())
	if err != nil {
		return "", fmt.Errorf("render SQL: %w", err)
	}
	directives := documented.Directives()
	if r.runtime != nil {
		owned, err := r.runtime.SQL().Limits(r.info.Dialect, source.FeatureCoverage)
		if err != nil {
			return "", fmt.Errorf("render SQL: %w", err)
		}
		for _, entry := range owned {
			directives = append(directives, entry.Directive())
		}
	}
	return coverageHeader(directives, sqlCommentPrefix), nil
}

// statementLines writes each statement on lines of its own, each ending the
// batch of dialect ([sqlscript.WithBatchEnd]). A built-in renderer ends a
// statement with a newline and a provider's statement ends at its semicolon,
// so joining them as written would run one provider statement into the next.
//
// SQL Server is the dialect with batches: a CREATE VIEW, TRIGGER, PROCEDURE
// or FUNCTION must open its batch, so without GO the document fails where it
// runs, and the SQL schema reader takes the statements after a view into it.
func statementLines(dialect string, statements []string) string {
	var out strings.Builder
	for _, statement := range statements {
		statement = sqlscript.WithBatchEnd(dialect, statement)
		out.WriteString(statement)
		if !strings.HasSuffix(statement, "\n") {
			out.WriteString("\n")
		}
	}
	return out.String()
}

func (r *SchemaInspectReport) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.Realm)
}

func atlasSchemaInspectHCL(report *SchemaInspectReport) (string, error) {
	return report.MarshalHCL()
}

func atlasSchemaInspectSQL(report *SchemaInspectReport, indent ...string) (string, error) {
	return report.MarshalSQL(indent...)
}

// marshalDBML writes the inspected schema as DBML. It is the `dbml` helper
// rather than a method a template can read, because the community binary's
// report has no such method: `{{ .MarshalDBML }}` would render here and fail
// there.
//
// It reads the same source MarshalSQL does, so the two formats describe one
// inspection rather than two.
//
// Today that choice is unobservable and is made anyway. [sqlSource] differs
// from r.db in exactly one way -- it drops the schema rows where SQL drops them
// -- and dbmlrender never reads them, because DBML has no schema declaration.
// So a mutant swapping one for the other survives, and no fixture can separate
// them; it is an equivalent branch rather than an untested one. It stays
// sqlSource because the day DBML learns to name a schema is the day the two
// formats would otherwise start describing different databases, and the reason
// to pick the right source is strongest while nothing forces it.
//
// What DBML cannot carry is reported on the diagnostics writer, one warning per
// entry in [dbmlrender.Result.Omitted], as MarshalHCL reports its own
// diagnostics. Never into the document: a warning written there would be part
// of the artifact. Without the warnings the export reads as a complete
// description of the database when it is not (stokaro/ptah#3917).
func (r *SchemaInspectReport) marshalDBML() (string, error) {
	// DBML leaves materialized views out, and says so, so only the indexes
	// it writes need the read to have established them.
	if err := chstated.Require(r.db.FeatureCoverage, "a DBML document", chstated.Indexes); err != nil {
		return "", err
	}
	rendered, err := dbmlrender.Render(r.ctx, r.sqlSource(), dbmlrender.Options{Target: r.info.Dialect}, r.runtime)
	if err != nil {
		return "", fmt.Errorf("render DBML: %w", err)
	}
	if r.diagnostics != nil {
		for _, warning := range rendered.Warnings() {
			fmt.Fprintln(r.diagnostics, warning)
		}
	}
	return rendered.DBML, nil
}

func atlasSchemaInspectDBML(report *SchemaInspectReport, _ ...string) (string, error) {
	return report.marshalDBML()
}

func atlasSchemaInspectMermaid(report *SchemaInspectReport, _ ...string) (string, error) {
	out, err := schemaviz.Render(report.db, schemaviz.Options{
		Format:         schemaviz.FormatMermaid,
		IncludeColumns: true,
	})
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func atlasSchemaInspectBase64URL(value any) string {
	return strings.NewReplacer("+", "-", "/", "_", "=", "").Replace(atlasTemplateString(value))
}

// atlasSchemaInspectJSON builds the realm document.
//
// The schema list comes from the schemas the reader described, NOT from the
// tables it found. Deriving it from tables made a schema disappear the moment
// it held none: an empty database rendered as `{}` where the pinned community
// binary v1.3.0 renders `{"schemas":[{"name":"public","comment":"standard
// public schema"}]}` — measured on PostgreSQL 17, and the same on SQLite with
// `main` and on MySQL 9.7 with the connected database (stokaro/ptah#1264).
//
// Tables still contribute their schema, so a reader that describes no schemas
// keeps rendering what it did before rather than losing its tables to a
// missing row.
//
// The connected schema is deliberately NOT seeded here. Seeding it would close
// the empty-database cell on its own, and it was measured reopening two shapes
// that already matched: `--schema extra` on a realm PostgreSQL URL gained a
// second, empty `{"name":"public"}` entry the binary never prints, and
// `--schema nosuch` answered `{"schemas":[{"name":"public"}]}` where that
// binary answers `{}`. Which schemas exist is the reader's answer, not the
// connection's; see [ptah.run/internal/schemaselection].
func atlasSchemaInspectJSON(schema *catalog.Database, info catalog.ServerInfo) atlasSchemaInspectJSONRealm {
	schemasByName := make(map[string]*atlasSchemaInspectJSONSchema)
	indexesByTable := atlasSchemaInspectIndexesByTable(schema.Indexes)
	constraintsByTable := atlasSchemaInspectConstraintsByTable(schema.Constraints)
	for _, described := range schema.Schemas {
		jsonSchema := atlasSchemaInspectSchemaForName(schemasByName, described.Name)
		jsonSchema.atlasSchemaInspectJSONAttrs = atlasSchemaInspectJSONAttrs{
			Comment: described.Comment,
			Charset: described.Charset,
			Collate: described.Collate,
		}
	}
	for _, table := range schema.Tables {
		schemaName := atlasSchemaInspectSchemaName(table.Schema, info)
		jsonSchema := atlasSchemaInspectSchemaForName(schemasByName, schemaName)
		jsonSchema.Tables = append(jsonSchema.Tables, atlasSchemaInspectTable(table, indexesByTable, constraintsByTable))
	}
	names := make([]string, 0, len(schemasByName))
	for name := range schemasByName {
		names = append(names, name)
	}
	slices.Sort(names)

	realm := atlasSchemaInspectJSONRealm{Schemas: make([]atlasSchemaInspectJSONSchema, 0, len(names))}
	for _, name := range names {
		jsonSchema := schemasByName[name]
		slices.SortFunc(jsonSchema.Tables, func(a, b atlasSchemaInspectJSONTable) int {
			return strings.Compare(a.Name, b.Name)
		})
		realm.Schemas = append(realm.Schemas, *jsonSchema)
	}
	return realm
}

func atlasSchemaInspectSchemaForName(
	schemas map[string]*atlasSchemaInspectJSONSchema,
	name string,
) *atlasSchemaInspectJSONSchema {
	if schema, ok := schemas[name]; ok {
		return schema
	}
	schema := &atlasSchemaInspectJSONSchema{Name: name}
	schemas[name] = schema
	return schema
}

func atlasSchemaInspectTable(
	table catalog.Table,
	indexesByTable map[string][]catalog.Index,
	constraintsByTable map[string][]catalog.Constraint,
) atlasSchemaInspectJSONTable {
	// A MySQL table's charset and collation are listed whether or not they
	// differ from its schema's, as the pinned community binary v1.3.0 lists
	// them in JSON, measured on MySQL 8.4. Only HCL leaves a restated one to
	// the schema block.
	jsonTable := atlasSchemaInspectJSONTable{
		Name: table.Name,
		atlasSchemaInspectJSONAttrs: atlasSchemaInspectJSONAttrs{
			Comment: table.Comment,
			Charset: table.Charset,
			Collate: table.Collate,
		},
	}
	columnNames := make(map[string]bool, len(table.Columns))
	for _, column := range table.Columns {
		columnNames[column.Name] = true
		jsonTable.Columns = append(jsonTable.Columns, atlasSchemaInspectColumn(column))
	}
	// A UNIQUE constraint whose backing index the reader already reported is one
	// index, not two. SQLite reports both: `pragma index_list` names the implicit
	// `sqlite_autoindex_<table>_<n>` and the constraint carries that same name, so
	// `CREATE TABLE t (…, a TEXT UNIQUE, b TEXT UNIQUE, …)` printed five indexes
	// where the pinned community binary v1.3.0 printed three, each autoindex
	// listed twice (stokaro/ptah#1235 finding 6.2). The constraint branch still
	// has to run for readers that report a UNIQUE constraint with no index row of
	// its own, which is why the duplicate is dropped by name here rather than by
	// deleting the branch.
	indexNames := make(map[string]struct{}, len(indexesByTable[table.QualifiedName()]))
	for _, index := range indexesByTable[table.QualifiedName()] {
		jsonIndex := atlasSchemaInspectIndex(index, columnNames)
		if index.IsPrimary {
			jsonTable.PrimaryKey = atlasSchemaInspectPrimaryKey(jsonIndex.Parts)
			continue
		}
		indexNames[jsonIndex.Name] = struct{}{}
		jsonTable.Indexes = append(jsonTable.Indexes, jsonIndex)
	}
	for _, constraint := range constraintsByTable[table.QualifiedName()] {
		switch strings.ToUpper(constraint.Type) {
		case "PRIMARY KEY":
			if jsonTable.PrimaryKey == nil {
				jsonTable.PrimaryKey = atlasSchemaInspectPrimaryKey(atlasSchemaInspectConstraintIndexParts(constraint))
			}
		case "UNIQUE":
			jsonIndex := atlasSchemaInspectUniqueConstraintIndex(constraint)
			if _, alreadyReported := indexNames[jsonIndex.Name]; alreadyReported {
				continue
			}
			indexNames[jsonIndex.Name] = struct{}{}
			jsonTable.Indexes = append(jsonTable.Indexes, jsonIndex)
		case "FOREIGN KEY":
			jsonTable.ForeignKeys = append(jsonTable.ForeignKeys, atlasSchemaInspectForeignKey(constraint))
		}
	}
	return jsonTable
}

func atlasSchemaInspectColumn(column catalog.Column) atlasSchemaInspectJSONColumn {
	columnType := atlasSchemaInspectColumnType(column)
	// The character set is the MySQL owner's observation; the document
	// carries it as the column's charset attribute. The collation is the one
	// the column compares with, inherited ones included, which is what the
	// pinned community binary prints there on MySQL, MariaDB and PostgreSQL.
	settings, _, _ := mysqlschema.Settings(column.Facets)
	return atlasSchemaInspectJSONColumn{
		Name: column.Name,
		Type: columnType,
		Null: strings.EqualFold(column.IsNullable, "YES"),
		atlasSchemaInspectJSONAttrs: atlasSchemaInspectJSONAttrs{
			Charset: settings.Charset,
			Collate: column.EffectiveCollate,
		},
	}
}

// atlasSchemaInspectColumnType spells a column's type the way the pinned
// community binary v1.3.0 spells it in `schema inspect --format '{{ json . }}'`.
//
// A domain column is the one place where DataType is not that spelling:
// information_schema reports the domain's BASE type there and puts the domain
// in domain_name, so a column of `positive` printed as "integer" and lost the
// domain's CHECK with it. Measured on PostgreSQL 17.10, both against the same
// database:
//
//	column of domain positive   binary: "positive"       Ptah before: "integer"
//	column of doms.positive     binary: "doms.positive"  Ptah before: "integer"
//	column of varchar(100)[]    binary: "ARRAY"          Ptah:        "ARRAY"
//
// The array row is why this reads DomainName rather than FormattedType, which
// both kinds of column fill: preferring FormattedType outright would print
// "character varying(100)[]" where the binary prints "ARRAY" and trade one
// disagreement for another. See stokaro/ptah#1242.
func atlasSchemaInspectColumnType(column catalog.Column) string {
	if column.DomainName != "" && column.FormattedType != "" {
		return column.FormattedType
	}
	if column.ColumnType != "" {
		return column.ColumnType
	}
	return column.DataType
}

func atlasSchemaInspectIndex(index catalog.Index, columnNames map[string]bool) atlasSchemaInspectJSONIndex {
	parts := atlasSchemaInspectIndexParts(index, columnNames)
	return atlasSchemaInspectJSONIndex{
		Name:   index.Name,
		Unique: index.IsUnique,
		Parts:  parts,
	}
}

// atlasSchemaInspectIndexParts prefers the reader's structured key parts over
// the flat Columns list.
//
// Columns is a list of names and cannot say that a key is descending, so this
// output dropped the direction of every index. Measured against the pinned
// community binary v1.3.0 on PostgreSQL 17.10, for
// CREATE INDEX i_desc ON t (a DESC) it prints
// `{"desc": true, "column": "a"}` where Ptah printed `{"column": "a"}`.
//
// A flat index part can name a column that contains spaces or parentheses.
// Consult the table before treating that name as an expression.
func atlasSchemaInspectIndexParts(index catalog.Index, columnNames map[string]bool) []atlasSchemaInspectJSONIndexPart {
	if len(index.Parts) == 0 {
		parts := make([]atlasSchemaInspectJSONIndexPart, 0, len(index.Columns))
		for _, column := range index.Columns {
			part := atlasSchemaInspectJSONIndexPart{Column: column}
			if !columnNames[column] && strings.ContainsAny(column, "() ") {
				part = atlasSchemaInspectJSONIndexPart{Expr: column}
			}
			parts = append(parts, part)
		}
		return parts
	}
	parts := make([]atlasSchemaInspectJSONIndexPart, 0, len(index.Parts))
	for _, part := range index.Parts {
		parts = append(parts, atlasSchemaInspectStructuredIndexPart(part))
	}
	return parts
}

// atlasSchemaInspectStructuredIndexPart maps one structured key part. Unlike
// the string form below it never has to guess whether a key is an expression:
// the reader already established that from pg_index.indkey, so a column
// literally named "lower(name)" stays a column here.
func atlasSchemaInspectStructuredIndexPart(
	part catalog.IndexPart,
) atlasSchemaInspectJSONIndexPart {
	if part.Expr != "" {
		return atlasSchemaInspectJSONIndexPart{Desc: part.Desc, Expr: part.Expr}
	}
	return atlasSchemaInspectJSONIndexPart{Desc: part.Desc, Column: part.Name}
}

func atlasSchemaInspectUniqueConstraintIndex(constraint catalog.Constraint) atlasSchemaInspectJSONIndex {
	return atlasSchemaInspectJSONIndex{
		Name:   constraint.Name,
		Unique: true,
		Parts:  atlasSchemaInspectConstraintIndexParts(constraint),
	}
}

func atlasSchemaInspectPrimaryKey(parts []atlasSchemaInspectJSONIndexPart) *atlasSchemaInspectJSONIndex {
	return &atlasSchemaInspectJSONIndex{Parts: parts}
}

func atlasSchemaInspectConstraintIndexParts(
	constraint catalog.Constraint,
) []atlasSchemaInspectJSONIndexPart {
	columns := constraint.ColumnNamesOrDefault()
	parts := make([]atlasSchemaInspectJSONIndexPart, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, atlasSchemaInspectJSONIndexPart{Column: column})
	}
	return parts
}

// atlasSchemaInspectForeignKey is the JSON of one foreign key. A key that
// references a table of its own schema names the table alone, as the pinned
// community binary v1.3.0 names it: measured on PostgreSQL 18.6 for `app.x`
// referencing `app.u`, and on MySQL 8.4.11 for `r5.x` referencing `r5.u` read
// as a whole server, it writes `"table":"u"`. A key that references another
// schema keeps that schema, which the community binary drops, so the document
// still says which table it is.
func atlasSchemaInspectForeignKey(constraint catalog.Constraint) atlasSchemaInspectJSONForeignKey {
	foreignKey := atlasSchemaInspectJSONForeignKey{
		Name:    constraint.Name,
		Columns: constraint.ColumnNamesOrDefault(),
	}
	foreignKey.References.Table = constraint.QualifiedForeignTableName()
	if constraint.ForeignTable != nil && constraint.ForeignSchema == constraint.Schema {
		foreignKey.References.Table = *constraint.ForeignTable
	}
	foreignKey.References.Columns = constraint.ForeignColumnsOrDefault()
	return foreignKey
}

func atlasSchemaInspectIndexesByTable(indexes []catalog.Index) map[string][]catalog.Index {
	byTable := make(map[string][]catalog.Index)
	for _, index := range indexes {
		byTable[index.QualifiedTableName()] = append(byTable[index.QualifiedTableName()], index)
	}
	return byTable
}

func atlasSchemaInspectConstraintsByTable(
	constraints []catalog.Constraint,
) map[string][]catalog.Constraint {
	byTable := make(map[string][]catalog.Constraint)
	for _, constraint := range constraints {
		byTable[constraint.QualifiedTableName()] = append(byTable[constraint.QualifiedTableName()], constraint)
	}
	return byTable
}

func atlasSchemaInspectSchemaName(schema string, info catalog.ServerInfo) string {
	if schema != "" {
		return schema
	}
	if info.Schema != "" {
		return info.Schema
	}
	return atlasFacts.Get(info.Dialect).schema
}
