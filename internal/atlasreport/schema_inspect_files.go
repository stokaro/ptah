package atlasreport

import (
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/zclconf/go-cty/cty"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"

	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/tableref"
	"ptah.run/internal/uniquename"
)

// Split modes mirror the documented Atlas schema inspect split strategies:
// one file per database object grouped by schema and object type (the
// default), one file per schema, or one file per object type.
const (
	splitModeObject = "object"
	splitModeSchema = "schema"
	splitModeType   = "type"
)

// splitFallbackSchema owns unqualified objects when the report cannot name a
// default schema.
const splitFallbackSchema = "main"

type schemaInspectArchive struct {
	Files []schemaInspectArchiveFile
}

func (a schemaInspectArchive) MarshalJSON() ([]byte, error) {
	return json.Marshal(a.String())
}

type schemaInspectArchiveFile struct {
	Path string
	Data string
}

func (a schemaInspectArchive) String() string {
	var out strings.Builder
	for _, file := range a.Files {
		fmt.Fprintf(&out, "-- %s --\n", file.Path)
		out.WriteString(file.Data)
		if !strings.HasSuffix(file.Data, "\n") {
			out.WriteString("\n")
		}
	}
	return out.String()
}

func (r *SchemaInspectReport) split(args ...any) (schemaInspectArchive, error) {
	opts, input, err := atlasSchemaInspectSplitArgs(args...)
	if err != nil {
		return schemaInspectArchive{}, err
	}
	opts.DefaultSchema = r.defaultSchemaName()
	if r != nil {
		opts.Dialect = r.info.Dialect
	}
	if opts.DefaultSchema == "" {
		opts.DefaultSchema = splitFallbackSchema
	}

	hclArchive, hclErr := splitSchemaInspectHCL(input, opts.withDefaultExtension(".hcl"))
	if hclErr == nil && len(hclArchive.Files) > 0 {
		owners := r.hclOwners()
		directives, err := splitCoverageDirectives(input, r.coverageVocabulary(), owners.SplitRecognizes, owners)
		if err != nil {
			return schemaInspectArchive{}, fmt.Errorf("split schema output: %w", err)
		}
		hclArchive = withCoverageHeaders(hclArchive, directives, hclCommentPrefix)
		if err := validateUniqueSchemaInspectArchivePaths(hclArchive); err != nil {
			return schemaInspectArchive{}, err
		}
		return hclArchive, nil
	}

	directives, err := splitCoverageDirectives(input, r.coverageVocabulary(), r.readsSQLHeader, hclext.Set{})
	if err != nil {
		return schemaInspectArchive{}, fmt.Errorf("split schema output: %w", err)
	}
	sqlArchive, err := splitSchemaInspectSQL(withoutCoverageDirectives(input), opts.withDefaultExtension(".sql"))
	if err != nil {
		return schemaInspectArchive{}, err
	}
	sqlArchive = withCoverageHeaders(sqlArchive, directives, sqlCommentPrefix)
	if err := validateUniqueSchemaInspectArchivePaths(sqlArchive); err != nil {
		return schemaInspectArchive{}, err
	}
	return sqlArchive, nil
}

// withoutCoverageDirectives removes only the leading coverage comments before
// the SQL splitter attaches comments to statements. The archive adds the
// validated directives to every member. A retained original would declare a
// named coverage exception twice in the member holding the first statement.
func withoutCoverageDirectives(input string) string {
	var out strings.Builder
	for input != "" {
		line, rest, newline := strings.Cut(input, "\n")
		if strings.TrimSpace(line) != "" {
			comment, directive := false, false
			for body := range coverage.HeaderComments(line) {
				comment = true
				directive = strings.HasPrefix(body, coverage.DirectiveMarker)
			}
			if !comment {
				out.WriteString(input)
				break
			}
			if directive {
				input = rest
				continue
			}
		}
		out.WriteString(line)
		if newline {
			out.WriteByte('\n')
		}
		input = rest
	}
	return out.String()
}

// splitCoverageDirectives transports validated owner records without adding
// them to the common coverage set. Reason, provenance, and exact names survive
// even though the splitter does not interpret their schema semantics. Which
// entries belong to an owner depends on the source format. HCL owners may
// restate coverage from a captured header through [hclext.HeaderSplitter].
func splitCoverageDirectives(input string, vocabulary coverage.Vocabulary, recognizes func(coverage.Kind) bool, owners hclext.Set) ([]string, error) {
	var directives []string
	var owned []coverage.Object
	common, err := coverage.DecodeHeader(input, vocabulary, func(object coverage.Object) (bool, error) {
		if !recognizes(object.Kind) {
			return false, nil
		}
		directives = append(directives, object.Directive())
		owned = append(owned, object)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	restated, err := owners.SplitRestate(schemaext.CoverageHeaderBodies(input), owned)
	if err != nil {
		return nil, err
	}
	directives = append(directives, restated...)
	directives = append(directives, common.Directives()...)
	slices.Sort(directives)
	return slices.Compact(directives), nil
}

// Comment spellings the split archive writes its coverage header with. HCL
// accepts `//`, SQL accepts `--`, and [ptah.run/core/coverage] reads both.
const (
	hclCommentPrefix = "//"
	sqlCommentPrefix = "--"
)

// withCoverageHeaders prefixes the document's coverage record onto EVERY member
// of a split archive.
//
// Every member, not the first one, because a split archive is not read back as
// an archive: `write` drops the members on the filesystem and the next process
// is handed one of them by path. `schema apply --to file://out/public.hcl`
// reads that file and nothing else, so a record carried only by a sibling is a
// record that is not there. Where several members ARE loaded together,
// [ptah.run/internal/schemafile.LoadAll] unions their records, so
// repeating it costs nothing.
//
// Without this the split path recreates exactly the round trip
// stokaro/ptah#1276 exists to prevent: the same block suppression runs, the
// same objects are left out, and the document that says why is discarded --
// applying `out/public.hcl` back to the database it was inspected from planned
// DROP POLICY, DROP SEQUENCE and DROP EXTENSION.
//
// A record with nothing in it renders no lines and leaves every member byte for
// byte as it was, which is what `PTAH_ATLAS_INSPECT_ALL_BLOCKS=1` and every
// non-PostgreSQL dialect produce.
func withCoverageHeaders(archive schemaInspectArchive, directives []string, commentPrefix string) schemaInspectArchive {
	header := coverageHeader(directives, commentPrefix)
	if header == "" {
		return archive
	}
	files := make([]schemaInspectArchiveFile, 0, len(archive.Files))
	for _, file := range archive.Files {
		files = append(files, schemaInspectArchiveFile{Path: file.Path, Data: header + file.Data})
	}
	return schemaInspectArchive{Files: files}
}

// coverageHeader renders a coverage record as a leading comment block, blank
// line included so the directives stay a header rather than a comment attached
// to the first declaration.
func coverageHeader(directives []string, commentPrefix string) string {
	if len(directives) == 0 {
		return ""
	}
	var out strings.Builder
	for _, directive := range directives {
		fmt.Fprintf(&out, "%s %s\n", commentPrefix, directive)
	}
	out.WriteString("\n")
	return out.String()
}

// atlasSchemaInspectWrite plans the archive's files under the write call's
// output directory. It only records the plan; the caller applies it after
// rendering, so template execution stays free of filesystem side effects.
func atlasSchemaInspectWrite(files *[]SchemaInspectFile, args ...any) (string, error) {
	root, archive, err := atlasSchemaInspectWriteArgs(args...)
	if err != nil {
		return "", err
	}
	if err := validateUniqueSchemaInspectArchivePaths(archive); err != nil {
		return "", err
	}
	for _, file := range archive.Files {
		*files = append(*files, SchemaInspectFile{Dir: root, Path: file.Path, Data: file.Data})
	}
	return "", nil
}

type schemaInspectSplitOptions struct {
	Mode          string
	Extension     string
	DefaultSchema string
	Dialect       string
}

func atlasSchemaInspectSplitArgs(args ...any) (schemaInspectSplitOptions, string, error) {
	if len(args) == 0 {
		return schemaInspectSplitOptions{}, "", fmt.Errorf("split requires hcl or sql schema output")
	}
	input := args[len(args)-1]
	rendered, ok := input.(string)
	if !ok {
		return schemaInspectSplitOptions{}, "", fmt.Errorf("split requires hcl or sql schema output")
	}
	opts := schemaInspectSplitOptions{Mode: splitModeObject}
	if len(args) > 3 {
		return schemaInspectSplitOptions{}, "", fmt.Errorf("split accepts at most mode and extension arguments")
	}
	if len(args) >= 2 {
		opts.Mode = atlasTemplateString(args[0])
	}
	if len(args) == 3 {
		opts.Extension = atlasTemplateString(args[1])
	}
	switch opts.Mode {
	case splitModeObject, splitModeSchema, splitModeType:
	default:
		return schemaInspectSplitOptions{}, "", fmt.Errorf(
			"unsupported split mode %q: supported modes are object, schema, and type", opts.Mode)
	}
	if err := validateSplitExtension(opts.Extension); err != nil {
		return schemaInspectSplitOptions{}, "", err
	}
	return opts, rendered, nil
}

// validateSplitExtension rejects extensions that could change the output
// layout: an extension is a file-name suffix, never a path.
func validateSplitExtension(extension string) error {
	if extension == "" {
		return nil
	}
	if !strings.HasPrefix(extension, ".") || len(extension) == 1 {
		return fmt.Errorf("split extension %q must start with a dot followed by a file suffix, for example \".pg.hcl\"", extension)
	}
	if strings.ContainsAny(extension, `/\`) || strings.Contains(extension, "..") {
		return fmt.Errorf("split extension %q must not contain path separators or traversal sequences", extension)
	}
	return nil
}

func (o schemaInspectSplitOptions) withDefaultExtension(extension string) schemaInspectSplitOptions {
	if o.Extension == "" {
		o.Extension = extension
	}
	return o
}

func atlasSchemaInspectWriteArgs(args ...any) (string, schemaInspectArchive, error) {
	if len(args) == 0 {
		return "", schemaInspectArchive{}, fmt.Errorf("write requires split schema output")
	}
	root := "."
	input := args[len(args)-1]
	if len(args) == 2 {
		root = atlasTemplateString(args[0])
	}
	if len(args) > 2 {
		return "", schemaInspectArchive{}, fmt.Errorf("write accepts at most an output path and split schema output")
	}
	archive, ok := input.(schemaInspectArchive)
	if !ok {
		return "", schemaInspectArchive{}, fmt.Errorf("write requires split schema output")
	}
	if strings.TrimSpace(root) == "" {
		return "", schemaInspectArchive{}, fmt.Errorf("write output path must not be empty")
	}
	return root, archive, nil
}

func splitSchemaInspectSQL(sqlText string, opts schemaInspectSplitOptions) (schemaInspectArchive, error) {
	// At this point the caller has validated and removed coverage directives.
	// A blank SQL document has no objects to group, so give every split mode
	// one entry point for the caller to attach the coverage header to.
	if strings.TrimSpace(sqlText) == "" {
		return schemaInspectArchive{Files: []schemaInspectArchiveFile{sqlMainFile(nil)}}, nil
	}
	statements := sqlutil.SplitStatementsWithComments(sqlText)
	// Require a recognizable schema statement in a nonempty document. JSON
	// and Mermaid output must not become an object file.
	if !anyRecognizedSQLStatement(statements, opts.Dialect) {
		return schemaInspectArchive{}, fmt.Errorf("split requires hcl or sql schema output")
	}
	// Schema and type modes produce flat single-level files; only the
	// per-object tree gets the main.sql atlas:import entry point, matching the
	// documented Atlas output layout (and keeping a "main" schema file from
	// colliding with it).
	if opts.Mode == splitModeSchema || opts.Mode == splitModeType {
		return schemaInspectArchive{Files: groupSQLStatements(statements, opts)}, nil
	}
	files := perObjectSQLFiles(statements, opts)
	// The imports keep the order of the statements, which is the order the
	// document can be run and read in: a comment on a schema names a schema
	// created before it, and a foreign key a table.
	imports := make([]string, 0, len(files))
	for _, file := range files {
		imports = append(imports, "./"+file.Path)
	}
	return schemaInspectArchive{Files: append([]schemaInspectArchiveFile{sqlMainFile(imports)}, files...)}, nil
}

func anyRecognizedSQLStatement(statements []string, dialect string) bool {
	for _, statement := range statements {
		if kind, _ := sqlStatementKindAndName(statement, dialect); kind != "" {
			return true
		}
	}
	return false
}

func perObjectSQLFiles(statements []string, opts schemaInspectSplitOptions) []schemaInspectArchiveFile {
	files := make([]schemaInspectArchiveFile, 0, len(statements))
	paths := newArchivePaths()
	objects := make(map[string]string)
	for i, statement := range statements {
		kind, name := sqlStatementKindAndName(statement, opts.Dialect)
		output := fmt.Sprintf("objects/%04d%s", i+1, opts.Extension)
		if kind != "" {
			key := sqlArchiveIdentity(statement, opts.Dialect, kind, name)
			output = objects[key]
			if output == "" {
				output = paths.claim(kind + "/" + sanitizeSchemaInspectFileName(name) + opts.Extension)
				objects[key] = output
			}
		} else {
			output = paths.claim(output)
		}
		files = append(files, schemaInspectArchiveFile{Path: output, Data: ensureTrailingSemicolon(statement)})
	}
	return files
}

// groupSQLStatements buckets statements into one file per schema or per
// object type, preserving statement order inside every bucket and bucket
// order of first appearance.
// Names alone identify tables, but a MySQL index belongs to a table
// and a routine can have overloads. Use the owner or the parameter list
// for duplicate detection. The file name stays short and claim resolves
// collisions in the order the renderer emits the statements.
func sqlArchiveIdentity(statement, dialect, kind, name string) string {
	key := kind + "/" + name
	if kind != "indexes" && kind != "functions" {
		return key
	}
	tokens, words := splitSQLTokens(statement, dialect)
	if kind == "indexes" {
		if i := sqlStatementName(tokens, words); i < len(tokens) {
			return key + "\x00" + sqlName(tokens, i, 2)
		}
		return key
	}
	start, depth := -1, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			if depth == 0 {
				start = i
			}
			depth++
		case token.MatchOperatorValue(")") && depth > 0:
			depth--
			if depth == 0 {
				return key + "\x00" + strings.Join(words[start:i+1], "\x00")
			}
		}
	}
	return key
}

func groupSQLStatements(statements []string, opts schemaInspectSplitOptions) []schemaInspectArchiveFile {
	grouped := newArchiveGrouper(opts.Extension)
	for _, statement := range statements {
		key := sqlGroupKey(statement, opts)
		grouped.append(key, ensureTrailingSemicolon(statement))
	}
	return grouped.files()
}

func sqlGroupKey(statement string, opts schemaInspectSplitOptions) string {
	if opts.Mode == splitModeSchema {
		return sqlStatementSchema(statement, opts)
	}
	return sqlStatementGroup(statement, opts.Dialect)
}

func sqlMainFile(imports []string) schemaInspectArchiveFile {
	var data strings.Builder
	for _, importPath := range imports {
		fmt.Fprintf(&data, "-- atlas:import %s\n", importPath)
	}
	return schemaInspectArchiveFile{Path: "main.sql", Data: data.String()}
}

func sqlStatementKindAndName(statement, dialect string) (kind, name string) {
	tokens, words := splitSQLTokens(statement, dialect)
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("CREATE") {
		return "", ""
	}
	offset := sqlCreateObjectOffset(words)
	if offset >= len(words) {
		return "", ""
	}
	kind = sqlCreateKind(words[offset])
	if kind == "" {
		return "", ""
	}
	nameIndex := sqlCreateNameIndex(words, offset)
	if nameIndex >= len(words) {
		return "", ""
	}
	ref, ok := tableref.Parse(sqlName(tokens, nameIndex, 2))
	if !ok {
		return "", ""
	}
	return kind, tableref.CanonicalExact(ref.Schema, ref.Name)
}

func sqlCreateObjectOffset(fields []string) int {
	offset := 1
	for offset < len(fields) && isSQLCreateModifier(fields[offset]) {
		offset++
	}
	return offset
}

func isSQLCreateModifier(field string) bool {
	upper := strings.ToUpper(field)
	return upper == "UNIQUE" || upper == "TEMP" || upper == "TEMPORARY" || upper == "OR" || upper == "REPLACE"
}

func sqlCreateKind(field string) string {
	switch strings.ToUpper(field) {
	case "SCHEMA":
		return "schemas"
	case "TABLE":
		return "tables"
	case "INDEX":
		return "indexes"
	case "VIEW":
		return "views"
	case "MATERIALIZED":
		return "materialized_views"
	case "FUNCTION", "PROCEDURE":
		return "functions"
	case "TYPE":
		return "types"
	case "EXTENSION":
		return "extensions"
	default:
		return ""
	}
}

func sqlCreateNameIndex(fields []string, offset int) int {
	nameIndex := offset + 1
	if strings.EqualFold(fields[offset], "MATERIALIZED") {
		nameIndex = offset + 2
	}
	for nameIndex < len(fields) && isSQLCreateNameModifier(fields[nameIndex]) {
		nameIndex++
	}
	if nameIndex+2 < len(fields) &&
		strings.EqualFold(fields[nameIndex], "IF") &&
		strings.EqualFold(fields[nameIndex+1], "NOT") &&
		strings.EqualFold(fields[nameIndex+2], "EXISTS") {
		return nameIndex + 3
	}
	return nameIndex
}

func isSQLCreateNameModifier(field string) bool {
	return strings.EqualFold(field, "CONCURRENTLY")
}

// ensureTrailingSemicolon ends an executable statement with a semicolon. A
// statement that is only comments gets none; see [sqlscript].
func ensureTrailingSemicolon(statement string) string {
	trimmed := strings.TrimSpace(statement)
	if strings.HasSuffix(trimmed, ";") {
		return trimmed + "\n"
	}
	return trimmed + sqlscript.Terminator(trimmed) + "\n"
}

func splitSchemaInspectHCL(hclText string, opts schemaInspectSplitOptions) (schemaInspectArchive, error) {
	blocks, err := splitTopLevelHCLBlocks(hclText)
	if err != nil {
		return schemaInspectArchive{}, err
	}
	if opts.Mode == splitModeSchema || opts.Mode == splitModeType {
		return groupHCLBlocks(blocks, opts), nil
	}
	files := make([]schemaInspectArchiveFile, 0, len(blocks))
	paths := newArchivePaths()
	for position, block := range blocks {
		files = append(files, schemaInspectArchiveFile{
			Path: paths.claim(hclGroupKey(opts, block, position) + opts.Extension),
			Data: strings.TrimSpace(block.Text) + "\n",
		})
	}
	return schemaInspectArchive{Files: files}, nil
}

// groupHCLBlocks preserves block order within each file. A declaration using
// on must stay with its relation so that reading a member retains its schema
// reference and any feature object that requires its parent table.
func groupHCLBlocks(blocks []schemaInspectHCLBlock, opts schemaInspectSplitOptions) schemaInspectArchive {
	grouped := newArchiveGrouper(opts.Extension)
	relations := make(map[string][]schemaInspectHCLBlock)
	for _, block := range blocks {
		if len(block.Labels) != 0 && hclRelationType(block.Type) {
			relations[block.Labels[0]] = append(relations[block.Labels[0]], block)
		}
	}
	for _, block := range blocks {
		key := hclGroupKey(opts, block, 0)
		if owner, found := hclOnOwner(block.On, relations); found {
			key = hclGroupKey(opts, owner, 0)
		}
		text := block.Text
		if opts.Mode == splitModeSchema {
			text = qualifySplitHCLForeignKeys(block, relations)
		}
		grouped.append(key, strings.TrimSpace(text)+"\n")
	}
	return schemaInspectArchive{Files: grouped.files()}
}

// A short HCL foreign-key reference gets its schema from the referenced
// table block. Spell out that schema when the block belongs to another file.
func qualifySplitHCLForeignKeys(block schemaInspectHCLBlock, relations map[string][]schemaInspectHCLBlock) string {
	var result strings.Builder
	position := 0
	for _, ref := range block.ForeignTables {
		targets := relations[ref.Name]
		if len(targets) != 1 || targets[0].Type != "table" || targets[0].Schema == "" || targets[0].Schema == block.Schema {
			continue
		}
		result.WriteString(block.Text[position:ref.AfterRoot])
		schema := targets[0].Schema
		if hclsyntax.ValidIdentifier(schema) {
			result.WriteByte('.')
			result.WriteString(schema)
		} else {
			result.WriteByte('[')
			result.Write(hclwrite.TokensForValue(cty.StringVal(schema)).Bytes())
			result.WriteByte(']')
		}
		position = ref.AfterRoot
	}
	result.WriteString(block.Text[position:])
	return result.String()
}

func hclGroupKey(opts schemaInspectSplitOptions, block schemaInspectHCLBlock, position int) string {
	switch opts.Mode {
	case splitModeType:
		if dir := hclBlockDir(block.Type); dir != "" {
			return dir
		}
		return "objects"
	case splitModeObject:
		kind, name := hclBlockKindAndName(block)
		if kind != "" {
			return kind + "/" + sanitizeSchemaInspectFileName(name)
		}
		return fmt.Sprintf("objects/%04d", position+1)
	}
	schema := block.Schema
	if block.Type == "schema" && len(block.Labels) > 0 {
		schema = block.Labels[0]
	}
	if schema == "" {
		schema = opts.DefaultSchema
	}
	return schema
}

func hclRelationType(kind string) bool {
	return kind == "table" || kind == "view" || kind == "materialized"
}

func hclOnOwner(on hcl.Expression, relations map[string][]schemaInspectHCLBlock) (schemaInspectHCLBlock, bool) {
	if on == nil {
		return schemaInspectHCLBlock{}, false
	}
	var kind, name, schema string
	if value, diags := on.Value(nil); !diags.HasErrors() && value.IsKnown() && !value.IsNull() && value.Type() == cty.String {
		ref, ok := tableref.Parse(value.AsString())
		if !ok {
			return schemaInspectHCLBlock{}, false
		}
		name, schema = ref.Name, ref.Schema
	} else {
		traversal, diags := hcl.AbsTraversalForExpr(on)
		if diags.HasErrors() || len(traversal) < 2 || len(traversal) > 3 || !hclRelationType(traversal.RootName()) {
			return schemaInspectHCLBlock{}, false
		}
		kind, name = traversal.RootName(), hclTraversalName(traversal[len(traversal)-1])
		if len(traversal) == 3 {
			schema = hclTraversalName(traversal[1])
		}
	}

	var owner schemaInspectHCLBlock
	for _, relation := range relations[name] {
		if kind != "" && relation.Type != kind || schema != "" && relation.Schema != schema {
			continue
		}
		if owner.Type != "" {
			return schemaInspectHCLBlock{}, false
		}
		owner = relation
	}
	return owner, owner.Type != ""
}

func hclTraversalName(step hcl.Traverser) string {
	switch step := step.(type) {
	case hcl.TraverseAttr:
		return step.Name
	case hcl.TraverseIndex:
		if step.Key.IsKnown() && !step.Key.IsNull() && step.Key.Type() == cty.String {
			return step.Key.AsString()
		}
	}
	return ""
}

// archiveGrouper accumulates grouped file contents deterministically: buckets
// appear in first-appearance order and entries inside a bucket keep input
// order, separated by one blank line.
type archiveGrouper struct {
	extension string
	order     []string
	parts     map[string][]string
}

func newArchiveGrouper(extension string) *archiveGrouper {
	return &archiveGrouper{extension: extension, parts: make(map[string][]string)}
}

func (g *archiveGrouper) append(key, data string) {
	if _, ok := g.parts[key]; !ok {
		g.order = append(g.order, key)
	}
	g.parts[key] = append(g.parts[key], data)
}

func (g *archiveGrouper) files() []schemaInspectArchiveFile {
	files := make([]schemaInspectArchiveFile, 0, len(g.order))
	paths := newArchivePaths()
	for _, key := range g.order {
		files = append(files, schemaInspectArchiveFile{
			Path: paths.claim(sanitizeSchemaInspectFileName(key) + g.extension),
			Data: strings.Join(g.parts[key], "\n"),
		})
	}
	return files
}

type schemaInspectHCLBlock struct {
	Type          string
	Labels        []string
	Schema        string
	Text          string
	On            hcl.Expression
	ForeignTables []shortHCLTableRef
}

type shortHCLTableRef struct {
	Name      string
	AfterRoot int
}

func shortHCLForeignTableRefs(block *hclsyntax.Block) []shortHCLTableRef {
	if block.Type != "table" {
		return nil
	}
	var refs []shortHCLTableRef
	for _, nested := range block.Body.Blocks {
		attr := nested.Body.Attributes["ref_columns"]
		if nested.Type != "foreign_key" || attr == nil {
			continue
		}
		tuple, ok := attr.Expr.(*hclsyntax.TupleConsExpr)
		if !ok {
			continue
		}
		for _, expr := range tuple.Exprs {
			traversal, diags := hcl.AbsTraversalForExpr(expr)
			if diags.HasErrors() || len(traversal) != 4 || traversal.RootName() != "table" || hclTraversalName(traversal[2]) != "column" {
				continue
			}
			refs = append(refs, shortHCLTableRef{
				Name: hclTraversalName(traversal[1]), AfterRoot: traversal[0].SourceRange().End.Byte - block.Range().Start.Byte,
			})
		}
	}
	return refs
}

func splitTopLevelHCLBlocks(hclText string) ([]schemaInspectHCLBlock, error) {
	source := []byte(hclText)
	file, diags := hclsyntax.ParseConfig(source, "schema.hcl", hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil, fmt.Errorf("split hcl schema: %s", diags.Error())
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil, fmt.Errorf("split hcl schema: unsupported body type %T", file.Body)
	}
	blocks := make([]schemaInspectHCLBlock, 0, len(body.Blocks))
	for _, block := range body.Blocks {
		blockRange := block.Range()
		var on hcl.Expression
		if attr := block.Body.Attributes["on"]; attr != nil && (block.Type == "policy" || block.Type == "trigger") {
			on = attr.Expr
		}
		blocks = append(blocks, schemaInspectHCLBlock{
			Type:          block.Type,
			Labels:        slices.Clone(block.Labels),
			Schema:        hclBlockSchemaName(block),
			Text:          string(blockRange.SliceBytes(source)),
			On:            on,
			ForeignTables: shortHCLForeignTableRefs(block),
		})
	}
	return blocks, nil
}

func hclBlockKindAndName(block schemaInspectHCLBlock) (kind, name string) {
	if len(block.Labels) == 0 {
		return "", ""
	}
	name = strings.Join(block.Labels, "_")
	if block.Schema != "" && hclBlockTypeUsesSchemaInPath(block.Type) && (len(block.Labels) < 2 || block.Labels[0] != block.Schema) {
		name = block.Schema + "_" + name
	}
	return hclBlockDir(block.Type), name
}

func hclBlockSchemaName(block *hclsyntax.Block) string {
	attr := block.Body.Attributes["schema"]
	if attr == nil {
		return ""
	}
	value, diags := attr.Expr.Value(nil)
	if !diags.HasErrors() && value.IsKnown() && !value.IsNull() && value.Type() == cty.String {
		return value.AsString()
	}
	traversal, diags := hcl.AbsTraversalForExpr(attr.Expr)
	if !diags.HasErrors() && len(traversal) == 2 && traversal.RootName() == "schema" {
		return hclTraversalName(traversal[1])
	}
	return ""
}

func hclBlockTypeUsesSchemaInPath(kind string) bool {
	switch kind {
	case "table", "view", "materialized", "function", "procedure", "trigger", "policy", "grant":
		return true
	default:
		return false
	}
}

func hclBlockDir(kind string) string {
	switch kind {
	case "schema":
		return "schemas"
	case "table":
		return "tables"
	case "enum":
		return "enums"
	case "extension":
		return "extensions"
	case "function":
		return "functions"
	case "procedure":
		return "procedures"
	case "view":
		return "views"
	case "materialized":
		return "materialized_views"
	case "trigger":
		return "triggers"
	case "policy":
		return "policies"
	case "role":
		return "roles"
	case "grant":
		return "grants"
	default:
		return ""
	}
}

type archivePaths struct {
	used map[string]bool
	fold cases.Caser
}

func newArchivePaths() archivePaths {
	return archivePaths{used: make(map[string]bool), fold: cases.Fold()}
}

func (p archivePaths) claim(filename string) string {
	extension := path.Ext(filename)
	base := strings.TrimSuffix(filename, extension)
	key := func(name string) string { return p.fold.String(norm.NFC.String(name + extension)) }
	available := uniquename.Next(base, func(candidate string) bool { return p.used[key(candidate)] })
	p.used[key(available)] = true
	return available + extension
}

func validateUniqueSchemaInspectArchivePaths(archive schemaInspectArchive) error {
	seen := make(map[string]struct{}, len(archive.Files))
	for _, file := range archive.Files {
		clean := path.Clean(file.Path)
		if _, ok := seen[clean]; ok {
			return fmt.Errorf("split generated duplicate output path %q", clean)
		}
		seen[clean] = struct{}{}
	}
	return nil
}

func sanitizeSchemaInspectFileName(name string) string {
	var out strings.Builder
	for _, r := range name {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r), r == '_', r == '-':
			out.WriteRune(r)
		case r == '.':
			out.WriteRune('_')
		default:
			out.WriteRune('_')
		}
	}
	sanitized := strings.Trim(out.String(), "_")
	if sanitized == "" {
		return "unnamed"
	}
	return sanitized
}

func atlasTemplateString(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case fmt.Stringer:
		return typed.String()
	default:
		return fmt.Sprint(typed)
	}
}
