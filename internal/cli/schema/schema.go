// Package schema contains schema-source conversion commands.
package schema

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/annotationschema"
	"ptah.run/internal/cli/compare"
	"ptah.run/internal/cli/drift"
	"ptah.run/internal/cli/generate"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/providercommand"
	"ptah.run/internal/cli/internal/webartifact"
	"ptah.run/internal/cli/schemapull"
	"ptah.run/internal/cli/schemapush"
	"ptah.run/internal/dbmlrender"
	"ptah.run/internal/docsrender"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/fileopen"
	"ptah.run/internal/goannotationexport"
	"ptah.run/internal/graphqlrender"
	"ptah.run/internal/openapirender"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/protobufrender"
	"ptah.run/internal/providerpublished"
	"ptah.run/internal/schemadoc"
	"ptah.run/internal/schemaexport"
)

const (
	exportFromFlag           = "from"
	exportToFlag             = "to"
	exportRootDirFlag        = "root-dir"
	exportSchemaFileFlag     = "schema-file"
	exportDialectFlag        = "dialect"
	exportOutFlag            = "out"
	exportOpenFlag           = "open"
	exportIncludeTablesFlag  = "include-tables"
	exportFieldPolicyFlag    = "api-field-policy"
	exportExcludeTablesFlag  = "exclude-tables"
	exportTitleFlag          = "title"
	graphqlOperationsFlag    = "graphql-operations"
	cleanupGoAnnotationsFlag = "cleanup-go-annotations"
	cleanupDryRunFlag        = "cleanup-dry-run"
	cleanupDiffFlag          = "cleanup-diff"
	exportFormatGo           = "go"
	exportFormatYAML         = "yaml"
	exportFormatSQL          = "sql"
	exportFormatHCL          = "hcl"
	exportFormatLegacyHCL    = "atlas-hcl"
	exportFormatOpenAPI      = "openapi-v3"
	exportFormatGraphQL      = "graphql"
	exportFormatProtobuf     = "protobuf"
	exportFormatDBML         = "dbml"
	exportFormatMarkdown     = "markdown"
	exportFormatHTML         = "html"

	// exportSourceDB is named so --from db is refused with the reason and the
	// command that does read a live database, rather than with a bare list.
	exportSourceDB = "db"

	protoPackageFlag              = "proto-package"
	protoGoPackageFlag            = "go-package"
	protoTypeRemovalFlag          = "proto-type-removal"
	protoOnIncompatibleChangeFlag = "proto-on-incompatible-change"
	protoOnNameReuseFlag          = "proto-on-name-reuse"
	protoOnFieldRemovalFlag       = "proto-on-field-removal"
	protoSplitFlag                = "proto-split"
	protoOnTypeMoveFlag           = "proto-on-type-move"
	protoCommentsFlag             = "proto-comments"
)

// exportTargetFormats is every value --to takes, in the order the flag's help
// and validateExportOptions's refusal both name them.
//
// One list, read by both, because the two were written out separately and only
// the refusal was kept current: the flag's help advertised four of the seven,
// so markdown, html and dbml were reachable and unadvertised. exportFormatLegacyHCL
// is deliberately absent -- normalizeExportFormat still folds it onto hcl, and
// advertising a spelling that is on its way out would invite new callers to it.
var exportTargetFormats = []string{
	exportFormatHCL,
	exportFormatOpenAPI,
	exportFormatGraphQL,
	exportFormatProtobuf,
	exportFormatMarkdown,
	exportFormatHTML,
	exportFormatDBML,
}

// exportTargetList renders exportTargetFormats as an English list, which is the
// form both the help and the refusal want.
func exportTargetList() string {
	return orList(exportTargetFormats)
}

// exportSchemaFileTargets names the --to values that read --schema-file.
//
// That is every target except hcl, which rewrites the Go files it reads and so
// takes its source from --root-dir. It is derived from the one list rather than
// written out, because the written-out version named three of the six and sent
// a reader who wanted markdown, html or dbml looking for another command.
func exportSchemaFileTargets() string {
	return orList(slices.DeleteFunc(slices.Clone(exportTargetFormats), func(format string) bool {
		return format == exportFormatHCL
	}))
}

// orList renders values as "a, b, or c".
func orList(values []string) string {
	if len(values) < 2 {
		return strings.Join(values, "")
	}
	return strings.Join(values[:len(values)-1], ", ") + ", or " + values[len(values)-1]
}

// comparisonSelectionHelp closes the help of the verbs that compare a desired
// schema with a live database and change neither. It describes
// [ptah.run/internal/atlasschema.LiveSelection].
const comparisonSelectionHelp = `--include and --exclude take the selectors "schema diff" takes. --include
positively selects what both comparison sides see, and --exclude subtracts from
the result, together with exclude in ptah.yaml or atlas.hcl, which the flag
adds to and never replaces. Beside either of them --schemas selects too, so an
object outside the named schemas leaves both sides. Under --include or --schemas, a selected
object that depends on an unselected object is refused with an explicit
diagnostic. An --exclude selection that matches nothing warns on standard error.
An --include selection that matches nothing on either side is refused instead of
reporting a synced schema.`

// NewSchemaCommand returns the native schema command tree.
func NewSchemaCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schema",
		Short: "Work with desired schema definitions",
		Long: `Work with desired schema definitions.

This is Ptah's native schema namespace. Atlas-compatible schema commands live
in the separate ptah-compat binary.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	cmd.AddCommand(newSchemaAnnotationsCommand())
	renderCmd := generate.NewGenerateCommand()
	renderCmd.Short = "Render desired schema SQL"
	renderCmd.Long = "Render desired schema SQL from SQL, YAML, HCL, or DBML files, Go annotations, OCI artifacts, or an external schema command."

	compareCmd := compare.NewCompareCommand()
	compareCmd.Short = "Compare desired schema with a live database"
	compareCmd.Long = "Compare desired schema with a live database.\n\n" + comparisonSelectionHelp

	driftCmd := drift.NewDriftCommand()
	driftCmd.Short = "Check live database drift against desired schema"
	driftCmd.Long = "Check live database drift against desired schema.\n\n" + comparisonSelectionHelp

	// Every verb that loads a schema, reads a database or names a dialect
	// selects a provider for the engine it names, and reports a selection that
	// fails before the verb runs in the verb's own output shape.
	for _, verb := range []*cobra.Command{
		newSchemaExportCommand(),
		newSchemaApplyCommand(),
		newSchemaPlanCommand(),
		NewSchemaValidateCommand(),
		NewSchemaLintCommand(),
		newSchemaStatsCommand(),
		newSchemaLineageCommand(),
		newSchemaSecurityCommand(),
		newSchemaServeCommand(),
		newSchemaInspectCommand(),
		newSchemaDiffCommand(),
		schemapush.NewSchemaPushCommand(),
		schemapull.NewSchemaPullCommand(),
		renderCmd,
		compareCmd,
		driftCmd,
		NewSchemaTestCommand(),
	} {
		cmd.AddCommand(providercommand.Configure(verb, reportProviderFailure))
	}
	cmd.AddCommand(newSchemaApproveCommand())
	cmd.AddCommand(newSchemaVerifyApprovalCommand())
	cmd.AddCommand(newSchemaFmtCommand())
	return cmd
}

func newSchemaAnnotationsCommand() *cobra.Command {
	var format string
	var outPath string

	cmd := &cobra.Command{
		Use:   "annotations",
		Short: "Export Ptah Go annotation metadata",
		Long: `Export Ptah Go annotation metadata.

The JSON Schema output describes the parsed representation of every supported
//ptah directive and attribute:

  ptah schema annotations --format json-schema --out docs/site/public/ptah-annotations.schema.json`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAnnotations(cmd, format, outPath)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&format, "format", "json-schema", "Annotation metadata format: json-schema")
	envbinding.BindAs(flags.Lookup("format"), "annotation-format")
	flags.StringVar(&outPath, exportOutFlag, "", "Output JSON Schema file")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runAnnotations(cmd *cobra.Command, format, outPath string) error {
	if strings.TrimSpace(format) != "json-schema" {
		return cmdutil.Fail(cmd, cmdflags.WithEnvSource(cmd.Flags(), fmt.Errorf("unsupported --format %q: expected json-schema", format), "format"))
	}
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The directives official providers published for the engines the
	// runtime does not serve join the schema, so an editor validates a model
	// written for such an engine without its provider installed.
	published, err := providerpublished.AnnotationSet(runtime)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	catalog, err := annotationmeta.NewCatalog(runtime.Annotations(), published)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	data, err := annotationschema.Generate(catalog)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if strings.TrimSpace(outPath) == "" {
		fmt.Fprint(cmd.OutOrStdout(), string(data))
		return nil
	}
	resolved, err := resolveOutputPath(outPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := os.WriteFile(resolved, data, 0o600); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("write annotation JSON Schema: %w", err))
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Exported annotation JSON Schema to %s\n", resolved)
	return nil
}

func newSchemaExportCommand() *cobra.Command {
	var from string
	var to string
	var rootDir string
	var schemaFiles []string
	var dialect string
	var outPath string
	var includeTables []string
	var fieldPolicy string
	var excludeTables []string
	var title string
	var graphqlOperations []string
	var open bool
	var cleanupAnnotations bool
	var cleanupDryRun bool
	var cleanupDiff bool
	var plainHTTP bool
	var protoPackage string
	var protoGoPackage string
	var protoTypeRemoval string
	var protoOnIncompatibleChange string
	var protoOnNameReuse string
	var protoOnFieldRemoval string
	var protoSplit string
	var protoOnTypeMove string
	var protoComments string

	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export one schema source format to another",
		Long: `Export a Ptah schema to another format.

Convert a desired schema to an HCL schema, an OpenAPI 3.0 component schema, a
GraphQL SDL, a Protobuf definition, a DBML diagram source, or Markdown or HTML
reference documentation:

  ptah schema export --to hcl         --root-dir ./models --out schema.hcl
  ptah schema export --to openapi-v3  --root-dir ./models --out openapi.yaml
  ptah schema export --to graphql     --root-dir ./models --out schema.graphql
  ptah schema export --to protobuf    --root-dir ./models \
    --out ./proto/acme/inventory/v1/schema.proto --proto-package acme.inventory.v1
  ptah schema export --to markdown    --root-dir ./models --out SCHEMA.md
  ptah schema export --to html        --root-dir ./models --out schema.html
  ptah schema export --to dbml        --root-dir ./models --out schema.dbml

The source is Go annotations under --root-dir by default. Every target except
hcl also reads a SQL, YAML, HCL, or DBML schema file, which --schema-file names as
"ptah schema render" does:

  ptah schema export --to protobuf --schema-file schema.yaml \
    --out ./proto/acme/inventory/v1/schema.proto --proto-package acme.inventory.v1

--from declares that file's format and is checked against its extension; leave
it unset to take the format from the extension. The hcl target reads Go
annotations only, because it rewrites the files it reads.

The markdown and html targets write reference documentation: one section per
table with its columns, types, nullability, defaults, keys and comments, plus
its indexes and any enums. Unlike the API targets they document every column,
because documentation that hid one would describe a schema the reader does not
have.

html writes one self-contained page. It carries its own styling and draws the
entity diagram as inline SVG, so opening it fetches nothing -- no stylesheet, no
font, no script -- and it reads on a machine with no network. The diagram is
laid out left to right by dependency, so reading it that way reads the order the
tables can be created in. It follows the reader's light or dark preference
rather than choosing one.

For openapi-v3, graphql, markdown and html, --out is optional; the schema is
written to stdout when omitted. Use --include-tables / --exclude-tables to select which tables are
exported.

The graphql target emits data types only. Operation shapes are opt-in through
--graphql-operations, which takes any combination of list, by-id, create-input
and update-input (or none, the default):

  ptah schema export --to graphql --root-dir ./models \
    --graphql-operations list,by-id

Ptah generates no resolvers, data access, or authorization, so a generated
operation shape is a type declaration and nothing more.

The protobuf target is stateful: field numbers are persistent wire identifiers,
so --out is required and the previously generated file is read back as the
source of every number it already pins. Commit that file; deleting it starts a
new, incompatible numbering history.

--proto-split=table writes one file per exported table next to --out, which then
holds the generated enums and the inventory of the set. Every file of the set is
part of the compatibility state, so all of them must be committed together.`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runExport(cmd, exportOptions{
				from:                      from,
				fromExplicit:              cmd.Flags().Changed(exportFromFlag),
				to:                        to,
				rootDir:                   rootDir,
				rootDirExplicit:           cmd.Flags().Changed(exportRootDirFlag),
				schemaFiles:               schemaFiles,
				dialect:                   dialect,
				outPath:                   outPath,
				includeTables:             includeTables,
				fieldPolicy:               fieldPolicy,
				excludeTables:             excludeTables,
				title:                     title,
				graphqlOperations:         graphqlOperations,
				open:                      open,
				cleanupAnnotations:        cleanupAnnotations,
				cleanupDryRun:             cleanupDryRun,
				cleanupDiff:               cleanupDiff,
				plainHTTP:                 plainHTTP,
				protoPackage:              protoPackage,
				protoGoPackage:            protoGoPackage,
				protoTypeRemoval:          protoTypeRemoval,
				protoOnIncompatibleChange: protoOnIncompatibleChange,
				protoOnNameReuse:          protoOnNameReuse,
				protoOnFieldRemoval:       protoOnFieldRemoval,
				protoSplit:                protoSplit,
				protoOnTypeMove:           protoOnTypeMove,
				protoComments:             protoComments,
			})
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&from, exportFromFlag, exportFormatGo, "Source schema format: go, yaml, hcl, sql, or dbml")
	envbinding.BindAs(flags.Lookup(exportFromFlag), "export-source")
	flags.StringVar(&to, exportToFlag, exportFormatHCL, "Target schema format: "+exportTargetList())
	envbinding.BindAs(flags.Lookup(exportToFlag), "export-target")
	flags.StringVar(&rootDir, exportRootDirFlag, ".", "Root directory to scan for Go annotations")
	flags.StringArrayVar(&schemaFiles, exportSchemaFileFlag, nil,
		"SQL, YAML, HCL, or DBML schema file to export instead of Go annotations (repeatable; "+
			"merged with --root-dir into one composite schema when both are given; "+
			"not supported for --to hcl)")
	flags.StringVar(&dialect, exportDialectFlag, "",
		"Source dialect for SQL parsing and API type mapping. SQL Server BIT is boolean. Without a dialect BIT is binary")
	flags.StringVar(&outPath, exportOutFlag, "", "Output file (optional for openapi-v3/graphql; required for protobuf)")
	flags.StringSliceVar(&includeTables, exportIncludeTablesFlag, nil, "Only export these tables (comma-separated); applies to openapi-v3/graphql/protobuf")
	flags.StringVar(&fieldPolicy, exportFieldPolicyFlag, string(schemaexport.FieldPolicyAll),
		"What an undeclared column means: all (export it) or allowlist (export only columns declaring api_expose); "+
			"applies to openapi-v3/graphql/protobuf")
	flags.StringSliceVar(&excludeTables, exportExcludeTablesFlag, nil, "Exclude these tables (comma-separated); applies to openapi-v3/graphql/protobuf")
	flags.StringVar(&title, exportTitleFlag, "", "OpenAPI info.title (openapi-v3 only)")
	flags.StringSliceVar(&graphqlOperations, graphqlOperationsFlag, nil,
		"Operation shapes to generate (comma-separated): none, list, by-id, create-input, "+
			"or update-input; the default is a types-only schema (graphql only)")
	flags.BoolVar(&open, exportOpenFlag, false,
		"Open the rendered document in the browser; the file is written either way (--to html only)")
	flags.BoolVar(&cleanupAnnotations, cleanupGoAnnotationsFlag, false, "Remove Ptah schema annotations after a lossless HCL export")
	flags.BoolVar(&cleanupDryRun, cleanupDryRunFlag, false, "Show cleanup summary without modifying Go files")
	flags.BoolVar(&cleanupDiff, cleanupDiffFlag, false, "Print cleanup diff without modifying Go files")
	dbcli.RegisterPlainHTTPFlag(flags, &plainHTTP)
	flags.StringVar(&protoPackage, protoPackageFlag, "", "Protobuf package for the generated file (required for protobuf)")
	flags.StringVar(&protoGoPackage, protoGoPackageFlag, "", "Emit option go_package with this value (protobuf only)")
	flags.StringVar(&protoTypeRemoval, protoTypeRemovalFlag, string(protobufrender.RemovalError),
		"Behavior when a whole message or enum disappears: error, tombstone, or drop (protobuf only)")
	flags.StringVar(&protoOnIncompatibleChange, protoOnIncompatibleChangeFlag, string(protobufrender.ChangeError),
		"Behavior when a retained field's protobuf type or cardinality changes: error or renumber (protobuf only)")
	flags.StringVar(&protoOnNameReuse, protoOnNameReuseFlag, string(protobufrender.NameReuseError),
		"Behavior when a reserved field or enum value name comes back: error or release (protobuf only)")
	flags.StringVar(&protoOnFieldRemoval, protoOnFieldRemovalFlag, string(protobufrender.FieldRemovalError),
		"Behavior when a field or enum value disappears from a retained type: error or reserve (protobuf only)")
	flags.StringVar(&protoSplit, protoSplitFlag, string(protobufrender.SplitNone),
		"How many files to write: none for a single file at --out, or table for one file per exported table next to it (protobuf only)")
	flags.StringVar(&protoOnTypeMove, protoOnTypeMoveFlag, string(protobufrender.MoveError),
		"Behavior when an already-exported type would change files: error or relocate (protobuf only)")
	flags.StringVar(&protoComments, protoCommentsFlag, string(protobufrender.CommentsNone),
		"Copy source schema comments into the published contract: all or none (protobuf only)")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

type exportOptions struct {
	from string
	// fromExplicit records whether --from was passed. The flag defaults to "go",
	// so without this an explicit "--from go" and an unset --from are the same
	// value, and --schema-file could not infer its format from the extension
	// without contradicting the default.
	fromExplicit bool
	to           string
	rootDir      string
	// rootDirExplicit records whether --root-dir was passed, so its "." default
	// is not merged into a schema-file export as a second source.
	rootDirExplicit bool
	schemaFiles     []string
	// dialect is the dialect a SQL schema file is read in; empty reads it
	// without one.
	dialect           string
	outPath           string
	includeTables     []string
	fieldPolicy       string
	excludeTables     []string
	title             string
	graphqlOperations []string
	// open asks for the rendered document to be shown, not just written.
	open bool
	// skipOpen is the resolved suppression, read once at the top of the run.
	skipOpen           bool
	cleanupAnnotations bool
	cleanupDryRun      bool
	cleanupDiff        bool
	plainHTTP          bool

	protoPackage              string
	protoGoPackage            string
	protoTypeRemoval          string
	protoOnIncompatibleChange string
	protoOnNameReuse          string
	protoOnFieldRemoval       string
	protoSplit                string
	protoOnTypeMove           string
	protoComments             string
}

//nolint:gocognit,gocyclo // Each export format selects its own input validation and output writer.
func runExport(cmd *cobra.Command, opts exportOptions) error {
	// Normalize format selectors up front so validation and routing agree; an
	// untrimmed --to must never fall through routing while still reaching the
	// annotation-cleanup step below.
	opts.from = strings.TrimSpace(opts.from)
	opts.to = normalizeExportFormat(opts.to)
	// Resolved on every export, not only the ones that reach the html branch
	// with --open. A malformed value is a configuration error the operator
	// should hear about the first time they run the command, not on the day
	// they first ask for a document (AGENTS.md, "resolve the variables a
	// command owns before its early returns").
	skipOpen, err := fileopen.SkipRequested()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.skipOpen = skipOpen
	if err := validateExportOptions(opts); err != nil {
		return cmdutil.Fail(cmd, cmdflags.WithEnvSource(cmd.Flags(), err, exportFromFlag, exportToFlag))
	}
	if opts.to == exportFormatHCL &&
		(len(opts.includeTables) > 0 || len(opts.excludeTables) > 0 || strings.TrimSpace(opts.title) != "") {
		fmt.Fprintf(cmd.ErrOrStderr(),
			"warning: --%s/--%s/--%s are ignored for --%s %s\n",
			exportIncludeTablesFlag, exportExcludeTablesFlag, exportTitleFlag, exportToFlag, exportFormatHCL)
	}
	if opts.to == exportFormatProtobuf && strings.TrimSpace(opts.title) != "" {
		fmt.Fprintf(cmd.ErrOrStderr(),
			"warning: --%s is ignored for --%s %s\n", exportTitleFlag, exportToFlag, exportFormatProtobuf)
	}
	if opts.to == exportFormatHCL {
		rootDir, err := exportGoRootDir(opts)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return runHCLExport(cmd, opts, rootDir)
	}

	db, err := loadExportSchema(cmd, opts)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Parsed once, before any target runs, so an unknown value is refused with
	// the same message whichever format was asked for.
	// The API renderers share a field model. Resolve the meaning of BIT
	// here, before applying explicit API type overrides. Documentation
	// and database exports must keep the original spelling.
	switch opts.to {
	case exportFormatGraphQL, exportFormatOpenAPI, exportFormatProtobuf:
		if source, ok := platform.Lookup(opts.dialect); ok && source.Comparison.BitStoresBoolean {
			for i := range db.Fields {
				if strings.EqualFold(strings.TrimSpace(db.Fields[i].Type), "BIT") {
					db.Fields[i].Type = "BOOLEAN"
				}
			}
		}
	}
	policy, err := schemaexport.ParseFieldPolicy(opts.fieldPolicy)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("--%s: %w", exportFieldPolicyFlag, err))
	}
	switch opts.to {
	case exportFormatOpenAPI:
		rendered, err := openapirender.Render(db, openapirender.Options{
			IncludeTables: opts.includeTables,
			ExcludeTables: opts.excludeTables,
			Title:         opts.title,
			FieldPolicy:   policy,
		})
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if err := emitAPISchema(cmd, opts, db, rendered.Data, rendered.Diagnostics, "OpenAPI schema"); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	case exportFormatHTML:
		rendered, err := schemadoc.Render(db, schemadoc.Options{
			IncludeTables: opts.includeTables,
			ExcludeTables: opts.excludeTables,
			Title:         opts.title,
			Source:        exportSourceLabel(opts),
		})
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		for _, diagnostic := range rendered.Diagnostics {
			fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", diagnostic)
		}
		if err := emitAPISchema(cmd, opts, db, rendered.Data, nil, "schema documentation"); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if err := openExportedDocument(cmd, opts, rendered.Data); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	case exportFormatMarkdown:
		rendered, err := docsrender.Render(db, docsrender.Options{
			IncludeTables: opts.includeTables,
			ExcludeTables: opts.excludeTables,
			Title:         opts.title,
		})
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		for _, diagnostic := range rendered.Diagnostics {
			fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", diagnostic)
		}
		if err := emitAPISchema(cmd, opts, db, rendered.Data, nil, "schema documentation"); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	case exportFormatGraphQL:
		operations, err := graphqlrender.ParseOperations(opts.graphqlOperations)
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("--%s: %w", graphqlOperationsFlag, err))
		}
		rendered, err := graphqlrender.Render(db, graphqlrender.Options{
			IncludeTables: opts.includeTables,
			ExcludeTables: opts.excludeTables,
			Operations:    operations,
			FieldPolicy:   policy,
		})
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if err := emitAPISchema(cmd, opts, db, rendered.Data, rendered.Diagnostics, "GraphQL schema"); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	case exportFormatProtobuf:
		if err := runProtobufExport(cmd, opts, db); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	case exportFormatDBML:
		runtime, err := engineruntime.Resolve(cmd.Context())
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		rendered, err := dbmlrender.Render(cmd.Context(), db, dbmlrender.Options{
			IncludeTables: opts.includeTables,
			ExcludeTables: opts.excludeTables,
		}, runtime)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		// What DBML cannot carry is said before the document is written, not
		// after: a caller reading stdout has the file by then, and a caller
		// redirecting it never sees a line that came out afterwards.
		for _, warning := range rendered.Warnings() {
			fmt.Fprintln(cmd.ErrOrStderr(), warning)
		}
		if err := emitAPISchema(cmd, opts, db, []byte(rendered.DBML), nil, "DBML schema"); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	default:
		// validateExportOptions rejects unknown formats; this guards against a
		// selector reaching routing un-handled and silently running cleanup.
		return cmdutil.Fail(cmd, fmt.Errorf("unsupported --%s %q", exportToFlag, opts.to))
	}

	return nil
}

// runHCLExport adapts the reusable Go-to-HCL workflow to Cobra streams.
func runHCLExport(cmd *cobra.Command, opts exportOptions, rootDir string) error {
	owners, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	result, err := goannotationexport.Export(cmd.Context(), goannotationexport.Options{
		Annotations: owners.Annotations(),
		HCL:         owners.HCL(),
		RootDir:     rootDir,
		OutputPath:  opts.outPath,
		Cleanup:     opts.cleanupAnnotations,
		DryRun:      opts.cleanupDryRun,
		Diff:        opts.cleanupDiff,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	errOut := cmd.ErrOrStderr()
	for _, diagnostic := range result.Diagnostics {
		fmt.Fprintf(errOut, "%s: %s: %s\n", diagnostic.Severity, diagnostic.Path, diagnostic.Message)
	}

	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "Exported HCL schema to %s\n", result.OutputPath)
	fmt.Fprintf(out, "Found %d table(s), %d field(s), %d enum(s)\n", result.Tables, result.Fields, result.Enums)
	if len(result.Diagnostics) > 0 {
		fmt.Fprintf(out, "%d export warning(s) reported\n", len(result.Diagnostics))
	}
	for _, cleanup := range result.Cleanup {
		if opts.cleanupDiff && cleanup.Diff != "" {
			fmt.Fprint(out, cleanup.Diff)
		}
	}
	if opts.cleanupAnnotations {
		action := "Cleaned"
		if opts.cleanupDryRun || opts.cleanupDiff {
			action = "Would clean"
		}
		fmt.Fprintf(
			out,
			"%s %d file(s), removed %d annotation line(s)\n",
			action,
			len(result.Cleanup),
			result.RemovedLines,
		)
	}
	return nil
}

// emitAPISchema writes an OpenAPI or GraphQL export. With no --out the schema is
// written verbatim to stdout (for piping to a validator); with --out it is
// written to the file and a human-readable summary is printed. Diagnostics always
// go to stderr so they never corrupt a piped schema.
func emitAPISchema(cmd *cobra.Command, opts exportOptions, db *schemamodel.Database, data []byte, diagnostics []schemaexport.Diagnostic, label string) error {
	errOut := cmd.ErrOrStderr()
	for _, diagnostic := range diagnostics {
		fmt.Fprintf(errOut, "%s: %s: %s\n", diagnostic.Severity, diagnostic.Path, diagnostic.Message)
	}

	if opts.outPath == "" {
		_, err := cmd.OutOrStdout().Write(data)
		return err
	}

	outPath, err := resolveOutputPath(opts.outPath)
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, data, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", label, err)
	}

	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "Exported %s to %s\n", label, outPath)
	fmt.Fprintf(out, "Found %d table(s), %d field(s), %d enum(s)\n", len(db.Tables), len(db.Fields), len(db.Enums))
	if len(diagnostics) > 0 {
		fmt.Fprintf(out, "%d export warning(s) reported\n", len(diagnostics))
	}
	return nil
}

func normalizeExportFormat(format string) string {
	trimmed := strings.TrimSpace(format)
	if trimmed == exportFormatLegacyHCL {
		return exportFormatHCL
	}
	return trimmed
}

func validateExportOptions(opts exportOptions) error {
	if err := validateExportSource(opts); err != nil {
		return err
	}
	if opts.dialect != "" && platform.NormalizeDialect(opts.dialect) == "" {
		return fmt.Errorf("unsupported --%s %q", exportDialectFlag, opts.dialect)
	}
	if !slices.Contains(exportTargetFormats, opts.to) {
		return fmt.Errorf("unsupported --to %q: expected %s", opts.to, exportTargetList())
	}
	if opts.to == exportFormatHCL && strings.TrimSpace(opts.outPath) == "" {
		return fmt.Errorf("--out is required for --%s %s", exportToFlag, exportFormatHCL)
	}
	if opts.to == exportFormatProtobuf {
		if err := validateProtobufExportOptions(opts); err != nil {
			return err
		}
	} else if err := rejectProtobufOnlyFlags(opts); err != nil {
		return err
	}
	// The operation selector is resolved here as well as at render time, so an
	// invalid or misplaced value is refused before the schema is loaded rather
	// than after.
	if opts.to == exportFormatGraphQL {
		if _, err := graphqlrender.ParseOperations(opts.graphqlOperations); err != nil {
			return fmt.Errorf("--%s: %w", graphqlOperationsFlag, err)
		}
	} else if len(opts.graphqlOperations) > 0 {
		return fmt.Errorf("--%s is only supported with --%s %s",
			graphqlOperationsFlag, exportToFlag, exportFormatGraphQL)
	}
	if (opts.cleanupDryRun || opts.cleanupDiff) && !opts.cleanupAnnotations {
		return fmt.Errorf("--cleanup-dry-run and --cleanup-diff require --cleanup-go-annotations")
	}
	if opts.cleanupAnnotations && opts.to != exportFormatHCL {
		return fmt.Errorf("--%s is only supported with --%s %s", cleanupGoAnnotationsFlag, exportToFlag, exportFormatHCL)
	}
	return nil
}

func resolveOutputPath(path string) (string, error) {
	cleaned, err := pathguard.ResolveCLIPath(path)
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(cleaned)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("create output directory: %w", err)
	}
	return cleaned, nil
}

// openExportedDocument shows the rendered document when --open asked for it.
//
// This is the native half of the capability the Atlas-compatible `--web` uses:
// the same renderer, the same artifact and the same opener, so neither surface
// can grow a second answer to "what does the diagram look like". See
// internal/cli/internal/webartifact.
//
// With --out the file the operator named is the one that opens; without it the
// document went to standard output, which is nothing a browser can be pointed
// at, so a copy is written where the compatibility surface writes one. Opening
// never fails the export: the document is already delivered by the time this
// runs.
func openExportedDocument(cmd *cobra.Command, opts exportOptions, data []byte) error {
	if !opts.open {
		return nil
	}
	var err error
	path := strings.TrimSpace(opts.outPath)
	if path == "" {
		written, err := webartifact.WriteBytes(data)
		if err != nil {
			return fmt.Errorf("--%s: %w", exportOpenFlag, err)
		}
		path = written
		// The export wrote the document to standard output, so this copy is a
		// file nothing has mentioned yet. With --out the export has already
		// printed where the document is, and naming it again in a second
		// vocabulary reads as a second file.
		webartifact.ReportArtifact(cmd.ErrOrStderr(), path)
	} else {
		path, err = resolveOutputPath(path)
		if err != nil {
			return err
		}
	}
	opened := fileopen.Open(cmd.Context(), path, fileopen.Options{Skip: opts.skipOpen})
	webartifact.ReportOpen(cmd.ErrOrStderr(), webartifact.Result{
		Path: path, Opened: opened.Opened, Reason: opened.Reason,
	})
	return nil
}
