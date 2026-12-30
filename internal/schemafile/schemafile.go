// Package schemafile loads local schema definition files into Ptah's schema IR.
package schemafile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/zclconf/go-cty/cty"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/dbmlparse"
	"ptah.run/internal/dburlext"
	urlservices "ptah.run/internal/dburlext/builtin"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/projectedvolume"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/schemamerge"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/valuecontext"
)

// Options configures schema file loading.
type Options struct {
	// ProjectVars holds typed project-environment overrides for unscoped files.
	ProjectVars map[string]cty.Value
	// Contexts binds database interpretation before source dependency collection.
	Contexts schemaext.ValueContextRuntime
	// DatabaseURL supplies the target address for context binding and absolute
	// source references. The URL is never stored in the desired model or
	// included in source errors.
	DatabaseURL string

	Dialect string
	// NameFolding is how the target compares database and table names, as a
	// connection read it ([catalog.ServerInfo.NameFolding]). The zero value
	// is a load no connection answered, and a SQL schema file is then read
	// without it; see [parser.WithNameFolding].
	NameFolding catalog.NameFolding
	// YAML selects the feature owners whose models a YAML schema file may
	// declare, usually the YAML set of the runtime the caller renders and
	// compares with. Loading a YAML file refuses the zero value; pass
	// yamlext.None to read the frontend's own keys only.
	YAML yamlext.Set
	// SQL selects the feature owners whose syntax a SQL schema file may
	// carry, usually the SQL set of the runtime the caller renders and
	// compares with. Loading a SQL file refuses the zero value; pass
	// sqlext.None to read the shared grammar only.
	SQL sqlext.Set
	// HCL selects the feature owners whose blocks an HCL schema file may
	// carry, usually the HCL set of the runtime the caller renders and
	// compares with. Loading an HCL file refuses the zero value; pass
	// hclext.None to read the HCL reader's own blocks only.
	HCL hclext.Set
	// CoverageVocabulary is the coverage kinds an HCL or SQL document's
	// `ptah:not-described` header may name, usually the vocabulary of the
	// runtime the caller compares with. The zero value holds the common kinds
	// only, so a header naming an owner's kind, such as a YDB changefeed, is
	// refused.
	CoverageVocabulary coverage.Vocabulary
	// Relations says which table a standalone feature object is attached to,
	// usually the runtime the caller compares with, so a DROP TABLE in a SQL
	// file removes the objects the server drops with the table. Without it, a
	// DROP TABLE in a load whose model holds a standalone object is refused.
	Relations featureselect.RelationRuntime
	// IgnoreUnknownHCLNames accepts and drops HCL names Ptah's schema HCL
	// parser does not model instead of refusing the file.
	//
	// The split is by COMMAND TREE, not by file format. It is set only by
	// internal/cli/atlas -- `schema apply`, `schema inspect`, `schema diff`,
	// `schema plan`, `schema plan validate` and `migrate diff` on the
	// Atlas-compatible binary -- which consumes files written for another tool
	// and must not refuse a construct that tool accepts and ignores.
	//
	// It is left off everywhere else, including the native `ptah schema`
	// commands that share this loader through internal/atlassource: there the
	// file is read by Ptah's own CLI, where an unmodeled name is a user error
	// worth naming rather than dropping. Every shared option struct on that
	// path carries the flag explicitly rather than defaulting it on, because
	// defaulting it on is exactly how the native commands became tolerant
	// without anyone intending it.
	//
	// Set [Options.ReportIgnored] alongside it. Matching a documented tolerance
	// is defensible; matching it in SILENCE is not, and a `procedure` block
	// dropped from a schema file is a stored routine the author believes is
	// managed (stokaro/ptah#1709).
	IgnoreUnknownHCLNames bool

	// SQLTypeNames is what the column types of a SQL schema file mean on an
	// engine whose renderer maps portable type names, SQL Server today.
	//
	// Like [Options.IgnoreUnknownHCLNames], the split is by COMMAND TREE.
	// internal/cli/atlas selects [sqlschema.EngineTypeNames]: the community
	// binary runs a SQL schema file on its dev database, so varchar(20) there
	// is SQL Server's single-byte varchar and boolean is refused. The native
	// `ptah` commands leave the zero value, [sqlschema.PortableTypeNames], and
	// read a SQL schema file in the portable names a Go struct or a YAML file
	// declares (stokaro/ptah#7372).
	SQLTypeNames sqlschema.TypeNames

	// ReportIgnored receives one warning line per top-level name accepted and
	// dropped under [Options.IgnoreUnknownHCLNames], naming the construct and
	// the line it was written on, and one per construct a DBML document
	// declares and the schema model drops (see loadDBMLFile).
	//
	// nil sends them to the run ctx carries, as every reader warning goes,
	// and discards them outside a run, which is what the community binary
	// does; see [warningsTo]. Where the tolerance is off, as on the native
	// surface, an unmodeled HCL name is refused, so only the DBML constructs
	// are reported there.
	//
	// The wording matches the project-file channel
	// (dbcli.ReportIgnoredAtlasConstructs) on purpose: the same product should
	// not describe an ignored atlas.hcl block and an ignored schema-file block
	// in two different sentences.
	ReportIgnored io.Writer

	// Notices receives one warning line per name a SQL file writes longer than
	// the identifier limit of a server that cuts it, such as a 64-byte foreign
	// key name on PostgreSQL, and per constraint it drops and adds again
	// differently. The read records the object under the name the server keeps
	// either way. nil sends them to the run ctx carries, and outside a run
	// leaves the reader unaware of them; see [warningsTo].
	Notices io.Writer

	// Vars supplies values for the `variable` blocks of an HCL schema file, as
	// `--var` spells them. See [atlashcl.Options.Vars].
	//
	// Other schema file formats ignore it: YAML and SQL have no variables, and
	// silently accepting a value for one there would suggest they do.
	Vars []string

	// VarValues supplies already-decoded variable values for the load, and is
	// what an atlas.hcl `data "hcl_schema" { vars }` block reaches this loader
	// through. See [atlashcl.Options.VarValues] for why the decoded map is not
	// re-spelled as `--var` text.
	//
	// [LoadSources] sets it per source, which is the whole point: the pinned
	// Atlas community binary scopes a data source's vars to the files
	// that data source selects and passes no `--var` into them at all.
	VarValues map[string]string

	// SchemaScope names the one schema this run is limited to. Empty means the
	// run is realm-scoped and every schema the source declares is reachable.
	//
	// When it is set, an HCL desired state declaring more than one top-level
	// `schema` block is REFUSED. Ptah otherwise loaded such a document, narrowed
	// it to the scope and reported success, so `schema diff --from one.hcl --to
	// two-schemas.hcl` answered "Schemas are synced" and `migrate diff` wrote a
	// migration covering half the document -- silently, at exit 0. The pinned
	// Atlas community binary v1.3.0 refuses the same run with `cannot use HCL
	// with more than 1 schema when <flag> is limited to schema %q`.
	//
	// Unlike [Options.IgnoreUnknownHCLNames] this is NOT split by command tree.
	// Every caller that knows the URLs its run is scoped by sets it, and the
	// native `ptah schema inspect` and `ptah schema diff` reach this loader
	// through the same shared packages, so they gate too. Measured with the
	// derivation removed and put back, `ptah schema inspect --schema-file
	// two-schemas.hcl --dev-url sqlite://dv?mode=memory` went from exit 0
	// describing one schema to exit 2 naming both blocks.
	//
	// That is deliberate rather than an accident of sharing. Narrowing a desired
	// state to the scope and reporting success is a wrong answer on any surface,
	// and the escape hatch is the run's own URL: a realm-scoped one describes
	// every schema the document declares. Callers with no URL to derive from --
	// a Go-annotation desired state, internal/schemaload, `ptah schema
	// test` -- leave it empty and are unaffected.
	//
	// Use [ScopeFromURLs] to derive it, so every caller picks the same flag.
	SchemaScope string

	// SchemaScopeFlag names the flag that limited the run, spelled the way the
	// community binary's own message spells it -- `dev-url`, `url`, with no
	// leading dashes -- so the leading sentence stays byte-identical to the one
	// a script may be matching on. Ignored when SchemaScope is empty.
	SchemaScopeFlag string

	// RequestedSchemas names the schemas a run selected, one name per value: the
	// surface that read the flag has already split its value, so a comma is part
	// of the name it appears in. UnrequestedSchemas says what happens to a
	// top-level HCL `schema` block outside them. A SQL document is not held to
	// the selection, on either binary. An empty selection refuses nothing.
	RequestedSchemas   []string
	UnrequestedSchemas UnrequestedSchemaPolicy

	// collect gathers the top-level `schema` blocks of every HCL file one load
	// reached, so the [Options.SchemaScope] gate counts the whole desired state
	// -- a directory of HCL files, or several --to files -- rather than one file
	// at a time. It is unexported because only the entry points below may own
	// it: a caller-supplied collector would make the gate run twice for a
	// directory, once per entry and once for the whole.
	collect *schemaBlockCollector

	// deferTableSettings receives the table settings an HCL file declares in
	// blocks of their own, so a schema directory attaches them once every file
	// is merged: a `hypertable` block and its table may sit in different
	// files. Unexported for the reason collect is.
	deferTableSettings func(atlashcl.TableSetting)

	// orderedSQL reads one explicit file list or import chain as a script.
	orderedSQL bool

	// schemaNames are the names a file of this load may use beside its own,
	// from the source it belongs to; see [ShareSchemaNames]. Unexported for
	// the reason collect is.
	schemaNames atlashcl.SchemaNames
}

// schemaBlockCollector accumulates the top-level `schema` blocks of one load.
type schemaBlockCollector struct {
	blocks []atlashcl.SchemaBlock
}

func (c *schemaBlockCollector) record(block atlashcl.SchemaBlock) {
	c.blocks = append(c.blocks, block)
}

// recordSchemaBlock is the recorder handed to the HCL parser, nil when no entry
// point owns a collector (which is every caller that left SchemaScope empty as
// well as the nested loads of a directory's entries).
func (o Options) recordSchemaBlock() func(atlashcl.SchemaBlock) {
	if o.collect == nil {
		return nil
	}
	return o.collect.record
}

// ScopeFromURLs picks the schema an Atlas-compatible run is limited to, and
// names the flag that limited it.
//
// The dev URL is consulted before the target because that is the order the
// pinned Atlas community binary v1.3.0 reports. Measured on PostgreSQL 17.10
// with a two-schema HCL desired state, one throwaway database per side:
//
//	--url realm  --dev-url ?search_path=public  ->  "…when dev-url is limited to schema \"public\""
//	--url ?search_path=public  --dev-url realm  ->  "…when url is limited to schema \"public\""
//
// so a run with both limited reports dev-url, which is what `schema apply` on
// two SQLite URLs prints.
//
// An empty targetURL is the shape `schema inspect` and `migrate diff` have:
// there is no second URL to consult. targetFlag is the flag that URL came from,
// spelled without leading dashes to match the binary's message, so
// `schema plan validate` reports `from` rather than a flag it does not have.
func ScopeFromURLs(devURL, targetURL, targetFlag string) (scope, flag string) {
	if selected, limited := schemaselection.URLScope(devURL); limited {
		return selected, "dev-url"
	}
	if selected, limited := schemaselection.URLScope(targetURL); limited {
		return selected, targetFlag
	}
	return "", ""
}

// gateSchemaScope runs one load with a collector attached and applies the
// [Options.SchemaScope] gate to everything it reached.
//
// A nested load -- a directory entry, or one of several --to files -- finds the
// collector already set and just contributes to it, so the count is the desired
// state's and the refusal is reported once.
func gateSchemaScope(ctx context.Context, opts Options, paths []string, load func(Options) (*schemamodel.Database, error)) (*schemamodel.Database, error) {
	if opts.Contexts != nil && opts.Dialect != "" {
		selected, err := opts.Contexts.ResolveTarget(opts.Dialect)
		if err != nil {
			return nil, err
		}
		opts.Dialect = selected.Name()
	}

	topLevel := opts.collect == nil
	if topLevel {
		opts.collect = &schemaBlockCollector{}
	}
	db, err := load(opts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if topLevel {
		// A primary key name on an engine whose grammar has no named primary
		// key is dropped where the key is created, so a load that names its
		// dialect refuses it whatever format declared it. A load with no
		// dialect cannot tell; the render refuses the name per target
		// (internal/modelast) and the comparison per server
		// (migration/schemadiff), which a desired state from --schema-cmd or
		// an external schema reaches too.
		if err := schemaprep.ValidatePrimaryKeyNames(db, opts.Dialect); err != nil {
			return nil, err
		}
		if err := valuecontext.BindSource(ctx, opts.Contexts, opts.Dialect, opts.DatabaseURL, db); err != nil {
			return nil, err
		}
		if err := opts.checkRequestedSchemas(opts.collect.blocks, paths); err != nil {
			return nil, err
		}
		if err := opts.checkSchemaScope(opts.collect.blocks); err != nil {
			return nil, err
		}
	}
	return db, nil
}

// UnrequestedSchemaPolicy is what a load does with a top-level HCL `schema` block
// outside [Options.RequestedSchemas]. A refusal uses the pinned Atlas community
// binary's words, measured on v1.4.0: `schema "main" from paths ["schema.hcl"] is
// not requested (all schemas in HCL must be requested)`.
type UnrequestedSchemaPolicy int

const (
	// NarrowToRequestedSchemas loads the block and refuses nothing. The read
	// that describes the desired state then keeps the requested schemas only.
	NarrowToRequestedSchemas UnrequestedSchemaPolicy = iota
	// RefuseUnnarrowableSchemas narrows as [NarrowToRequestedSchemas] does where
	// the engine has schemas to choose from, and refuses the block on an engine
	// with a single namespace ([descriptor.SchemaSelectionSingle]). It is for a
	// run that describes the document by reading it back from a database, as
	// the default compatibility `schema inspect` does: on such an engine the
	// read describes the one namespace whatever the selection names, so
	// accepting the block would ignore the selection rather than narrow to it.
	RefuseUnnarrowableSchemas
	// RefuseUnrequestedSchemas refuses every block outside the selection, as the
	// community binary does on every engine. Strict compatibility selects it.
	RefuseUnrequestedSchemas
)

// checkRequestedSchemas refuses a top-level `schema` block outside
// [Options.RequestedSchemas], where [Options.UnrequestedSchemas] says the run
// cannot narrow to them. paths are the sources the run named, as the community
// binary lists them.
func (o Options) checkRequestedSchemas(blocks []atlashcl.SchemaBlock, paths []string) error {
	if len(o.RequestedSchemas) == 0 || !o.refusesUnrequestedSchemas() {
		return nil
	}
	for _, block := range blocks {
		if !slices.Contains(o.RequestedSchemas, block.Name) {
			return fmt.Errorf("schema %q from paths %q is not requested (all schemas in HCL must be requested)", block.Name, paths)
		}
	}
	return nil
}

// refusesUnrequestedSchemas reports whether [Options.UnrequestedSchemas] refuses
// a block outside the selection on this run's dialect.
func (o Options) refusesUnrequestedSchemas() bool {
	switch o.UnrequestedSchemas {
	case RefuseUnrequestedSchemas:
		return true
	case RefuseUnnarrowableSchemas:
		described, _ := platform.Lookup(o.Dialect)
		return described.Schemas.Selection == descriptor.SchemaSelectionSingle
	default:
		return false
	}
}

// checkSchemaScope refuses a desired state that declares more schemas than the
// run can reach.
//
// The leading sentence is the community binary's, kept so a script matching on
// it keeps working. What follows is Ptah going past it: that binary names
// neither the file nor the blocks, which leaves an operator holding a generated
// document with nothing to grep for.
//
// A document declaring one schema that is not the one the URL names is refused
// as the community binary refuses it, where a URL names a schema inside a
// database: the run cannot reach that schema, and a plan would create it. A URL
// naming a database answers through its own refusal, which says more.
func (o Options) checkSchemaScope(blocks []atlashcl.SchemaBlock) error {
	if o.SchemaScope == "" || len(blocks) == 0 {
		return nil
	}
	if len(blocks) == 1 {
		block := blocks[0]
		described, _ := platform.Lookup(o.Dialect)
		if block.Name == o.SchemaScope || described.Schemas.Selection != descriptor.SchemaSelectionSearchPath {
			return nil
		}
		return fmt.Errorf("mismatched HCL and database schemas: %q <> %q: %s is limited to schema %q, and %s:%d declares %q",
			o.SchemaScope, block.Name, o.SchemaScopeFlag, o.SchemaScope, block.Filename, block.Line, block.Name)
	}
	declared := make([]string, 0, len(blocks))
	for _, block := range blocks {
		declared = append(declared, fmt.Sprintf("%q at %s:%d", block.Name, block.Filename, block.Line))
	}
	return fmt.Errorf(
		"cannot use HCL with more than 1 schema when %s is limited to schema %q: %d top-level schema blocks are declared: %s",
		o.SchemaScopeFlag, o.SchemaScope, len(blocks), strings.Join(declared, ", "),
	)
}

// Load reads one local schema file from either a plain path or file:// URL.
func Load(ctx context.Context, rawURL string, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := LocalFilePath(rawURL)
	if err != nil {
		return nil, err
	}
	return LoadPath(ctx, path, opts)
}

// LoadPath reads one local schema source from a resolved filesystem path: a
// single schema file, or a directory of schema files (see [loadSchemaDir]).
// The source is the whole desired state. One of several belongs to
// [LoadSource].
func LoadPath(ctx context.Context, path string, opts Options) (*schemamodel.Database, error) {
	return LoadSource(ctx, Source{Path: path}, opts)
}

// LoadSource reads one source on its own. A command that takes several sources
// and keeps a database of each passes them through [ShareSchemaNames] first,
// and loads the sources that returns.
func LoadSource(ctx context.Context, source Source, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := source.localPath()
	if err != nil {
		return nil, err
	}
	return gateSchemaScope(ctx, opts, []string{path}, func(opts Options) (*schemamodel.Database, error) {
		named, err := ShareSchemaNames(ctx, []Source{source}, opts)
		if err != nil {
			return nil, err
		}
		return loadPath(ctx, path, named[0].apply(opts))
	})
}

// loadPath reads the schema file or the schema directory at path as part of a
// load that has read the names of its schema blocks.
func loadPath(ctx context.Context, path string, opts Options) (*schemamodel.Database, error) {
	resolved, isDir, err := statSchemaPath(path)
	if err != nil {
		return nil, err
	}
	if isDir {
		return loadSchemaDir(ctx, resolved, opts)
	}
	return loadSchemaFile(ctx, resolved, opts)
}

// loadSchemaDirEntry reads one entry of a schema directory, together with the
// statements of a SQL entry, which the declaration ledger replays (see
// [guardedObjects] and [tableStatements]). Another format has none.
//
// It exists so a directory source cannot recurse: an entry that turns out to be
// a directory refuses here instead of being read as another schema directory.
// That covers the case [os.ReadDir] cannot see, a symlink to a directory, which
// it reports as a symlink rather than as a directory.
func loadSchemaDirEntry(ctx context.Context,
	path string, opts Options, earlier *sqlschema.Document,
) (*schemamodel.Database, *ast.StatementList, error) {
	resolved, isDir, err := statSchemaPath(path)
	if err != nil {
		return nil, nil, err
	}
	if isDir {
		return nil, nil, isDirectoryError(resolved)
	}
	if strings.EqualFold(filepath.Ext(resolved), dirSQLExtension) {
		db, statements, err := loadSQLFileWithStatements(ctx, resolved, opts, earlier)
		if err != nil {
			return nil, nil, err
		}
		// This arm bypasses loadSchemaFile to keep the statements, so it
		// applies the format limits itself. A directory entry that skipped
		// them would be the one route where the round trip is still
		// destructive.
		db, err = withFormatLimits(db, resolved, opts.CoverageVocabulary)
		if err != nil {
			return nil, nil, err
		}
		return db, statements, nil
	}
	db, err := loadSchemaFile(ctx, resolved, opts)
	if err != nil {
		return nil, nil, err
	}
	return db, nil, nil
}

// statSchemaPath resolves a caller-supplied path through the CLI path guard and
// reports whether it names a directory.
func statSchemaPath(path string) (resolved string, isDir bool, err error) {
	resolved, err = pathguard.ResolveCLIPath(path)
	if err != nil {
		return "", false, fmt.Errorf("resolve schema file path: %w", err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, &MissingPath{Path: resolved, Err: err}
		}
		return "", false, fmt.Errorf("stat schema file: %w", err)
	}
	return resolved, info.IsDir(), nil
}

// loadSchemaFile reads one schema file, chosen by extension, and records what
// the chosen format cannot express.
func loadSchemaFile(ctx context.Context, resolved string, opts Options) (*schemamodel.Database, error) {
	database, err := parseSchemaFile(ctx, resolved, opts)
	if err != nil {
		return nil, err
	}
	return withFormatLimits(database, resolved, opts.CoverageVocabulary)
}

// yamlOnlyExtensions are the extensions [withFormatLimits] treats as the YAML
// surface.
var yamlOnlyExtensions = []string{".yaml", ".yml"}

// withFormatLimits records the object families the format this document was
// written in cannot express, so its silence about one is not read as a request
// to drop it.
//
// It is recorded HERE rather than in each parser: the parsers answer what a
// DOCUMENT declares, and atlashclrender writes that answer back out, so a limit
// invented during parsing would appear as a `ptah:not-described` header nobody
// wrote.
//
// An owner's coverage kinds come from the owner. It states, with the kinds it
// registers, which of them a format has no spelling for, and the load reads
// that statement from its vocabulary ([coverage.Vocabulary.FormatLimits]). A
// load whose vocabulary does not select an owner records none of that owner's
// kinds.
//
// Each rule here is a measurement of the surface rather than a reading of its
// documentation:
//
//   - Only `.sql` has CREATE VIRTUAL TABLE. The SQLite owner's coverage says
//     so: a SQLite SQL document enrolls virtual tables and the other formats
//     make no claim, so silence about a live virtual table is intent only in
//     `.sql` (stokaro/ptah#1028).
//   - Only HCL and a Go schema express a SQL Server synonym or an extended
//     property. YAML has no key for either, and the SQL parser's conversion
//     produces none, so a `.sql` document naming CREATE SYNONYM still loads a
//     database with none (stokaro/ptah#1031). The same two formats express a
//     TimescaleDB hypertable and continuous aggregate; their owner enrolls
//     that knowledge in those sources, and every other format leaves it
//     undescribed (stokaro/ptah#1026).
//   - The YAML surface has a top-level key for tables, enums, extensions,
//     functions, views, matviews, triggers, roles, grants, default privileges
//     and row-level security, and NONE for a sequence, a domain, a composite
//     type or a range. Without these records a YAML schema declaring one
//     table plans `DROP SEQUENCE`, `DROP DOMAIN` and `DROP TYPE` against a
//     database holding one of each. A range type is the PostgreSQL type
//     owner's, which reads no YAML, so a YAML document enrolls no range
//     coverage and its silence about a range is uninspected without a record.
//   - YAML, Go, and YQL schemas express a YDB topic. HCL and DBML cannot,
//     and SQL without the YDB dialect cannot either. Those sources must not
//     request DROP TOPIC by omission.
//   - YAML, Go, and YQL express a YDB resource pool or classifier. HCL
//     and DBML have no block for either. SQL outside the YDB dialect
//     does not produce them.
//   - Only YAML and a Go schema express a YDB async replication or transfer.
//     HCL has no block for either, and neither the SQL parser nor DBML
//     produces one, so a document in those formats applied to a YDB database
//     holding one would otherwise plan `DROP ASYNC REPLICATION ... CASCADE`,
//     which drops the replica tables with it.
//   - HCL and DBML have no spelling for a YDB column family either, so they
//     cannot say where a column sits. They enroll no column family coverage,
//     which leaves the families the database holds unmanaged: the comparison
//     keeps them, columns included. Measured on YDB 26.2.1.14 and 25.1.4.7
//     without that, a table with a column in family cold, inspected through
//     `ptah-compat schema inspect` and applied back from that HCL, planned
//     `ALTER COLUMN body SET FAMILY default`, and a rebuild the same document
//     asked for kept the family but moved the column out of it.
//   - Of the formats here, YAML and YQL declare a YDB secret, as a Go schema
//     does; HCL, DBML and other SQL have no spelling for one. Those make no
//     claim about the secret namespace, so applying one to a database that
//     holds a secret keeps it rather than planning `DROP SECRET`, which loses
//     a value nothing can read back. A YDB external data source, an external
//     table, an async replication and a transfer are the same: YAML, YQL and
//     a Go schema declare them, and the other formats make no claim about
//     their namespaces.
func withFormatLimits(database *schemamodel.Database, resolved string, vocabulary coverage.Vocabulary) (*schemamodel.Database, error) {
	if database == nil {
		return nil, nil
	}
	extension := strings.ToLower(filepath.Ext(resolved))
	kinds := vocabulary.FormatLimits(documentFormats[extension])
	if slices.Contains(yamlOnlyExtensions, extension) {
		kinds = append(kinds, coverage.Sequence, coverage.Domain, coverage.Composite)
	}
	if extension == dbmlExtension {
		kinds = append(kinds, dbmlCannotExpress()...)
	}
	records, err := unsupportedByFormat(vocabulary, kinds...)
	if err != nil {
		return nil, err
	}
	if len(records) > 0 {
		database.NotDescribed = database.NotDescribed.With(records...)
	}
	return database, nil
}

// IsDocument reports whether path has a supported schema file extension.
func IsDocument(path string) bool {
	_, ok := documentFormats[strings.ToLower(filepath.Ext(path))]
	return ok
}

// documentFormats maps a document's extension to the format an owner states
// its limits for.
var documentFormats = map[string]coverage.Format{
	dirHCLExtension: coverage.FormatHCL,
	dbmlExtension:   coverage.FormatDBML,
	".yaml":         coverage.FormatYAML,
	".yml":          coverage.FormatYAML,
	dirSQLExtension: coverage.FormatSQL,
}

// dbmlExtension is the one a DBML document carries.
const dbmlExtension = ".dbml"

// dbmlCannotExpress is every object family DBML has no syntax for.
//
// It is the widest boundary any format here declares, and deliberately so: DBML
// describes tables, columns, enums, indexes and references, and nothing else.
// Every other family in the closed list is absent from the grammar, so a live
// database holding one is holding something a DBML desired state never spoke
// about -- and silence that is not read as intent is the difference between
// "the document did not ask for this" and "the document asked for it to go"
// (stokaro/ptah#2065).
//
// [coverage.Schema] is not in the list. DBML qualifies a name with a schema, so
// a document can say which schema an object belongs to, and no other format
// here declares that kind either. Neither is a range type: it is the
// PostgreSQL type owner's, which reads no DBML, so a DBML document enrolls no
// range coverage and its silence about a range is uninspected without a
// record.
func dbmlCannotExpress() []coverage.Kind {
	return []coverage.Kind{
		coverage.Composite,
		coverage.Domain,
		coverage.Extension,
		coverage.MaterializedView,
		coverage.Policy,
		coverage.Role,
		coverage.Routine,
		coverage.Sequence,
		coverage.Trigger,
		coverage.View,
	}
}

// loadDBMLFile reads a DBML document.
//
// What the document declares and the schema model cannot carry -- a Project
// block, a TableGroup, a Records block -- goes to [Options.ReportIgnored],
// which is the channel that already exists for a top-level construct accepted
// and dropped. Deliberately not a second one: the same product should not
// describe an ignored HCL block and an ignored DBML block in two different
// sentences.
func loadDBMLFile(ctx context.Context, resolved string, opts Options) (*schemamodel.Database, error) {
	contents, err := os.ReadFile(resolved)
	if err != nil {
		return nil, fmt.Errorf("read schema file %s: %w", resolved, err)
	}
	text := strings.TrimPrefix(string(contents), "\ufeff")
	header, err := coverage.DecodeHeader(text, coverage.Vocabulary{}, nil)
	if err != nil {
		return nil, fmt.Errorf("read DBML schema coverage header in %s: %w", resolved, err)
	}
	database, err := dbmlparse.Parse(text, dbmlparse.Options{
		File:         resolved,
		OnDiagnostic: dbmlLossReporter(ctx, opts.ReportIgnored),
	})
	if err != nil {
		return nil, err
	}
	database.NotDescribed = database.NotDescribed.Merge(header)
	return database, nil
}

// dbmlLossReporter adapts the parser's diagnostics onto the loader's writer,
// or the run's (see [warningsTo]), and returns nil when nobody is listening so
// the parse does no work for a report that goes nowhere.
func dbmlLossReporter(ctx context.Context, out io.Writer) func(string) {
	out = warningsTo(ctx, out)
	if out == nil {
		return nil
	}
	return func(message string) {
		line := "schema file " + message
		_ = rundiag.Warn(ctx, out, rundiag.IgnoredSchemaFileSettings, rundiag.Record{Key: line, Line: line})
	}
}

// unsupportedByFormat is what every limit in this file is: the object family
// cannot be expressed by the format the document is written in.
//
// The reason follows from a fact Ptah already holds -- which format this is --
// rather than from anything read out of a database or from a selection the run
// was given, and a surface that can say so tells an author to use a format that
// has the syntax instead of leaving them to guess (stokaro/ptah#1346).
//
// Each kind has to be one vocabulary names, and one it does not name is
// refused. The vocabulary is the list a document writer checks a record
// against, so a record of another kind loads and then fails where a document
// is written from the schema, such as `schema inspect --dev-url` of the file.
func unsupportedByFormat(vocabulary coverage.Vocabulary, kinds ...coverage.Kind) ([]coverage.Object, error) {
	records := make([]coverage.Object, 0, len(kinds))
	for _, kind := range kinds {
		if _, err := vocabulary.ParseKind(string(kind)); err != nil {
			return nil, fmt.Errorf("record a kind the document format cannot express: %w", err)
		}
		records = append(records, coverage.Object{
			Kind:       kind,
			Reason:     coverage.Unsupported,
			Provenance: coverage.DerivedFromFact,
		})
	}
	return records, nil
}

func parseSchemaFile(ctx context.Context, resolved string, opts Options) (*schemamodel.Database, error) {
	switch strings.ToLower(filepath.Ext(resolved)) {
	case ".hcl":
		return atlashcl.ParseFileWithOptions(ctx, resolved, atlashcl.Options{
			Dialect:            opts.Dialect,
			IgnoreUnknownNames: opts.IgnoreUnknownHCLNames,
			RecordIgnored:      ignoredNameReporter(ctx, opts.ReportIgnored),
			RecordSchemaBlock:  opts.recordSchemaBlock(),
			DeferTableSettings: opts.deferTableSettings,
			SchemaNames:        opts.schemaNames,
			Vars:               opts.Vars,
			VarValues:          opts.VarValues,
			ProjectVars:        opts.ProjectVars,
			CoverageVocabulary: opts.CoverageVocabulary,
			HCL:                opts.HCL,
		})
	case ".yaml", ".yml":
		return yamlschema.ParseFile(ctx, opts.YAML, resolved)
	case ".sql":
		return loadSQLFileTree(ctx, resolved, opts)
	case ".dbml":
		return loadDBMLFile(ctx, resolved, opts)
	default:
		return nil, fmt.Errorf("unsupported schema file extension %q: only .yaml, .yml, .hcl, .sql, and .dbml are supported", filepath.Ext(resolved))
	}
}

// dirSQLExtension and dirHCLExtension are the two mutually exclusive formats a
// schema DIRECTORY may hold.
//
// A directory is deliberately narrower than a single file, which also accepts
// .yaml and .yml: the pinned Atlas community binary reads a directory of
// .sql or of .hcl and reports `contains neither SQL nor HCL files` otherwise,
// and this surface must not accept a directory that binary refuses. A YAML
// schema is still a schema source — one file at a time.
const (
	dirSQLExtension = ".sql"
	dirHCLExtension = ".hcl"
)

// loadSchemaDir reads a directory of schema files as one desired state.
//
// The rules are measured against the pinned Atlas community binary v1.3.0 on
// SQLite, one fixture per rule:
//
//   - a directory of .sql files loads in filename order;
//   - a directory of .hcl files loads the same way;
//   - a directory holding both refuses as ambiguous, naming the first of each;
//   - files with any other extension are ignored, so a README next to the
//     schema costs nothing;
//   - a directory with neither refuses;
//   - a subdirectory refuses — there is no recursion;
//   - a file that declares an object an earlier file already declared refuses,
//     because the files are a script and not a set (see schemadir_order.go).
//
// The subdirectory rule is applied to BOTH formats, which is one deliberate
// divergence: that binary refuses a subdirectory inside a SQL directory and
// silently ignores one inside an HCL directory. Silently ignoring a directory
// that may hold schema files is the behavior worth not copying, and refusing
// can never accept a source that binary rejects.
//
// atlas.sum still wins: a directory carrying one is a migration directory on
// both surfaces, replayed rather than read, and saying so here keeps the two
// spellings from disagreeing when this loader is reached directly.
func loadSchemaDir(ctx context.Context, dir string, opts Options) (*schemamodel.Database, error) {
	names, format, err := schemaDirFiles(dir)
	if err != nil {
		return nil, err
	}
	if format == schemaDirFormatSQL && readsAsLoad(opts) {
		var script sqlScript
		if err := script.addDir(names); err != nil {
			return nil, err
		}
		return script.read(ctx, opts)
	}

	merged := &schemamodel.Database{}
	document := sqlschema.NewDocument(merged)
	var settings []atlashcl.TableSetting
	opts.deferTableSettings = func(setting atlashcl.TableSetting) { settings = append(settings, setting) }
	if err := readSchemaDirInto(ctx, names, format, opts, merged, document); err != nil {
		return nil, err
	}
	if err := document.ResolveReferences(opts.Dialect); err != nil {
		return nil, err
	}
	if err := atlashcl.AttachTableSettings(merged, settings); err != nil {
		return nil, err
	}
	schemamodel.Finalize(merged)
	return merged, nil
}

// readSchemaDirInto reads the files of a schema directory, names in the order
// [schemaDirFiles] gives them, onto merged, each against document, what the
// load read before it. The directory's own files are also checked against
// each other by its ledger.
func readSchemaDirInto(ctx context.Context,
	files []schemaDirFile, format schemaDirFormat, opts Options,
	merged *schemamodel.Database, document *sqlschema.Document,
) error {
	ledger := newDirDeclarations(opts.Dialect, opts.NameFolding)
	for _, file := range files {
		db, statements, err := loadSchemaDirEntry(ctx, file.path, opts, document)
		if err != nil {
			return err
		}
		if err := ledger.admit(file.name, fileDeclarations(file.name, db, statements, format)); err != nil {
			return err
		}
		if err := schemamerge.Append(merged, db); err != nil {
			return err
		}
	}
	return nil
}

// schemaDirFiles returns the files of a schema directory in the order they are
// read, and their format, refusing a directory [loadSchemaDir] does not read.
func schemaDirFiles(dir string) ([]schemaDirFile, schemaDirFormat, error) {
	listing, err := listSchemaDir(dir)
	if err != nil {
		return nil, 0, err
	}
	if listing.hasAtlasSum {
		return nil, 0, fmt.Errorf(
			"%q is a migration directory (it contains %s), not a schema directory",
			filepath.Base(dir), atlasSumFileName,
		)
	}
	sqlNames, hclNames, subdirNames := listing.sql, listing.hcl, listing.subdirs
	if len(sqlNames) > 0 && len(hclNames) > 0 {
		return nil, 0, fmt.Errorf("ambiguous schema: both SQL and HCL files found: %q, %q", sqlNames[0].name, hclNames[0].name)
	}
	names := sqlNames
	format := schemaDirFormatSQL
	if len(names) == 0 {
		names = hclNames
		format = schemaDirFormatHCL
	}
	if len(names) == 0 {
		return nil, 0, fmt.Errorf("%q contains neither SQL nor HCL files", filepath.Base(dir))
	}
	if len(subdirNames) > 0 {
		return nil, 0, isDirectoryError(filepath.Join(dir, subdirNames[0]))
	}
	return names, format, nil
}

// schemaDirFile records the public name and the filesystem path to read.
type schemaDirFile struct {
	name string
	path string
}

// schemaDirListing is a schema directory's entries, split the way
// [loadSchemaDir] reads them. Each list is in filename order, which is the
// order the files are merged in.
type schemaDirListing struct {
	sql         []schemaDirFile
	hcl         []schemaDirFile
	subdirs     []string
	hasAtlasSum bool
}

// listSchemaDir reads dir and sorts its entries into [schemaDirListing]. A
// file with any other extension is left out.
func listSchemaDir(dir string) (schemaDirListing, error) {
	visible, err := projectedvolume.Visible(os.DirFS(dir))
	if err != nil {
		return schemaDirListing{}, fmt.Errorf("read schema directory: %w", err)
	}
	entries, err := fs.ReadDir(visible, ".")
	if err != nil {
		return schemaDirListing{}, fmt.Errorf("read schema directory: %w", err)
	}
	_, sumErr := fs.Stat(visible, atlasSumFileName)
	listing := schemaDirListing{hasAtlasSum: sumErr == nil}
	for _, entry := range entries {
		if entry.IsDir() {
			listing.subdirs = append(listing.subdirs, entry.Name())
			continue
		}
		name := entry.Name()
		file := schemaDirFile{name: name, path: filepath.Join(dir, filepath.FromSlash(projectedvolume.SourcePath(visible, name)))}
		switch strings.ToLower(filepath.Ext(name)) {
		case dirSQLExtension:
			listing.sql = append(listing.sql, file)
		case dirHCLExtension:
			listing.hcl = append(listing.hcl, file)
		}
	}
	return listing, nil
}

// IsHCLSchemaDir reports whether dir is a schema directory [LoadPath] reads as
// HCL: it carries no atlas.sum, and it holds at least one .hcl file and no .sql
// file.
//
// It is the loader's own format decision, for a caller that has to know before
// loading whether a directory is already a schema definition or a SQL script a
// dev database has to run. A directory holding both formats, or neither, or one
// that cannot be read answers false; the loader refuses each of those itself
// when it is reached.
func IsHCLSchemaDir(dir string) bool {
	listing, err := listSchemaDir(dir)
	if err != nil {
		return false
	}
	return !listing.hasAtlasSum && len(listing.hcl) > 0 && len(listing.sql) == 0
}

// atlasSumFileName is the marker that makes a directory a migration directory
// rather than a schema directory. It is spelled here rather than imported so
// this package keeps no dependency on the migration-sum package.
const atlasSumFileName = "atlas.sum"

// isDirectoryError reports a path that had to be a file, naming it the way the
// pinned community binary does: the parent directory and the entry, not the
// absolute path.
func isDirectoryError(path string) error {
	return fmt.Errorf("read %s: is a directory", filepath.Join(filepath.Base(filepath.Dir(path)), filepath.Base(path)))
}

// LoadAll reads all schema files and merges them into one database IR.
func LoadAll(ctx context.Context, rawURLs []string, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(rawURLs) == 0 {
		return nil, fmt.Errorf("at least one schema file URL is required")
	}

	sources := make([]Source, 0, len(rawURLs))
	for _, rawURL := range rawURLs {
		sources = append(sources, Source{URL: rawURL})
	}
	return LoadSources(ctx, sources, opts)
}

// Source is one desired-state schema source URL together with the variable
// values scoped to it.
type Source struct {
	// ProjectVars overrides load-wide project variables for this source.
	ProjectVars map[string]cty.Value
	// URL is the plain path or file:// URL to load.
	URL string
	// Path is the filesystem path to load, read as it is written, in place of
	// URL.
	Path string
	// VarValues are the variable values that apply to THIS source alone.
	// Meaningful only when VarsScoped is set.
	VarValues map[string]string
	// VarsScoped reports that the source carries its own variable scope, so the
	// load-wide [Options.Vars] and [Options.VarValues] must not reach it.
	//
	// It is a separate bool rather than a nil check on VarValues because a data
	// source declaring no `vars` still closes the boundary: measured on the
	// pinned Atlas community binary v1.3.0, `--var tenant=acme` against an
	// atlas.hcl whose env src is `data.hcl_schema.app.url` and whose data block
	// has no `vars` exits 1 with `missing value for required variable "tenant"`,
	// while the same `--var` against a literal `src = "file://s.hcl"` exits 0.
	VarsScoped bool
	// OwnDocument reports that the source is a document apart from the other
	// sources of its run, as a part of a composite schema is. It may then give
	// the label of a `schema` block another name than they do.
	OwnDocument bool

	// schemaNames are the names [ShareSchemaNames] gave the source, nil before.
	schemaNames *atlashcl.SchemaNames
}

// localPath is the filesystem path of the source.
func (s Source) localPath() (string, error) {
	if s.Path != "" {
		return s.Path, nil
	}
	return LocalFilePath(s.URL)
}

// LoadSources loads every source into one merged schema, applying each source's
// own variable scope.
func LoadSources(ctx context.Context, sources []Source, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(sources) == 0 {
		return nil, fmt.Errorf("at least one schema file URL is required")
	}

	paths := make([]string, 0, len(sources))
	for _, source := range sources {
		path, err := source.localPath()
		if err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	return gateSchemaScope(ctx, opts, paths, func(opts Options) (*schemamodel.Database, error) {
		sources, err := ShareSchemaNames(ctx, sources, opts)
		if err != nil {
			return nil, err
		}
		if readsAsLoad(opts) {
			return loadSourcesAsLoad(ctx, sources, opts)
		}
		merged := &schemamodel.Database{}
		document := sqlschema.NewDocument(merged)
		// A single directory already checks redeclarations with its own ledger.
		opts.orderedSQL = len(sources) > 1
		for _, source := range sources {
			if err := loadSourceInto(ctx, source, source.apply(opts), merged, document); err != nil {
				return nil, err
			}
		}
		if err := document.ResolveReferences(opts.Dialect); err != nil {
			return nil, err
		}
		return finalizeSources(merged)
	})
}

// finalizeSources checks definitions that straddle document formats before
// finalization deduplicates them.
func finalizeSources(database *schemamodel.Database) (*schemamodel.Database, error) {
	if err := schemamodel.ValidateEnumDefinitions(database.Enums); err != nil {
		return nil, err
	}
	schemamodel.Finalize(database)
	return database, nil
}

// loadSourceInto preserves both source-list order and each SQL entry point's
// import tree. Imports share the accumulated document but retain their own
// entry point's confinement root and cycle checks.
//
// The SQL sources of one load are one script run in their order, as the files
// of a schema directory are: each file, and each file of a directory of SQL
// files, is read against the document the sources before it built, so a name
// one of them takes is taken for the rest.
func loadSourceInto(ctx context.Context, source Source, opts Options, merged *schemamodel.Database, document *sqlschema.Document) error {
	path, err := source.localPath()
	if err != nil {
		return err
	}
	resolved, isDir, err := statSchemaPath(path)
	if err != nil {
		return err
	}
	if isDir {
		names, format, err := schemaDirFiles(resolved)
		if err != nil {
			return err
		}
		if format == schemaDirFormatSQL {
			return readSchemaDirInto(ctx, names, format, opts, merged, document)
		}
	}
	if !isDir && strings.EqualFold(filepath.Ext(resolved), dirSQLExtension) {
		if err := loadSQLWithImports(ctx, resolved, opts, merged, document); err != nil {
			return err
		}
		_, err := withFormatLimits(merged, resolved, opts.CoverageVocabulary)
		return err
	}
	db, err := loadPath(ctx, resolved, opts)
	if err != nil {
		return err
	}
	return schemamerge.Append(merged, db)
}

// apply narrows opts to this source's variable scope and gives it the names
// the source may use. An unscoped source keeps the load-wide values untouched,
// which is what every caller that never met a data source gets.
func (s Source) apply(opts Options) Options {
	if s.schemaNames != nil {
		opts.schemaNames = *s.schemaNames
	}
	if !s.VarsScoped {
		if s.ProjectVars != nil {
			opts.ProjectVars = s.ProjectVars
		}
		return opts
	}
	opts.Vars = nil
	opts.VarValues = s.VarValues
	opts.ProjectVars = nil
	return opts
}

// LocalFilePath converts a local schema source URL into a filesystem path.
func LocalFilePath(rawURL string) (string, error) {
	base, rawQuery, _ := strings.Cut(strings.TrimSpace(rawURL), "?")
	if base == "" {
		return "", fmt.Errorf("schema file URL is required")
	}
	// net/url's reason quotes the escape it refused, and what was handed to this
	// function may be a database URL with a password holding it, so neither
	// refusal below passes the reason on.
	if rawQuery != "" {
		if _, err := url.ParseQuery(rawQuery); err != nil {
			return "", errors.New("parse schema file URL query: it holds a % that starts no escape, or a character a query cannot hold")
		}
		return "", fmt.Errorf("schema file URL query parameters are not supported yet")
	}
	if strings.Contains(base, "://") && !fileurl.Is(base) {
		return "", fmt.Errorf("only local file:// schema files are supported")
	}

	path := fileurl.Trim(base)
	if path == "" {
		path = "."
	}
	path, err := url.PathUnescape(path)
	if err != nil {
		return "", errors.New("decode schema file URL path: it holds a % that starts no escape")
	}
	return filepath.Clean(path), nil
}

func loadSQLFile(ctx context.Context, path string, opts Options) (*schemamodel.Database, error) {
	db, _, err := loadSQLFileWithStatements(ctx, path, opts, nil)
	return db, err
}

// loadSQLFileWithStatements is [loadSQLFile] with the parsed statements kept.
//
// A schema DIRECTORY needs them: the goschema IR records no IF NOT EXISTS for a
// table, so only the statement can say whether a redeclaration is guarded, and
// that is the difference between an exit 1 the pinned binary also gives and a
// refusal it does not (see schemadir_order.go).
//
// earlier is what a schema directory's earlier files declared, and nil for a
// file read on its own; see [sqlschema.ReadOnto].
func loadSQLFileWithStatements(ctx context.Context,
	path string, opts Options, earlier *sqlschema.Document,
) (*schemamodel.Database, *ast.StatementList, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("read SQL schema file: %w", err)
	}
	return readSQLFile(ctx, path, data, opts, earlier)
}

// readSQLFile is [loadSQLFileWithStatements] over the file's text, data.
func readSQLFile(
	ctx context.Context,
	path string, data []byte, opts Options, earlier *sqlschema.Document,
) (*schemamodel.Database, *ast.StatementList, error) {
	// The loaders take no context yet. The owners read their syntax in
	// process, so the parse bounds the read.
	db, statements, err := sqlschema.ReadWith(ctx, data, opts.Dialect, earlier, sqlschema.Options{
		Owners: opts.SQL, Vocabulary: opts.CoverageVocabulary, Relations: opts.Relations,
		StoredNames:                storedNameReporter(ctx, opts.Notices, "schema file "+path),
		Redeclared:                 redeclarationReporter(ctx, opts.Notices, "schema file "+path),
		Source:                     "schema file " + path,
		CheckCrossFileDeclarations: opts.orderedSQL,
		DeferReferences:            earlier != nil,
		NameFolding:                opts.NameFolding,
		TypeNames:                  opts.SQLTypeNames,
	})
	if err != nil {
		return nil, nil, sqlFileRefusal(path, err)
	}
	if err := sqlschema.DeclareInserts(ctx, &db, earlier, string(data), opts.Dialect); err != nil {
		return nil, nil, sqlFileRefusal(path, err)
	}
	return &db, statements, nil
}

// sqlFileRefusal is err as the refusal of the SQL schema file at path. A refusal
// that came back with a line and column names the file in front of them, as
// `path:line:column:`, the form `ptah sql lint` writes for the same file and a
// terminal or an editor opens. It asks about err itself rather than its chain:
// a position behind other words stays behind them.
func sqlFileRefusal(path string, err error) error {
	if at, ok := err.(*ptaherr.ParseError); ok && at.Column > 0 {
		named := *at
		named.File = path
		return fmt.Errorf("read SQL schema file %w", &named)
	}
	return fmt.Errorf("read SQL schema file %s: %w", path, err)
}

// sourceDatabasePath returns the database root a document's absolute paths
// are read against: the one opts.DatabaseURL names, or empty without one or
// for a dialect whose documents name no root; see [RootReader]. A URL that
// names no root is refused in the words of the dialect's root reader.
func sourceDatabasePath(ctx context.Context, opts Options) (string, error) {
	if opts.Contexts != nil && opts.DatabaseURL != "" {
		bound, err := opts.Contexts.ResolveDatabaseContext(ctx, schemaext.DatabaseContextRequest{Target: opts.Dialect, Address: opts.DatabaseURL})
		if err != nil {
			return "", err
		}
		if !bound.IsZero() {
			return bound.SourceDatabase, nil
		}
	}
	reader, err := RootReader(opts.Dialect)
	if err != nil || reader == nil || opts.DatabaseURL == "" {
		return "", err
	}
	root, err := SourceRoot(opts.Dialect, opts.DatabaseURL)
	if err != nil {
		return "", reader.SourceRefusal()
	}
	return root, nil
}

// ignoredNameReporter turns the writer into the callback the HCL parser takes,
// or nil when there is nowhere to write; see [warningsTo].
//
// Returning nil rather than a no-op function is what keeps the parser's own
// documented behavior -- "nil discards them, which is what the community binary
// does" -- reachable, and keeps a caller that wants silence from paying for a
// formatted string it throws away.
func ignoredNameReporter(ctx context.Context, out io.Writer) func(atlashcl.IgnoredName) {
	out = warningsTo(ctx, out)
	if out == nil {
		return nil
	}
	return func(ignored atlashcl.IgnoredName) {
		line := fmt.Sprintf(
			"schema file %s %q%s at %s:%d is ignored for Atlas compatibility and has no effect",
			ignored.Kind,
			ignored.Name,
			ignoredScopeClause(ignored.Scope),
			ignored.Filename,
			ignored.Line,
		)
		_ = rundiag.Warn(ctx, out, rundiag.IgnoredSchemaFileSettings, rundiag.Record{Key: line, Line: line, Attrs: []slog.Attr{
			slog.String("kind", ignored.Kind), slog.String("name", ignored.Name),
			slog.String("file", ignored.Filename), slog.Int("line", ignored.Line),
		}})
	}
}

// ignoredScopeClause names the construct that contained a dropped name, and
// nothing for one at the top level, which is contained by no construct.
//
// A name and a line locate the text but do not say what the text is part of,
// and a reader who has just been told a reference inside the construct cannot
// be resolved needs to know that the construct itself contributes nothing
// either way (stokaro/ptah#3113).
func ignoredScopeClause(scope string) string {
	if scope == "" || scope == atlashcl.TopLevelScope {
		return ""
	}
	return " in " + scope
}

// RootReader returns the reader of the database root a URL of dialect names
// (dburlext.Services.Roots), for a dialect whose descriptor states that its
// schema documents name objects by absolute paths under that root
// (descriptor.Conversion.DatabaseRootPaths). Any other dialect has no root
// and answers nil. A dialect that states it and that no service reads a root
// for is refused, rather than having its URLs read as another engine's.
func RootReader(dialect string) (dburlext.RootReader, error) {
	if described, _ := platform.Lookup(dialect); !described.Conversion.DatabaseRootPaths {
		return nil, nil
	}
	reader := urlservices.Lookup(dialect).Roots
	if reader == nil {
		return nil, fmt.Errorf("dialect %q names objects under a database root, and no service reads the root its URLs name", dialect)
	}
	return reader, nil
}

// SourceRoot returns the database root raw names, excluding a dev realm: a
// connection URL of dialect, or a Docker dev URL, whose engine reads the root
// it names. Source validation precedes provisioning: parsing the declaration
// starts no container. An error does not repeat raw.
func SourceRoot(dialect, raw string) (string, error) {
	if devdocker.IsURL(raw) {
		spec, err := devdocker.Parse(raw)
		if err != nil {
			return "", err
		}
		reader, err := rootReaderOf(spec.Dialect)
		if err != nil {
			return "", err
		}
		return reader.DatabaseRoot(spec.Database), nil
	}
	reader, err := rootReaderOf(dialect)
	if err != nil {
		return "", err
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		// url.Parse repeats the URL in its error, and the URL may carry a
		// password.
		return "", errors.New("the URL does not parse")
	}
	root, err := reader.Root(parsed)
	return root.Path, err
}

// rootReaderOf is [RootReader] for a URL that has to name a root: a dialect
// with none is refused.
func rootReaderOf(dialect string) (dburlext.RootReader, error) {
	reader, err := RootReader(dialect)
	if err == nil && reader == nil {
		return nil, fmt.Errorf("dialect %q names no database root a schema document can be read against", dialect)
	}
	return reader, err
}

// warningsTo is where a reader's warnings go: out when the caller names a
// writer, and otherwise the diagnostics stream of the run ctx carries, so a
// load inside a run reports what the readers find whichever command loads it
// ([rundiag.Stream]). With neither there is nowhere to write, and the reader
// skips the work.
func warningsTo(ctx context.Context, out io.Writer) io.Writer {
	if out != nil {
		return out
	}
	return rundiag.Stream(ctx)
}

// redeclarationReporter turns the writer into the callback the SQL reader
// takes for a constraint dropped and added again differently, or nil when
// there is nowhere to write; see [warningsTo]. source names what was read.
func redeclarationReporter(ctx context.Context, out io.Writer, source string) func(sqlschema.Redeclaration) {
	out = warningsTo(ctx, out)
	if out == nil {
		return nil
	}
	return func(redeclared sqlschema.Redeclaration) {
		_ = rundiag.Warn(ctx, out, rundiag.RedeclaredConstraints, sqlschema.RedeclarationRecord(source, redeclared))
	}
}

// storedNameReporter turns the writer into the callback the SQL reader takes,
// or nil when there is nowhere to write; see [warningsTo]. source names what
// was read. The run ctx carries counts the names and lists them at debug
// level; see [rundiag].
func storedNameReporter(ctx context.Context, out io.Writer, source string) func(sqlschema.StoredName) {
	out = warningsTo(ctx, out)
	if out == nil {
		return nil
	}
	return func(name sqlschema.StoredName) {
		_ = rundiag.Warn(ctx, out, rundiag.TruncatedNames, sqlschema.StoredNameRecord(source, name))
	}
}

// MissingPath preserves the filesystem error behind a missing schema input.
type MissingPath struct {
	Path string
	Err  error
}

// Error names the absent file.
func (e *MissingPath) Error() string { return "schema file does not exist: " + e.Path }

// Unwrap exposes the original filesystem error.
func (e *MissingPath) Unwrap() error { return e.Err }
