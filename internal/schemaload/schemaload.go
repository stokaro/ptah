// Package schemaload resolves a desired-state schema from Go entity roots and/or
// language-agnostic schema files, merging multiple sources into one composite
// schema. It is the shared desired-source resolver behind the render, compare,
// and migrate commands, so every command accepts the same --root-dir and
// --schema-file inputs and composes them the same way.
package schemaload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/catalog"
	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/goschema"
	"ptah.run/core/hclext"
	"ptah.run/core/manageddata"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemasource"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaroot"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/valuecontext"
	"ptah.run/sourceformats"
)

// Owners selects the feature owners each source format reads.
// *ptah.run/engine.Runtime implements it.
type Owners interface {
	schemaext.ValueContextRuntime
	annotation.Runtime
	yamlext.Runtime
	sqlext.Runtime
	hclext.Runtime
	coverage.Runtime
}

// Options selects the desired-schema sources and how loading is reported.
type Options struct {
	// DatabaseURL supplies the target address for context binding and absolute
	// source references. The URL is never stored in the desired model or
	// included in source errors.
	DatabaseURL string

	// RootDirs are Go entity roots scanned for migrator directives (repeatable).
	RootDirs []string
	// Owners selects the feature owners whose models the sources may declare,
	// usually the runtime the command renders and compares with. A load that
	// parses Go annotations, YAML or a schema command's output refuses a nil
	// Owners.
	Owners Owners
	// SchemaFiles are SQL, YAML, HCL, DBML, or OCI desired-schema sources (repeatable).
	SchemaFiles []string
	// SQLTypeNames is what the column types of a SQL schema file mean on an
	// engine whose renderer maps portable type names; see
	// [schemafile.Options.SQLTypeNames]. The zero value reads portable names,
	// as Ptah's own commands do. A schema command's output is read in portable
	// names whatever this says: of the callers that select the engine's types,
	// ptah-compat schema test refuses an external schema program, and
	// ptah-compat schema validate selects no project environment that could
	// name one.
	SQLTypeNames sqlschema.TypeNames
	// ProjectEnv is the evaluated atlas.hcl environment an `env://` schema file
	// is expanded through. The zero value keeps the refusal
	// [rejectEnvReference] writes, which is what a run that selected no project
	// configuration should get: there is nothing to resolve the reference
	// against (stokaro/ptah#1760).
	ProjectEnv atlassource.ProjectEnv
	// EnvSelectorFlag names the flag that selects a project environment on the
	// running command, or is empty when the command offers none. It only
	// shapes the refusal: a command with a selector can resolve the reference
	// on the next run, and a command without one never can.
	EnvSelectorFlag string
	// Commands are external programs whose stdout is a desired schema
	// (repeatable). Each runs directly without a shell.
	Commands []schemasource.Command
	// Dialect is an optional dialect hint used when parsing SQL schema files.
	Dialect string
	// DialectAssumed reports that Dialect is the command's own default, which
	// the operator did not choose. A SQL source it cannot read is then refused
	// with the dialects that can, as under an empty Dialect.
	DialectAssumed bool
	// NameFolding is how the target compares database and table names, as a
	// connection read it; see [schemafile.Options.NameFolding].
	NameFolding catalog.NameFolding
	// Vars supplies values for the `variable` blocks of an HCL schema file, in
	// the `name=value` spelling `--var` takes. See [schemafile.Options.Vars].
	//
	// Without it every verb resolving its desired state through this loader --
	// `schema apply`, `schema plan`, `compare`, `generate`, `migrate generate`,
	// `schema export` and `schema test` -- read an HCL schema with its declared
	// defaults whatever the caller passed, and refused a file whose variable
	// had none (stokaro/ptah#1533).
	Vars []string
	// VarValues supplies already-decoded values, which is the form an
	// atlas.hcl data source scope resolves to. It is carried beside Vars
	// rather than folded into it because a value containing `=` survives a map
	// and does not survive a round trip through the flag spelling. See
	// [schemafile.Options.VarValues].
	VarValues map[string]cty.Value
	// PlainHTTP explicitly permits an unencrypted local OCI registry.
	PlainHTTP bool
	// Logf, when non-nil, receives human-readable progress messages. Commands
	// that emit machine-readable output (SQL, safety reports) leave it nil so the
	// resolver stays quiet. It does not decide the readers' warnings, such as a
	// name the server cuts: a load inside a run raises those for the run to
	// report, and only a load outside one writes them here.
	Logf func(format string, args ...any)
}

// OCI identifies the immutable registry artifact behind a desired schema.
type OCI struct {
	Client     *ociartifact.Client
	Reference  string
	Descriptor ocispec.Descriptor
	// Attachable reports whether the store keeps referrers, so a report such
	// as a migration plan can be attached to the artifact. A registry does;
	// object storage does not, because nothing there lists the artifacts that
	// name a subject.
	Attachable bool
}

// Result is a resolved desired schema with optional immutable OCI provenance.
// OCI is populated only when the desired state came from exactly one OCI
// schema artifact, so callers cannot attach metadata to an ambiguous subject.
type Result struct {
	Database *schemamodel.Database
	OCI      *OCI
}

func (o Options) logf(format string, args ...any) {
	if o.Logf != nil {
		o.Logf(format, args...)
	}
}

// notices is the writer a load names for its readers' warnings: the messages
// it reports its progress to, or none. With none, a reader raises them for the
// run the load's context carries, which reports each kind once when the
// command ends, so every command that loads a desired schema reports what the
// readers found, whatever it prints on its standard output; see
// [ptah.run/internal/rundiag.Stream].
func (o Options) notices() io.Writer {
	if o.Logf == nil {
		return nil
	}
	return logfWriter(o.Logf)
}

// logfWriter writes each line it is given as one message.
type logfWriter func(format string, args ...any)

func (w logfWriter) Write(p []byte) (int, error) {
	for line := range strings.SplitSeq(strings.TrimRight(string(p), "\n"), "\n") {
		w("%s", line)
	}
	return len(p), nil
}

// Sources returns a human-readable, comma-separated list of the configured
// desired-schema sources, applying the same current-directory default that Load
// applies when nothing is configured. It is intended for progress and report
// headers.
func (o Options) Sources() string {
	parts := make([]string, 0, len(o.RootDirs)+len(o.SchemaFiles)+len(o.Commands))
	parts = append(parts, o.RootDirs...)
	parts = append(parts, o.SchemaFiles...)
	for _, command := range o.Commands {
		parts = append(parts, commandDisplay(command))
	}
	if len(parts) == 0 {
		parts = append(parts, "./")
	}
	return strings.Join(parts, ", ")
}

// Load resolves the desired schema described by opts using a background context.
// It is a convenience wrapper over LoadContext for callers that do not run
// external schema commands or do not need cancellation.
func Load(opts Options) (*schemamodel.Database, error) {
	return LoadContext(context.Background(), opts)
}

// LoadContext resolves the desired schema described by opts. With no source at
// all it defaults to scanning the current directory for Go entities (the
// historical behavior). Multiple sources of any kind are merged into one
// composite schema. Any external schema commands are run under ctx.
func LoadContext(ctx context.Context, opts Options) (*schemamodel.Database, error) {
	result, err := LoadResult(ctx, opts)
	if err != nil {
		return nil, err
	}
	return result.Database, nil
}

// LoadResult resolves the desired schema and preserves immutable OCI
// provenance when the input is exactly one OCI schema artifact.
func LoadResult(ctx context.Context, opts Options) (*Result, error) {
	if raw, ok := singleOCIReference(opts); ok {
		result, err := opts.loadOCIResult(ctx, raw)
		if err != nil {
			return nil, err
		}
		if err := valuecontext.BindSource(ctx, opts.Owners, opts.Dialect, opts.DatabaseURL, result.Database); err != nil {
			return nil, err
		}
		schemafile.ReportFunctionCycles(ctx, opts.notices(), result.Database)
		return result, nil
	}
	// The sources are read under one collector of `ptah:allow-not-valid`
	// directives, and they are applied once every source is merged, so a
	// directive can reach the constraint another source declares.
	ctx, allowances := sqlschema.WithNotValidAllowances(ctx)
	database, err := loadContext(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := valuecontext.BindSource(ctx, opts.Owners, opts.Dialect, opts.DatabaseURL, database); err != nil {
		return nil, err
	}
	if err := allowances.Apply(database); err != nil {
		return nil, err
	}
	schemafile.ReportFunctionCycles(ctx, opts.notices(), database)
	return &Result{Database: database}, nil
}

// DeclaresObjects reports whether db declares any schema object: a schema, a
// table or one of its parts, a type, a routine, a view, a policy, a role, a
// grant, a revoke, a deny, reference rows or an object a feature owner models. A nil db declares
// nothing.
//
// A desired schema that declares nothing is what a source with no entities in
// it loads, such as a --root-dir holding Go code without Ptah annotations. A
// comparison against it reports every object of the database as removed, so a
// caller that reads the comparison as evidence asks this first.
func DeclaresObjects(db *schemamodel.Database) bool {
	if db == nil {
		return false
	}
	objectCount := len(db.Schemas) +
		len(db.Tables) +
		len(db.Fields) +
		len(db.Indexes) +
		len(db.Constraints) +
		len(db.Enums) +
		len(db.EmbeddedFields) +
		len(db.Functions) +
		len(db.Sequences) +
		len(db.Views) +
		len(db.MaterializedViews) +
		len(db.Triggers) +
		len(db.RLSPolicies) +
		len(db.RLSEnabledTables) +
		len(db.Roles) +
		len(db.Grants) +
		len(db.RevokedGrants) +
		len(db.DeniedGrants) +
		len(db.ManagedData) +
		db.FeatureObjects.Len()
	return objectCount > 0
}

func loadContext(ctx context.Context, opts Options) (*schemamodel.Database, error) {
	rootDirs := opts.RootDirs
	schemaFiles, commands, err := opts.expandEnvSchemaFiles(opts.SchemaFiles, opts.Commands)
	if err != nil {
		return nil, err
	}

	// With no source of any kind, default to scanning the current directory for
	// Go entities.
	if len(rootDirs) == 0 && len(schemaFiles) == 0 && len(commands) == 0 {
		rootDirs = []string{"./"}
	}

	// Single-source fast paths: Go roots only, exactly one schema file, or
	// exactly one command.
	if len(schemaFiles) == 0 && len(commands) == 0 {
		return opts.loadGoRoots(rootDirs)
	}
	if len(rootDirs) == 0 && len(commands) == 0 && len(schemaFiles) == 1 {
		return opts.loadSchemaFile(ctx, schemaFiles[0])
	}
	if len(rootDirs) == 0 && len(schemaFiles) == 0 && len(commands) == 1 {
		return opts.loadCommand(ctx, commands[0])
	}

	return opts.loadCompositeContext(ctx, rootDirs, schemaFiles, commands)
}

func (o Options) loadCompositeContext(
	ctx context.Context,
	rootDirs []string,
	schemaFiles []schemafile.Source,
	commands []schemasource.Command,
) (*schemamodel.Database, error) {
	// Parse Go roots un-finalized so Merge runs a single finalize pass.
	var sources []*schemamodel.Database
	if len(rootDirs) > 0 {
		absRoots, err := resolveRootDirs(rootDirs)
		if err != nil {
			return nil, err
		}
		for _, absPath := range absRoots {
			o.logf("Scanning directory: %s", absPath)
			goDB, err := goschema.ParseDirRaw(o.annotations(), absPath)
			if err != nil {
				return nil, fmt.Errorf("error parsing packages: %w", err)
			}
			// Preserve each root as one source so Merge can distinguish an
			// internal cross-file duplicate from a cross-source conflict.
			sources = append(sources, goDB)
		}
	}
	files, err := o.loadSchemaFiles(ctx, schemaFiles)
	if err != nil {
		return nil, err
	}
	sources = append(sources, files...)
	for _, command := range commands {
		commandDB, err := o.loadCommand(ctx, command)
		if err != nil {
			return nil, err
		}
		sources = append(sources, commandDB)
	}

	result, err := schemamodel.Merge(sources...)
	if err != nil {
		return nil, fmt.Errorf("error merging composite schema: %w", err)
	}
	return result, nil
}

// loadSchemaFiles reads the SQL documents among files as one script, in the
// order they are named, as a schema directory's files are read: a later file
// may change what an earlier one declared, and a name an earlier file takes is
// taken for the later ones. The server runs the files in that order, so
// measured on sqlite3 3.54, a view T in a second file after a table t in the
// first answers "there is already a table named T", as it does in one file.
// Read one by one, each file starts from nothing, and the reader takes what the
// server refuses. An OCI artifact and every other format keep their own source
// identity and materialized row attachments. The files share the names of their
// HCL `schema` blocks; see [schemafile.ShareSchemaNames].
func (o Options) loadSchemaFiles(ctx context.Context, files []schemafile.Source) ([]*schemamodel.Database, error) {
	files, err := schemafile.ShareSchemaNames(ctx, files, o.schemaFileOptions())
	if err != nil {
		return nil, fmt.Errorf("error parsing schema file: %w", err)
	}
	var sources []*schemamodel.Database
	var sqlSources []schemafile.Source
	var otherNames []string
	sqlAt := -1
	for _, file := range files {
		path := file.Path
		if err := rejectEnvReference(path, o.EnvSelectorFlag); err != nil {
			return nil, err
		}
		isSQL, err := isSQLSource(path)
		if err != nil {
			return nil, fmt.Errorf("error parsing schema file: %w", err)
		}
		if !isSQL {
			db, err := o.loadSchemaFile(ctx, file)
			if err != nil {
				return nil, err
			}
			sources = append(sources, db)
			otherNames = append(otherNames, filepath.Base(path))
			continue
		}
		if sqlAt < 0 {
			sqlAt = len(sources)
			sources = append(sources, nil)
		}
		absPath, err := filepath.Abs(path)
		if err != nil {
			return nil, fmt.Errorf("error resolving schema file: %w", err)
		}
		o.logf("Reading schema file: %s", absPath)
		sqlSources = append(sqlSources, schemafile.Source{URL: path})
	}
	if sqlAt >= 0 {
		db, err := o.loadSQL(ctx, func(ctx context.Context, opts schemafile.Options) (*schemamodel.Database, error) {
			return schemafile.LoadSources(ctx, sqlSources, opts)
		})
		if errors.Is(err, sqlext.ErrUndeclared) && len(otherNames) > 0 {
			err = fmt.Errorf("%w; a %s SQL file changes only what the SQL files of the same load declare, not what %s declares",
				err, o.Dialect, strings.Join(otherNames, ", "))
		}
		if err != nil {
			return nil, fmt.Errorf("error parsing schema file: %w", err)
		}
		sources[sqlAt] = db
	}
	return sources, nil
}

// isSQLSource reports whether path names a SQL document or a directory of
// them, which [Options.loadSchemaFiles] reads with the other SQL documents of
// the load. An artifact is read on its own.
func isSQLSource(path string) (bool, error) {
	if ociartifact.IsArtifactRef(path) {
		return false, nil
	}
	return schemafile.IsSQLSource(path)
}

// ResolveBeforeConnect resolves a desired source that needs no database, so a
// caller can verify it before it opens the target.
//
// One OCI artifact is that source. What a reader must understand of an artifact
// is declared by its layer media types, and a layer this build does not know
// refuses the whole artifact rather than being read around -- ADR 0019 section
// 3.2. The refusal belongs before a connection exists, and a caller that loaded
// after connecting had already opened the database with whatever the
// credentials allow, for an artifact it then declined (stokaro/ptah#3291).
//
// The dialect decides nothing here: the canonical HCL an artifact carries is
// already the model. Everything else -- Go roots, SQL files, a command -- is
// read against the target's dialect, so it answers (nil, false, nil) and the
// caller loads it after connecting, as before.
//
// The artifact is resolved once. A caller that verified here and loaded again
// after connecting would be applying whatever the tag names the second time.
func ResolveBeforeConnect(ctx context.Context, opts Options) (*Result, bool, error) {
	raw, ok := singleOCIReference(opts)
	if !ok {
		return nil, false, nil
	}
	result, err := opts.loadOCIResult(ctx, raw)
	if err != nil {
		return nil, true, err
	}
	return result, true, nil
}

func singleOCIReference(opts Options) (string, bool) {
	if len(opts.RootDirs) != 0 || len(opts.Commands) != 0 || len(opts.SchemaFiles) != 1 {
		return "", false
	}
	raw := opts.SchemaFiles[0]
	return raw, ociartifact.IsArtifactRef(raw)
}

// loadGoRoots parses one or more Go entity roots into a finalized composite
// schema.
func (o Options) loadGoRoots(rootDirs []string) (*schemamodel.Database, error) {
	absRoots, err := resolveRootDirs(rootDirs)
	if err != nil {
		return nil, err
	}

	for _, absPath := range absRoots {
		o.logf("Scanning directory: %s", absPath)
	}

	result, err := goschema.ParseDirs(o.annotations(), absRoots...)
	if err != nil {
		return nil, fmt.Errorf("error parsing packages: %w", err)
	}
	return result, nil
}

// ReadManagedRows resolves every declared row file while the working copy that
// declared it is still reachable.
//
// It is not part of loading a schema. A managed-data annotation names a file
// that only publication and data planning read, and a schema that renders DDL
// has no business failing because a row file is absent: an existing fixture
// declares one it never wrote, and `ptah schema render` reads that fixture.
// Publication is the caller that must not go on without the rows, because an
// artifact travels without the working copy the annotation points into, so
// publication is the caller that asks.
//
// roots bounds the read: a declaration is data, and a file outside every root is
// refused rather than published.
//
// A file that declares no rows yields an empty slice rather than a nil one. The
// difference is the whole statement: nil means nobody read the file, and a
// publisher refuses that rather than publishing a table with no rows.
func ReadManagedRows(db *schemamodel.Database, roots []string) error {
	for index, declaration := range db.ManagedData {
		if declaration.File == "" || declaration.Rows != nil {
			continue
		}
		rows, err := schemaroot.Load(roots, declaration, manageddata.LoadRowValues)
		if err != nil {
			return err
		}
		if rows == nil {
			rows = make([]schemamodel.ManagedRow, 0)
		}
		db.ManagedData[index].Rows = rows
	}
	return nil
}

// loadCommand runs an external schema command and returns its parsed output. The
// resolver's dialect hint is applied when the command does not set its own.
func (o Options) loadCommand(ctx context.Context, command schemasource.Command) (*schemamodel.Database, error) {
	if command.Dialect == "" {
		command.Dialect = o.Dialect
	}
	o.logf("Running schema command: %s", commandDisplay(command))
	if o.Owners == nil {
		return nil, fmt.Errorf("schema command: %w", yamlext.ErrUnselected)
	}
	formats := sourceformats.NewWithNotices(o.Owners.YAML(), o.Owners.SQL(), o.Owners.HCL(), o.Owners.CoverageVocabulary(), o.relations(),
		o.notices(), "schema command "+commandDisplay(command))
	return schemasource.Run(ctx, formats, command)
}

func commandDisplay(command schemasource.Command) string {
	if len(command.Args) == 0 {
		return "external command"
	}
	name := filepath.Base(command.Args[0])
	if len(command.Args) == 1 {
		return "$(" + name + ")"
	}
	return fmt.Sprintf("$(%s + %d args)", name, len(command.Args)-1)
}

// resolveRootDirs turns each root into an absolute path and fails fast if any
// does not exist.
func resolveRootDirs(rootDirs []string) ([]string, error) {
	absRoots := make([]string, 0, len(rootDirs))
	for _, rootDir := range rootDirs {
		absPath, err := filepath.Abs(rootDir)
		if err != nil {
			return nil, fmt.Errorf("error resolving path: %w", err)
		}
		if info, err := os.Stat(absPath); err != nil {
			if os.IsNotExist(err) {
				return nil, &sourceAccessError{"directory does not exist: " + absPath, err}
			}
			return nil, err
		} else if !info.IsDir() {
			return nil, &sourceAccessError{"expected a directory: " + absPath, nil}
		}
		absRoots = append(absRoots, absPath)
	}
	return absRoots, nil
}

// expandEnvSchemaFiles turns each `env://` schema file into the sources the
// selected atlas.hcl environment names, each with the variables its data source
// gives it, and leaves every other value alone.
//
// It runs before the single-source fast paths below so an env reference that
// names several files merges through the same route a repeated --schema-file
// takes, rather than needing a second merge of its own.
//
// Without a loaded project configuration the reference is refused exactly as
// before. That is not a fallback: there is nothing to resolve it against, and
// the refusal names the attribute and the alternative.
func (o Options) expandEnvSchemaFiles(
	schemaFiles []string,
	commands []schemasource.Command,
) ([]schemafile.Source, []schemasource.Command, error) {
	expandedFiles := make([]schemafile.Source, 0, len(schemaFiles))
	expandedCommands := commands
	for _, schemaFile := range schemaFiles {
		if !isEnvReference(schemaFile) {
			expandedFiles = append(expandedFiles, schemafile.Source{Path: schemaFile})
			continue
		}
		if !o.ProjectEnv.Loaded {
			return nil, nil, rejectEnvReference(schemaFile, o.EnvSelectorFlag)
		}
		set, err := atlassource.ClassifySet("--schema-file", []string{schemaFile}, o.ProjectEnv, nil)
		if err != nil {
			return nil, nil, fmt.Errorf("--schema-file %q: %w", schemaFile, err)
		}
		for _, source := range set.Sources {
			switch source.Kind {
			case atlassource.KindLocalFile:
				expandedFiles = append(expandedFiles, schemafile.Source{
					Path: localFilePath(source), VarValues: source.VarValues, VarsScoped: source.VarsScoped,
				})
			case atlassource.KindExternalSchema:
				expandedCommands = append(expandedCommands, source.Command)
			default:
				return nil, nil, fmt.Errorf(
					"--schema-file %q: the selected environment names a %s (%s), which --schema-file does not read; "+
						"pass a schema file, or use ptah-compat, whose --to and --from read it",
					schemaFile, source.Kind, source.Raw,
				)
			}
		}
	}
	return expandedFiles, expandedCommands, nil
}

// localFilePath prefers the path ClassifySet resolved, because the raw value
// still carries the file:// scheme the schema reader would treat as a
// directory component.
func localFilePath(source atlassource.Source) string {
	if source.Path != "" {
		return source.Path
	}
	return source.Raw
}

func isEnvReference(schemaFile string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(schemaFile)), envScheme)
}

// supportedExtensions are the schema file extensions this loader reads.
//
// It is one list because it was five: the switch here, the message beside it,
// and the help text of four commands each spelled the set by hand, and adding
// .dbml reached three of them. `ptah schema inspect --schema-file x.dbml` read
// the file while its own --help said the file had to be .hcl, .yaml, .yml or
// .sql (stokaro/ptah#2065).
var supportedExtensions = []string{".yaml", ".yml", ".hcl", ".sql", ".dbml"}

// SupportedExtensions reports the schema file extensions this loader reads.
func SupportedExtensions() []string {
	return slices.Clone(supportedExtensions)
}

// SupportedExtensionList spells the set for a message or a help string, so the
// prose a person reads is generated from the same list the loader decides with.
func SupportedExtensionList() string {
	if len(supportedExtensions) < 2 {
		return strings.Join(supportedExtensions, "")
	}
	return strings.Join(supportedExtensions[:len(supportedExtensions)-1], ", ") +
		", and " + supportedExtensions[len(supportedExtensions)-1]
}

// loadSchemaFile resolves a single SQL, YAML, HCL, or DBML schema file — or a
// directory of .sql or .hcl schema files — into a finalized schema.
func (o Options) loadSchemaFile(ctx context.Context, source schemafile.Source) (*schemamodel.Database, error) {
	schemaFile := source.Path
	if ociartifact.IsArtifactRef(schemaFile) {
		return o.loadOCI(ctx, schemaFile)
	}
	if err := rejectEnvReference(schemaFile, o.EnvSelectorFlag); err != nil {
		return nil, err
	}
	absPath, err := filepath.Abs(schemaFile)
	if err != nil {
		return nil, fmt.Errorf("error resolving schema file: %w", err)
	}

	// Reject unsupported extensions here so the error is reported without the
	// generic "error parsing schema file" wrapper, matching the render command's
	// long-standing message.
	//
	// A directory has no extension to check, and the extension rule refuses one
	// with `unsupported schema file extension ""` — a message about a file for
	// something that is not one. The loader decides what a directory of schema
	// files means, so a directory skips this switch and reaches it.
	if !isSchemaDir(absPath) && !slices.Contains(supportedExtensions, strings.ToLower(filepath.Ext(absPath))) {
		return nil, fmt.Errorf(
			"unsupported schema file extension %q: only %s are supported",
			filepath.Ext(absPath), SupportedExtensionList())
	}

	o.logf("Reading schema file: %s", absPath)

	// The operator's own spelling reaches the loader, not absPath.
	//
	// schemafile resolves the path through pathguard.ResolveCLIPath, which
	// confines a relative path to the working directory and exempts an absolute
	// one. Handing it absPath therefore spelled every path the exempt way and
	// switched the guard off for this whole surface: `--schema-file
	// ../outside.sql` loaded, while ptah-compat refused that identical
	// destination through that identical guard. absPath is a display and
	// extension-check convenience above; it must not become the value the guard
	// judges.
	read := func(ctx context.Context, opts schemafile.Options) (*schemamodel.Database, error) {
		return schemafile.LoadSource(ctx, source, opts)
	}
	isSQL, err := isSQLSource(schemaFile)
	if err != nil {
		return nil, fmt.Errorf("error parsing schema file: %w", err)
	}
	var result *schemamodel.Database
	if isSQL {
		result, err = o.loadSQL(ctx, read)
	} else {
		result, err = read(ctx, o.schemaFileOptions())
	}
	if err != nil {
		return nil, fmt.Errorf("error parsing schema file: %w", err)
	}
	if err := attachMaterializedRows(result, absPath); err != nil {
		return nil, err
	}
	return result, nil
}

func (o Options) schemaFileOptions() schemafile.Options {
	return schemafile.Options{
		Contexts:           o.Owners,
		DatabaseURL:        o.DatabaseURL,
		Dialect:            o.Dialect,
		NameFolding:        o.NameFolding,
		YAML:               o.yaml(),
		SQL:                o.sql(),
		HCL:                o.hcl(),
		CoverageVocabulary: o.vocabulary(),
		Relations:          o.relations(),
		Vars:               o.Vars,
		VarValues:          o.VarValues,
		ProjectVars:        o.ProjectEnv.Config.SchemaVariables(),
		Notices:            o.notices(),
		SQLTypeNames:       o.SQLTypeNames,
		// HCL tolerance is off here, so an unknown HCL name is refused and
		// this carries what a DBML document declares and the model drops.
		ReportIgnored: o.notices(),
	}
}

// attachMaterializedRows reads the declared rows of a materialized artifact.
//
// `ptah schema pull` writes two files: the canonical HCL, and the declared rows
// beside it under the artifact's own name. The HCL carries the declaration and
// not the rows -- a `data` block names the row file of the working copy that
// published the artifact, and that path exists nowhere else -- so a consumer
// reading the materialized HCL alone would plan a schema whose rows are
// silently absent (stokaro/ptah#3256).
//
// Nothing here guesses. The layer is read only where the schema declares rows
// and none are loaded, and a layer that does not agree with the declaration is
// refused rather than skipped: a reader that ignores a row set it cannot
// account for is the failure this exists to prevent.
//
// A layer's absence means a working copy, whose `data` blocks name files the
// planners read. So `ptah schema pull --skip-parse`, which cannot see those
// blocks, writes an empty layer for an artifact that carries no rows, and the
// agreement below refuses a published block instead of following it.
func attachMaterializedRows(db *schemamodel.Database, schemaPath string) error {
	if db == nil || len(db.ManagedData) == 0 {
		return nil
	}
	for _, declaration := range db.ManagedData {
		if declaration.Rows != nil {
			return nil
		}
	}
	directory := schemaPath
	if !isSchemaDir(directory) {
		directory = filepath.Dir(directory)
	}
	layer, err := os.ReadFile(filepath.Join(directory, schemaartifact.ManagedDataFileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read declared rows beside the schema: %w", err)
	}
	return schemaartifact.AttachManagedRows(db, layer)
}

// isSchemaDir reports whether path names an existing directory. A path that
// cannot be stat'ed is not one: the loader reports a missing path with a better
// message than the extension switch would.
func isSchemaDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// envScheme is the desired-state reference scheme that reads an attribute out
// of the selected atlas.hcl env.
const envScheme = "env://"

// rejectEnvReference refuses an env:// --schema-file value with a diagnostic
// that names env://.
//
// A command with --env resolves env://src and env://schema.src from the project
// environment that flag selects, before this check. A reference that reaches it
// belongs to a run that selected no environment, or to a command without --env.
// Without this check [filepath.Abs] would read the value as a relative path, and
// the message would name neither env:// nor the attribute.
//
// A misspelled attribute is reported apart from a correct one, because the two
// need different actions: correct the spelling, or select an environment or name
// the file. The attribute vocabulary comes from atlassource so the two surfaces cannot
// advertise different lists.
func rejectEnvReference(schemaFile, envSelectorFlag string) error {
	trimmed := strings.TrimSpace(schemaFile)
	if !strings.HasPrefix(strings.ToLower(trimmed), envScheme) {
		return nil
	}
	source, err := atlassource.Classify(trimmed, nil)
	if err != nil {
		return fmt.Errorf("--schema-file %q: %w", schemaFile, err)
	}
	if err := atlassource.ValidateEnvAttr(source.EnvAttr); err != nil {
		return fmt.Errorf("--schema-file %q: %w", schemaFile, err)
	}
	if envSelectorFlag != "" {
		return fmt.Errorf(
			"--schema-file %q: %s names the %q attribute of a selected project environment, and this run selected none; "+
				"pass --%s, or pass the schema file itself",
			schemaFile,
			envScheme,
			source.EnvAttr,
			envSelectorFlag,
		)
	}
	return fmt.Errorf(
		"--schema-file %q: %s names the %q attribute of a project environment, and this command selects none; "+
			"pass the schema file itself, or use a command that takes --env, or ptah-compat, whose --to and --from accept %s%s",
		schemaFile,
		envScheme,
		source.EnvAttr,
		envScheme,
		source.EnvAttr,
	)
}

func (o Options) loadOCI(ctx context.Context, raw string) (*schemamodel.Database, error) {
	result, err := o.loadOCIResult(ctx, raw)
	if err != nil {
		return nil, err
	}
	return result.Database, nil
}

func (o Options) loadOCIResult(ctx context.Context, raw string) (*Result, error) {
	ref, err := ociartifact.ParseArtifactRef(raw)
	if err != nil {
		return nil, err
	}
	o.logf("Pulling schema artifact: %s", ref)
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: o.PlainHTTP})
	if err != nil {
		return nil, err
	}
	artifact, err := schemaartifact.Pull(ctx, client, ref.String(), o.vocabulary(), o.hcl())
	if err != nil {
		return nil, fmt.Errorf("resolve schema artifact: %w", err)
	}
	return &Result{
		Database: artifact.Database,
		OCI: &OCI{
			Client:     client,
			Reference:  ref.String(),
			Descriptor: artifact.Descriptor,
			Attachable: !ref.IsObjectStorage(),
		},
	}, nil
}

// annotations is the Go annotation owners of the load, or the zero set, which
// the parse refuses, when the caller selected no owners.
func (o Options) annotations() annotation.Set {
	if o.Owners == nil {
		return annotation.Set{}
	}
	return o.Owners.Annotations()
}

// vocabulary is the coverage kinds of the load's owners, or the common kinds
// alone when the caller selected no owners.
func (o Options) vocabulary() coverage.Vocabulary {
	if o.Owners == nil {
		return coverage.Vocabulary{}
	}
	return o.Owners.CoverageVocabulary()
}

// relations is the relation discovery of the load's owners, nil when they
// have none; see [schemafile.Options.Relations].
func (o Options) relations() featureselect.RelationRuntime {
	return featureselect.RelationsOf(o.Owners)
}

// yaml is the YAML owners of the load, or the zero set, which a YAML parse
// refuses, when the caller selected no owners.
func (o Options) yaml() yamlext.Set {
	if o.Owners == nil {
		return yamlext.Set{}
	}
	return o.Owners.YAML()
}

// hcl is the HCL owners of the load, or the zero set, which an HCL read
// refuses, when the caller selected no owners.
func (o Options) hcl() hclext.Set {
	if o.Owners == nil {
		return hclext.Set{}
	}
	return o.Owners.HCL()
}

// sql is the SQL owners of the load, or the zero set, which a SQL read
// refuses, when the caller selected no owners.
func (o Options) sql() sqlext.Set {
	if o.Owners == nil {
		return sqlext.Set{}
	}
	return o.Owners.SQL()
}

type sourceAccessError struct {
	message string
	cause   error
}

func (e *sourceAccessError) Error() string { return e.message }
func (e *sourceAccessError) Unwrap() error { return e.cause }

// Unreadable distinguishes a failed source read from a parse finding.
func Unreadable(err error) bool {
	var access *sourceAccessError
	var path *os.PathError
	var pull *schemaartifact.PullError
	return errors.As(err, &access) || errors.As(err, &path) || errors.As(err, &pull)
}

// ForServer uses the connected server's dialect and identifier rules together.
// A URL alone cannot establish how a MySQL server compares table names.
func (o Options) ForServer(info catalog.ServerInfo) Options {
	o.Dialect = info.Dialect
	o.NameFolding = info.NameFolding
	if o.DatabaseURL == "" {
		o.DatabaseURL = info.URL
	}
	return o
}
