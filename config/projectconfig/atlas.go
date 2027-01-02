package projectconfig

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"maps"
	"math/big"
	"os"
	pathpkg "path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"
	"github.com/zclconf/go-cty/cty/function"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/artifactstore"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlasprojectpath"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/hcldiag"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/secretmask"
)

// AtlasLoadOptions selects Atlas project config evaluation settings.
type AtlasLoadOptions struct {
	// IgnoreTests leaves the test, script and security blocks inactive for
	// community compatibility.
	IgnoreTests bool
	// Context governs data-source connections, runtime-variable reads, and
	// subprocesses. A nil context uses context.Background.
	Context context.Context
	// EnvName selects the env block, or the instances of one, whose settings
	// are merged over the top-level blocks. An empty EnvName selects no env
	// block, however many the file declares: the file is parsed, its
	// variables, locals and top-level blocks are evaluated, and the result
	// holds the top-level settings alone. Atlas Community Edition reads a file
	// named with --config and no --env the same way.
	EnvName string
	Vars    []string
	// AllowUnmatchedEnv keeps the top-level settings when a named env is
	// absent. Merged loads use it to let the YAML file supply that env.
	AllowUnmatchedEnv bool
	// RequireEnv refuses a named env when the project declares none. Standalone
	// CLI project loads set it; a raw parser can still read top-level policy.
	RequireEnv bool
	// IgnoreVersionedExtensions selects the Community Edition project behavior,
	// where migration.to_version and migration.exclude have no effect.
	IgnoreVersionedExtensions bool
	// RejectListMapForEach refuses dynamic env expansion over list and map
	// values. Atlas Community Edition accepts tuple, object and set values but
	// refuses list and map values; compatibility adapters select this option
	// when they need that exact boundary. The default retains Ptah's complete
	// dynamic-env capability.
	RejectListMapForEach bool
	// Verb names the command doing the load. See [LoadOptions.Verb].
	Verb string
	// RejectCompositeSchema refuses a `data "composite_schema"` block, declared
	// or referenced, with the pinned community binary's own words. That binary
	// has no handler for the data source; a compatibility adapter selects this
	// option for its strict policy. The zero value evaluates the block.
	RejectCompositeSchema bool
	// RejectExternalSchema refuses a `data "external_schema"` block a selected
	// value reaches, in the pinned community binary's own words, and runs no
	// program. That binary refuses the data source when it evaluates one, and a
	// compatibility adapter selects this option for its strict policy. The
	// zero value evaluates the block.
	RejectExternalSchema bool
	// RejectAzureDBToken refuses a `data "azure_db_token"` block, declared or
	// referenced, in the pinned community binary's own words. That binary has
	// no handler for the data source; a compatibility adapter selects this
	// option for its strict policy. The zero value mints the token when a
	// selected value reaches the block.
	RejectAzureDBToken bool
	// RejectBlobDir rejects every data "blob_dir" declaration, as Atlas
	// Community Edition does for a data source it has no handler for. The zero
	// value reads the bucket when a command opens the directory.
	RejectBlobDir bool
	// RejectBareTxMode refuses `tx_mode = none` without quotes in a migration
	// block, as the community binary does. The zero value reads the bare words
	// none, file and all like the quoted ones.
	RejectBareTxMode bool
	// RejectDatabricksLakebaseToken rejects the declaration even if the
	// selected environment never requests a credential.
	RejectDatabricksLakebaseToken bool
	// IgnoreDockerBlocks leaves every top-level docker block unread, as Atlas
	// Community Edition leaves it: the block is reported as ignored, and a
	// reference to its url fails with `Unsupported attribute`. The default
	// starts the dev database a block declares when a selected env references
	// it.
	IgnoreDockerBlocks bool
	// IgnoreRepoStorage leaves `url` and `backup` in env.migration.repo
	// unread, reported as ignored, as Atlas Community Edition leaves them. The
	// default resolves the env's `atlas://` migration directory against the
	// storage they name.
	IgnoreRepoStorage bool
	// StrictSensitiveMode requires Atlas CE expression evaluation for ALLOW.
	StrictSensitiveMode bool
	// StrictLint retains the community policy for nested lint options.
	StrictLint bool

	// ResolveLintCheck maps a check label to native rule names. Only the
	// compatibility adapter links the Atlas check table. Without a resolver
	// the reader rejects check blocks instead of dropping the policy.
	ResolveLintCheck func(code string) []string
	// RejectCloudDatabases refuses data.cloud_databases at declaration under strict compatibility.
	RejectCloudDatabases bool
	// RejectArtifactMigrationDir refuses a `migration.dir` naming an
	// `oci://`, `s3://`, `gs://` or `azureblob://` location, in the pinned
	// community binary's own words, when a command opens the directory. That
	// binary reads only local directories and `atlas://`; a compatibility
	// adapter selects this option for its strict policy. The default pulls the
	// directory from the location.
	RejectArtifactMigrationDir bool
	// IgnoreDialectDiffBlocks leaves every `diff "<label>"` block unapplied,
	// at the top level and in an env: the block is reported as ignored whatever
	// its label and attributes, since Atlas Community Edition plans no table
	// rebuild. The default reads `diff "clickhouse" { allow_recreate = true }`
	// as the request to create a table again where ClickHouse has no ALTER
	// TABLE for the change.
	IgnoreDialectDiffBlocks bool
}

// LoadAtlasFile loads the supported subset of an Atlas project config file. A
// missing file returns an empty config.
func LoadAtlasFile(path, envName string) (Config, error) {
	return LoadAtlasFileWithOptions(path, AtlasLoadOptions{EnvName: envName})
}

// LoadAtlasFileWithOptions loads the supported subset of an Atlas project
// config file with Atlas-compatible evaluation options. A missing file returns
// an empty config.
func LoadAtlasFileWithOptions(path string, opts AtlasLoadOptions) (Config, error) {
	configs, err := LoadAtlasFileCollectionWithOptions(path, opts)
	if err != nil {
		return Config{}, err
	}
	return singularAtlasConfig(configs, opts.EnvName, opts.Verb)
}

// LoadAtlasFileCollectionWithOptions loads every selected instance from an
// Atlas project config file with Atlas-compatible evaluation options. A
// missing file returns a collection containing one empty config.
func LoadAtlasFileCollectionWithOptions(
	path string,
	opts AtlasLoadOptions,
) ([]Config, error) {
	return loadAtlasFileCollection(path, opts, discoveredAtlasConfig)
}

type atlasConfigSource uint8

const (
	discoveredAtlasConfig atlasConfigSource = iota
	explicitAtlasConfig
)

func loadAtlasFileCollection(
	path string,
	opts AtlasLoadOptions,
	source atlasConfigSource,
) ([]Config, error) {
	// A missing atlas.hcl returns an empty collection below without ever
	// reaching ParseAtlasFSCollectionWithOptions, so the resolve that entry
	// point makes would never run and a malformed [IgnoreEnvSchemasEnvVar] value
	// would be honored as its default on exactly the projects that have no
	// config file. Resolving here refuses it whatever the file system holds.
	if err := ValidateAtlasEnvironmentVariables(); err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve atlas config path %s: %w", path, err)
	}
	root, err := os.OpenRoot(filepath.Dir(absolute))
	if errors.Is(err, fs.ErrNotExist) && source == discoveredAtlasConfig {
		return []Config{{}}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read atlas config %s: %w", path, err)
	}
	raw, err := atlasprojectpath.ReadProjectFile(root.FS(), filepath.Base(absolute))
	switch {
	case errors.Is(err, fs.ErrNotExist) && source == discoveredAtlasConfig:
		return []Config{{}}, root.Close()
	case err != nil:
		return nil, errors.Join(
			fmt.Errorf("failed to read atlas config %s: %w", path, err),
			root.Close(),
		)
	}
	configs, parseErr := ParseAtlasFSCollectionWithOptions(raw, path, root.FS(), opts)
	return configs, errors.Join(parseErr, root.Close())
}

// ParseAtlas parses the supported subset of an Atlas project config file,
// selecting envName. It is [ParseAtlasWithOptions] with default options, and
// the same confinement contract applies: file() and fileset() read nothing
// outside the directory that holds filename. An empty envName selects no env
// block, as [AtlasLoadOptions.EnvName] says. A named env must select exactly
// one instance; an env whose for_each expands to several is refused -- use
// [ParseAtlasCollectionWithOptions] for those.
func ParseAtlas(data []byte, filename, envName string) (Config, error) {
	return ParseAtlasWithOptions(data, filename, AtlasLoadOptions{EnvName: envName})
}

// ParseAtlasWithOptions parses the supported subset of an Atlas project config
// file with Atlas-compatible evaluation options.
//
// file() and fileset() resolve through a rooted handle on the directory that
// holds filename, so a symbolic link inside that directory cannot be used to
// read a file outside it. os.DirFS is deliberately not used here: it follows
// such a link out of the directory and hands back the target's contents.
func ParseAtlasWithOptions(data []byte, filename string, opts AtlasLoadOptions) (Config, error) {
	configs, err := ParseAtlasCollectionWithOptions(data, filename, opts)
	if err != nil {
		return Config{}, err
	}
	return singularAtlasConfig(configs, opts.EnvName, opts.Verb)
}

// ParseAtlasCollectionWithOptions parses every selected instance from an
// Atlas project config file with Atlas-compatible evaluation options.
//
// file() and fileset() use the same rooted filesystem for every instance, so
// expansion does not weaken the project directory confinement.
func ParseAtlasCollectionWithOptions(data []byte, filename string, opts AtlasLoadOptions) ([]Config, error) {
	if filename == "" {
		filename = AtlasFileName
	}
	root, err := os.OpenRoot(filepath.Dir(filename))
	if err != nil {
		// The directory is only reached by file() and fileset(). A config that
		// calls neither parses from an unreadable directory exactly as it did
		// before the sandbox was rooted, so the failure is reported by the
		// first read instead of by the parse.
		return ParseAtlasFSCollectionWithOptions(data, filename, unreadableFS{err: err}, opts)
	}
	configs, parseErr := ParseAtlasFSCollectionWithOptions(data, filename, root.FS(), opts)
	return configs, errors.Join(parseErr, root.Close())
}

// unreadableFS reports the same error from every open. It stands in for a
// directory that could not be opened, so the error surfaces at the read that
// needs it rather than at the parse that may never read anything.
type unreadableFS struct {
	err error
}

func (f unreadableFS) Open(name string) (fs.File, error) {
	return nil, &fs.PathError{Op: "open", Path: name, Err: f.err}
}

// ParseAtlasFSWithOptions parses an Atlas project config while resolving
// file() and fileset() through fsys. fsys must be rooted at the directory that
// contains filename.
//
// fsys is the outer boundary of the file() sandbox: pass an escape-resistant
// filesystem such as os.Root.FS(). The sandbox refuses absolute paths, parent
// traversal, and the symbolic-link escapes it can resolve itself, but only the
// filesystem can refuse the rest -- a link chain it cannot follow, or a path
// swapped for a link between the check and the read.
func ParseAtlasFSWithOptions(
	data []byte,
	filename string,
	fsys fs.FS,
	opts AtlasLoadOptions,
) (Config, error) {
	configs, err := ParseAtlasFSCollectionWithOptions(data, filename, fsys, opts)
	if err != nil {
		return Config{}, err
	}
	return singularAtlasConfig(configs, opts.EnvName, opts.Verb)
}

// ParseAtlasFSCollectionWithOptions parses every selected Atlas project config
// instance while resolving file() and fileset() through fsys. fsys must be
// rooted at the directory that contains filename.
func ParseAtlasFSCollectionWithOptions(
	data []byte,
	filename string,
	fsys fs.FS,
	opts AtlasLoadOptions,
) ([]Config, error) {
	if filename == "" {
		filename = AtlasFileName
	}
	// The opt-out is resolved before the document is parsed, not when the parser
	// is built. hclsyntax.ParseConfig returns first on a document that does not
	// parse, so resolving after it would hide a malformed
	// [IgnoreEnvSchemasEnvVar] behind the syntax diagnostic: the operator would
	// fix the file and only then meet the environment error, on the next run.
	// This is the single entry point every ParseAtlas* API reaches, so one
	// resolve here covers all of them.
	ignoreSchemas, err := ignoreEnvSchemas.Resolve()
	if err != nil {
		return nil, err
	}
	if err := hcldiag.CheckNesting(data, filename); err != nil {
		return nil, err
	}
	file, diags := hclsyntax.ParseConfig(data, filename, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil, fmt.Errorf("parse atlas project config: %s", hcldiag.Stable(diags).Error())
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil, fmt.Errorf("parse atlas project config: unsupported body type %T", file.Body)
	}

	p, err := newAtlasParser(opts.Context, fsys, opts.Vars, filename, opts.RejectListMapForEach, ignoreSchemas)
	if err != nil {
		return nil, err
	}
	p.source = data
	p.rejectCompositeSchema = opts.RejectCompositeSchema
	p.rejectExternalSchema = opts.RejectExternalSchema
	p.rejectAzureDBToken = opts.RejectAzureDBToken
	p.rejectBlobDir = opts.RejectBlobDir
	p.rejectDatabricksLakebaseToken = opts.RejectDatabricksLakebaseToken
	p.ignoreDockerBlocks = opts.IgnoreDockerBlocks
	p.ignoreDialectDiffBlocks = opts.IgnoreDialectDiffBlocks
	p.ignoreRepoStorage = opts.IgnoreRepoStorage
	p.strictSensitiveMode = opts.StrictSensitiveMode
	p.strictLint = opts.StrictLint
	p.rejectBareTxMode = opts.RejectBareTxMode
	p.resolveLintCheck = opts.ResolveLintCheck
	p.ignoreTests = opts.IgnoreTests
	p.rejectCloudDatabases = opts.RejectCloudDatabases
	p.ignoreVersionedExtensions = opts.IgnoreVersionedExtensions
	p.rejectArtifactMigrationDir = opts.RejectArtifactMigrationDir
	p.addressCandidates = addressCandidates(body)
	p.locals = localExpressions(body)
	p.valueSources = readValueSources(body)
	configs, err := p.parseCollection(body, opts)
	if _, limited := errors.AsType[*hcldiag.LimitError](err); limited {
		return nil, err
	}
	// The secrets are read once, after every instance is expanded, so reading
	// them costs one evaluation of each slot per context it evaluates in.
	held := p.heldSecrets()
	// The command that loads the file masks its later errors against what the
	// file holds secret: a schema file a data "hcl_schema" block passes a
	// sensitive value to quotes it when a call on it fails, long after this
	// parser is gone. A value that only may be a secret is left out: masked in
	// every error of the command, the argument of a format() that takes its
	// arguments by index would take its text out of a directory name.
	dburldisplay.RecordErrorSecrets(p.runContext, held.secret)
	if err != nil {
		return nil, p.maskError(err, held.display())
	}
	withProgramSecrets(configs, held.secret)
	for i := range configs {
		if configs[i].presence.has(fieldExclude) {
			configs[i].ExcludeOrigin = filename
		}
		if configs[i].presence.has(fieldInclude) {
			configs[i].IncludeOrigin = filename
		}
	}
	return configs, nil
}

// singularAtlasConfig narrows a selection to the one instance a verb can take.
//
// The refusal names the verb and the block, because the alternative was a
// sentence about a "collection-valued API" -- an internal detail an operator
// cannot act on, and one that read like a bug rather than like a limit of the
// verb they ran (stokaro/ptah#1696).
//
// A config with no [Config.EnvInstance] comes from a block without for_each, so
// beside another config it means that several blocks define the env.
func singularAtlasConfig(configs []Config, envName, verb string) (Config, error) {
	switch {
	case len(configs) == 1:
		return configs[0], nil
	case len(configs) == 0:
		return Config{}, fmt.Errorf("atlas env %q selected no project config instances", envName)
	case slices.ContainsFunc(configs, func(config Config) bool { return config.EnvInstance == 0 }):
		return Config{}, fmt.Errorf(
			"%s takes one environment, and %s declares env %q more than once. "+
				"Give each env block a name of its own, and select one of them",
			verbOrCommand(verb),
			AtlasFileName,
			envName,
		)
	default:
		return Config{}, fmt.Errorf(
			"%s cannot run against a for_each env: %s env %q expands to %d environments, "+
				"and this command takes one. Select a single environment, or run the command once per instance",
			verbOrCommand(verb),
			AtlasFileName,
			envName,
			len(configs),
		)
	}
}

// verbOrCommand names the caller for the refusal above, falling back to a
// general noun when the caller did not say.
func verbOrCommand(verb string) string {
	if strings.TrimSpace(verb) == "" {
		return "this command"
	}
	return verb
}

type atlasParser struct {
	ignoreTests bool
	// Each expansion resolves only the computed names that its key selects.
	evaluator  *atlasEvaluator
	runContext context.Context
	fsys       fs.FS
	// source is the document's raw bytes, kept so an attribute can be read as
	// the EXPRESSION its author wrote rather than as a value. A declared lint
	// rule's `match` is a predicate over a statement that does not exist while
	// the project file is being read, so it is captured verbatim and compiled
	// later (stokaro/ptah#1706).
	source      []byte
	ctx         *hcl.EvalContext
	varOverride map[string]cty.Value
	// ignoreEnvSchemas carries the resolved [IgnoreEnvSchemasEnvVar] value,
	// read by the caller before the document is parsed rather than at the
	// `schemas` arm. The arm is only reached by a config that spells the
	// attribute in the selected environment, so resolving there made a malformed
	// value depend on the file under parse: the same broken environment failed
	// one project and was ignored by the next.
	ignoreEnvSchemas bool
	// baseDir is the directory that contains the parsed atlas.hcl file, as
	// spelled by the caller. Relative data.external_schema working_dir values
	// resolve against it so the configured program runs where the config file
	// lives, matching how other atlas.hcl relative paths behave.
	baseDir string
	// rejectListMapForEach selects the narrower dynamic-env type boundary for
	// consumers that need it without narrowing the parser's default behavior.
	rejectListMapForEach bool
	// ignoreDialectDiffBlocks is [AtlasLoadOptions.IgnoreDialectDiffBlocks].
	ignoreDialectDiffBlocks bool
	// ignoreDockerBlocks is [AtlasLoadOptions.IgnoreDockerBlocks].
	ignoreDockerBlocks bool
	// ignoreRepoStorage is [AtlasLoadOptions.IgnoreRepoStorage].
	ignoreRepoStorage         bool
	strictSensitiveMode       bool
	strictLint                bool
	rejectBareTxMode          bool
	resolveLintCheck          func(string) []string
	rejectCloudDatabases      bool
	ignoreVersionedExtensions bool
	// rejectArtifactMigrationDir is
	// [AtlasLoadOptions.RejectArtifactMigrationDir].
	rejectArtifactMigrationDir bool
	// externalSchemas holds the declared data.external_schema sources by name.
	externalSchemas map[string]externalSchemaDataSource
	// migrationDirectories holds immutable data.template_dir filesystems by
	// their mem:// URL. The map is shared across parser copies and attached to
	// each selected Config after evaluation.
	migrationDirectories map[string]MigrationDirectorySource
	// sensitiveValues holds the resolved values of variables declared
	// `sensitive = true`, so they can be scrubbed from any diagnostic before it
	// reaches stderr. HCL renders function arguments into its own error text --
	// `file(var.secret)` produces `openat <the secret>: no such file` -- so a
	// diagnostic that is merely passed through leaks exactly what `sensitive`
	// exists to protect.
	//
	// It is a pointer for the same reason ctx is: the parser is passed by
	// value, so a plain slice field would be appended to on a copy and the
	// values would never reach the scrubber.
	sensitiveValues *[]string
	// sensitiveNames holds the NAMES of those variables.
	//
	// Scrubbing by value only removes the value as it was authored. A function
	// that transforms its argument defeats that: `file(jsonencode(var.token))`
	// on a token containing a backslash fails with the escaped spelling, which
	// does not contain the original as a substring and therefore survives the
	// scrubber. Knowing the names lets a diagnostic be withheld whenever the
	// expression touched a sensitive variable at all, which is decidable where
	// "did any function derive a value from it" is not.
	sensitiveNames *map[string]struct{}
	// addressCandidates are the expressions of the file that may write an
	// address, and locals the expression of each local it declares, read
	// before anything is evaluated so an error can be masked against what
	// reaches a secret place of an address. See [atlasParser.addressSecrets].
	addressCandidates []hclsyntax.Expression
	locals            map[string]hclsyntax.Expression
	// valueSources are the for_each and data blocks that pass a value on to
	// the expressions naming them, read as the locals are, so a failing
	// expression can be followed to the sensitive variables it reads. See
	// [atlasParser.readsSensitive].
	valueSources valueSources
	// instanceContexts holds the context of each env instance a for_each
	// expanded, with the range of the block that declares it, so an error
	// masked after the instance is gone still reads what `each` gave an
	// expression of that block. Pointer for the same reason as sensitiveValues.
	instanceContexts *[]instanceContext
	// ignored records the constructs tolerated under Atlas CE's
	// unknown-name policy, so the caller can report them. Pointer for the same
	// reason as sensitiveValues: the parser is passed by value.
	ignored     *[]IgnoredAtlasConstruct
	ignoredSeen map[ignoredAtlasConstructKey]int
	// ignoredEvaluated marks the index of each construct of ignored the parse
	// evaluated, so [atlasParser.noteIgnored] can tell the first value from a
	// second one that disagrees. A plain map for the reason hclSchemaScopes is
	// one.
	ignoredEvaluated map[int]bool
	// ignoredAt holds where each construct of ignored starts, at the same
	// index, so [atlasParser.ignoredConstructs] can say which sit in a
	// selected env block.
	ignoredAt *[]hcl.Pos
	// hclSchemaScopes records, per data "hcl_schema" name, the variable values
	// that block scopes to its files and the file:// URLs it minted, so
	// [atlasParser.schemaSourceVarScopes] can attribute an evaluated `src` list
	// back to the block it came from. A plain map: the parser is passed by value
	// but a map header is shared, and every write happens before any env body is
	// parsed.
	hclSchemaScopes map[string]hclSchemaVarScope
	// compositeSchemas records each evaluated data "composite_schema" block by
	// name, for [Config.CompositeSchema]. A plain map for the reason
	// hclSchemaScopes is one.
	compositeSchemas map[string]CompositeSchema
	// rejectCompositeSchema is [AtlasLoadOptions.RejectCompositeSchema].
	rejectCompositeSchema bool
	// rejectExternalSchema is [AtlasLoadOptions.RejectExternalSchema].
	rejectExternalSchema bool
	// rejectAzureDBToken is [AtlasLoadOptions.RejectAzureDBToken].
	rejectAzureDBToken            bool
	rejectDatabricksLakebaseToken bool
	// rejectBlobDir is [AtlasLoadOptions.RejectBlobDir].
	rejectBlobDir bool
}

// hclSchemaVarScope is one data "hcl_schema" block's contribution to the
// variable scoping rule: the values it declares, and the source URLs it minted.
type hclSchemaVarScope struct {
	// values is the decoded `vars` map, nil when the block declares none. A nil
	// map still scopes: see [Config.SchemaSourceVars].
	values map[string]cty.Value
	// urls are the file:// URLs this block put into data.hcl_schema.<name>.url.
	urls []string
}

type ignoredAtlasConstructKey struct {
	kind     string
	name     string
	filename string
	line     int
	column   int
}

// IgnoredAtlasConstruct is an atlas.hcl name that was accepted and not acted
// on, matching what Atlas CE does with a name it does not recognize.
//
// Atlas CE reports nothing for these names. Ptah records them so callers can
// make the no-op visible; the Ptah CLIs warn on stderr while preserving the
// command's stdout and exit code.
type IgnoredAtlasConstruct struct {
	// Name is the construct's name as written.
	Name string
	// Kind is "block" or "attribute".
	Kind string
	// Path is the dotted path of the construct below its env block, or below
	// the top of the file for one outside every env: `migration.skip_lock`
	// for `env { migration { skip_lock = true } }`, `format.migrate.custom`
	// for a template under `format { migrate { ... } }`. A construct written
	// directly in an env or at the top of the file has its name as its path.
	// A command that reads a name Atlas CE ignores matches the path, because
	// the same name can sit in several blocks.
	Path string
	// InSelectedEnv reports whether the construct sits inside an env block the
	// parse selected. The list holds the tolerated names of every env in the
	// file, so a construct in another env is listed with InSelectedEnv false,
	// as is one outside every env.
	InSelectedEnv bool
	// Value is what an attribute holds where the parse evaluated it, in a
	// selected env or at the top of the file, when that value is a boolean or
	// a number: "true", "false", or the number in decimal. A caller tells a
	// setting that asks for a behavior from one that turns it off by it:
	// `skip_lock = false` asks for the lock a command takes anyway. Value is
	// empty for a block, for an attribute in another env, and for any other
	// value. A string is left out because it may carry a secret, which the
	// parser keeps out of what it reports. The instances of a for_each env
	// share one record of each construct, so where they evaluate it to
	// different values, Value is empty too, and where one of those values is
	// a boolean or a number, Disagrees says so.
	Value string
	// Disagrees reports that two instances of a for_each env give the
	// attribute different values where one of them is a boolean or a number,
	// so no one Value stands for the env.
	Disagrees bool
	// UnmanagedObjects reports an attribute of a `mode "<engine>"` block that
	// turns on a kind of object Ptah does not manage on that engine, such as
	// `wasm_modules = true` for ClickHouse. A name that turns on what Ptah does
	// anyway, and one of another block, report false.
	UnmanagedObjects bool `json:",omitempty"`
	// Filename and Line locate it. The position matters because the same name
	// is tolerated in one place and fatal in another.
	Filename string
	Line     int
}

// ignoredConstructPath is the [IgnoredAtlasConstruct.Path] of name in the
// body scope names: scope without the env block or the top of the file it
// starts from, then name.
func ignoredConstructPath(scope, name string) string {
	for _, root := range []string{atlasTopLevelScope, "env"} {
		if scope == root {
			return name
		}
		if rest, found := strings.CutPrefix(scope, root+"."); found {
			return rest + "." + name
		}
	}
	return scope + "." + name
}

func newAtlasParser(
	runContext context.Context,
	fsys fs.FS,
	rawVars []string,
	filename string,
	rejectListMapForEach,
	ignoreSchemas bool,
) (atlasParser, error) {
	if runContext == nil {
		runContext = context.Background()
	}
	overrides, err := atlashcl.ParseVarOverrides(rawVars)
	if err != nil {
		return atlasParser{}, err
	}
	// Addressable locals rather than &[]T{}: make's result is not
	// addressable, and new([]T) would point at a nil slice instead of an
	// empty one, which is a different value to every reader of these fields.
	sensitiveValues := make([]string, 0)
	sensitiveNames := make(map[string]struct{})
	ignored := make([]IgnoredAtlasConstruct, 0)
	instanceContexts := make([]instanceContext, 0)
	ignoredAt := make([]hcl.Pos, 0)
	return atlasParser{
		runContext:       runContext,
		fsys:             fsys,
		sensitiveValues:  &sensitiveValues,
		instanceContexts: &instanceContexts,
		sensitiveNames:   &sensitiveNames,
		ignored:          &ignored,
		ignoredSeen:      make(map[ignoredAtlasConstructKey]int),
		ignoredEvaluated: make(map[int]bool),
		ignoredAt:        &ignoredAt,
		ctx: &hcl.EvalContext{
			Variables: make(map[string]cty.Value),
			Functions: atlasProjectFunctions(fsys),
		},
		varOverride:          overrides,
		ignoreEnvSchemas:     ignoreSchemas,
		baseDir:              filepath.Dir(filename),
		rejectListMapForEach: rejectListMapForEach,
		externalSchemas:      make(map[string]externalSchemaDataSource),
		hclSchemaScopes:      make(map[string]hclSchemaVarScope),
		compositeSchemas:     make(map[string]CompositeSchema),
		migrationDirectories: make(map[string]MigrationDirectorySource),
	}, nil
}

// declaredAtlasEnvs lists the env blocks of an atlas.hcl in the order the file
// declares them. An unlabeled block is listed with an empty name, because its
// name is an expression only a selection evaluates.
func declaredAtlasEnvs(envs []atlasEnvBlock) []DeclaredEnv {
	if len(envs) == 0 {
		return nil
	}
	declared := make([]DeclaredEnv, 0, len(envs))
	for _, env := range envs {
		declared = append(declared, DeclaredEnv{File: env.block.DefRange().Filename, Name: env.name})
	}
	return declared
}

func (p atlasParser) parseCollection(body *hclsyntax.Body, opts AtlasLoadOptions) ([]Config, error) {
	envName := opts.EnvName
	p.ctx.Variables["atlas"] = cty.ObjectVal(map[string]cty.Value{
		"env": cty.StringVal(envName),
	})

	base := Config{sourceFile: body.SrcRange.Filename}
	blocks, err := p.collectAtlasTopBlocks(body.Blocks)
	if err != nil {
		return nil, err
	}
	if err := p.validateAtlasEnvStructures(blocks.envs); err != nil {
		return nil, err
	}
	selected := selectAtlasEnvBlocks(blocks.envs, envName)
	if envName != "" && len(selected) == 0 && !opts.AllowUnmatchedEnv && (opts.RequireEnv || len(blocks.envs) > 0) {
		if len(blocks.envs) == 0 {
			return nil, fmt.Errorf("atlas env %q not found in %s", envName, base.sourceFile)
		}
		return nil, fmt.Errorf("atlas env %q not found", envName)
	}
	base.DeclaredEnvs = declaredAtlasEnvs(blocks.envs)
	if err := p.configureEvalContext(
		blocks.variables,
		blocks.locals,
		blocks.data,
		blocks.docker,
		atlasEvaluationRoots(body.Attributes, blocks, selected),
	); err != nil {
		return nil, err
	}

	if err := p.parseAtlasBase(body, blocks, &base); err != nil {
		return nil, err
	}
	// With no matching env, only the file's top-level settings apply.
	if len(selected) == 0 {
		base.migrationDirectories = cloneMigrationDirectories(p.migrationDirectories)
		p.bindRemoteDirectories(base.migrationDirectories, atlasregistry.Storage{})
		base.compositeSchemas = mergeCompositeSchemas(p.compositeSchemas, nil)
		base.IgnoredConstructs = p.ignoredConstructs(nil)
		return []Config{base}, nil
	}

	configs := make([]Config, 0, len(selected))
	for _, env := range selected {
		instances, err := p.parseAtlasEnvInstances(env, envName)
		if err != nil {
			return nil, err
		}
		for _, instance := range instances {
			merged := mergeAtlasEnv(base, instance)
			merged.migrationDirectories = cloneMigrationDirectories(p.migrationDirectories)
			p.bindRemoteDirectories(merged.migrationDirectories, merged.Migration.Repo.storage())
			merged.compositeSchemas = mergeCompositeSchemas(p.compositeSchemas, nil)
			if err := p.resolveExternalSchemaMarkers(&merged); err != nil {
				return nil, err
			}
			configs = append(configs, merged)
		}
	}
	if len(configs) == 0 {
		return nil, p.noEnvInstance(envName, selected)
	}
	ignored := p.ignoredConstructs(selected)
	for i := range configs {
		configs[i].IgnoredConstructs = slices.Clone(ignored)
	}
	return configs, nil
}

// noEnvInstance says why the selected env blocks produced no environment: a
// for_each with no elements, or a name that evaluates to another one. Each
// for_each has already been evaluated and checked by parseAtlasEnvInstances.
func (p atlasParser) noEnvInstance(envName string, selected []atlasEnvBlock) error {
	for _, env := range selected {
		attr, ok := env.block.Body.Attributes["for_each"]
		if !ok {
			continue
		}
		if value, diags := attr.Expr.Value(p.ctx); !diags.HasErrors() && value.LengthInt() == 0 {
			return fmt.Errorf("atlas env %q has no instances: its for_each is empty at %s:%d",
				envName, attr.NameRange.Filename, attr.NameRange.Start.Line)
		}
	}
	return fmt.Errorf("atlas env %q not found", envName)
}

func (p atlasParser) parseAtlasBase(body *hclsyntax.Body, blocks atlasTopBlocks, base *Config) error {
	var globalTests, globalSecurity []*hclsyntax.Block
	for _, block := range blocks.ignored {
		if !p.ignoreTests && block.Type == "test" {
			globalTests = append(globalTests, block)
			continue
		}
		if !p.ignoreTests && block.Type == "security" {
			globalSecurity = append(globalSecurity, block)
			continue
		}
		if err := p.evaluateIgnoredBody(atlasTopLevelScope+"."+block.Type, block.Body); err != nil {
			return err
		}
		p.noteIgnored("block", block.Type, ignoredConstructPath(atlasTopLevelScope, block.Type), block.TypeRange, cty.NilVal)
	}
	// CE's tolerance covers unknown ATTRIBUTES as well as blocks -- measured,
	// and the point stokaro/ptah#1014 left open. Evaluation happens after the
	// selected data-source dependency graph is available, so a top-level value
	// can reference data without making every declaration eager.
	for _, name := range sortedAttributeNames(body.Attributes) {
		attr := body.Attributes[name]
		value, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() {
			return p.evaluationFailed(name, attr, diags)
		}
		if err := checkAtlasToleratedValue(atlasTopLevelScope, name, attr, value); err != nil {
			return err
		}
		p.noteIgnored("attribute", name, ignoredConstructPath(atlasTopLevelScope, name), attr.NameRange, value)
	}
	// Exporters are top-level and env-independent: an exporter names an output
	// format, and a format does not change because a different database was
	// selected. Parsing them into base means every env instance inherits the
	// same set through Merge (stokaro/ptah#1620).
	for _, block := range blocks.exporters {
		if err := p.parseAtlasExporterBlock(block, base); err != nil {
			return err
		}
	}
	if err := p.parseSingleAtlasBlock(globalTests, base, p.parseTests); err != nil {
		return err
	}
	if err := p.parseSingleAtlasBlock(globalSecurity, base, p.parseSecurity); err != nil {
		return err
	}
	if err := p.parseSingleAtlasBlock(blocks.globalDiff, base, p.parseDiff); err != nil {
		return err
	}
	if err := p.parseDialectDiffs(blocks.dialectDiff, base); err != nil {
		return err
	}
	return p.parseSingleAtlasBlock(blocks.globalLint, base, p.parseLint)
}

func mergeAtlasEnv(base, instance Config) Config {
	if instance.presence.has(fieldLintAnalyzers) {
		base.presence = base.presence.clone()
		base.presence.unmark(fieldLintRuleConfigs)
		base.presence.unmark(fieldLintNaming)
		base.presence.removePrefix(lintRuleConfigFieldPrefix)
		base.Lint.RuleConfigs = cloneLintRuleConfigs(base.Lint.RuleConfigs)
		maps.DeleteFunc(base.Lint.RuleConfigs, func(_ string, value LintRuleConfig) bool { return value.Match == "" })
		base.Lint.Naming = nil
		base.Lint.UnsupportedAnalyzerOption = ""
	}
	return Merge(base, instance)
}

type atlasTopBlocks struct {
	data       []*hclsyntax.Block
	docker     []*hclsyntax.Block
	globalDiff []*hclsyntax.Block
	// dialectDiff holds the top-level diff blocks that carry a label.
	dialectDiff []*hclsyntax.Block
	globalLint  []*hclsyntax.Block
	envs        []atlasEnvBlock
	locals      []*hclsyntax.Block
	variables   []*hclsyntax.Block
	exporters   []*hclsyntax.Block
	ignored     []*hclsyntax.Block
}

func (p atlasParser) collectAtlasTopBlocks(blocks []*hclsyntax.Block) (atlasTopBlocks, error) {
	collected := atlasTopBlocks{}
	for _, block := range blocks {
		if err := p.collectAtlasTopBlock(block, &collected); err != nil {
			return atlasTopBlocks{}, err
		}
	}
	return collected, nil
}

// atlasBlockNotSupported reproduces CE's refusal of the `atlas` init block. Its
// two spellings fail differently, and both are measured.
func atlasBlockNotSupported(block *hclsyntax.Block) error {
	if len(block.Labels) > 0 {
		return fmt.Errorf("init block %q cannot have labels", block.Type)
	}
	return fmt.Errorf("atlas block is not supported by the community version of Atlas")
}

// ignoredConstructs returns the constructs the parse tolerated, each marked
// with whether it sits in one of the selected env blocks.
func (p atlasParser) ignoredConstructs(selected []atlasEnvBlock) []IgnoredAtlasConstruct {
	if p.ignored == nil || len(*p.ignored) == 0 {
		return nil
	}
	out := make([]IgnoredAtlasConstruct, len(*p.ignored))
	copy(out, *p.ignored)
	for i, start := range *p.ignoredAt {
		out[i].InSelectedEnv = slices.ContainsFunc(selected, func(env atlasEnvBlock) bool {
			body := env.block.Range()
			return body.Filename == out[i].Filename && body.ContainsPos(start)
		})
	}
	return out
}

// ceEnforcedConstructs lists scope-qualified names that Atlas CE genuinely
// decodes and acts on, but Ptah does not implement.
//
// These must keep being refused rather than swept into the unknown-name
// tolerance. Accepting them would produce the worst outcome available: the user
// writes a policy, nothing enforces it, and nothing says so. A loud refusal is
// a divergence from CE, but it is the safe direction; silent non-enforcement is
// not. Each entry was measured on the pinned CE binary by planting a value the
// target field cannot hold and checking whether CE reports a decode failure --
// a name CE ignores cannot produce one:
//
//	lint { destructive { error = "x" } } -> "parsing destructive check options"
//	lint { condrop { error = "x" } }     -> "parsing datadepend check options"
//	diff { skip { drop_schema = "x" } }  -> attr "drop_schema" cannot be read as bool
//	env { schema { repo { name = 1 } } } -> attr "name" cannot be read as string
//	env { schemas = "one" }              -> field is of type slice but attr
//	                                        "schemas" is type: string
//
// The same probe run against lint.naming, lint.statement, lint.non_linear,
// lint.ownership, lint.check, lint.rule, destructive.allow_table and
// schema.mode.sensitive stays silent. The default policy lets commands that
// do not lint load analyzer options. Lint refuses unsupported policy rather
// than reporting success without applying it. At env scope the probe
// also stays silent for baseline, dir, driver, log, plan, project, registry, to
// and vars, measured with an object value against a nonsense sibling as the
// control -- a name CE decodes at all refuses an object, so silence on the
// control is what keeps silence on the others meaningful.
//
// Note the probe only proves the positive: a decode failure means CE reads the
// field. Silence alone means nothing unless a known-decoded name in the SAME
// command produces a failure -- `migration { baseline = [1,2] }` is silent under
// `migrate diff` purely because that command never reads baseline.
// lint.destructive is decoded by CE too, but Ptah already implements it, so it
// never reaches the tolerance path and is not listed here.
//
// The map is empty. lint.condrop, diff.skip.drop_schema, schema.repo and
// env.schemas each have a parser arm of their own, which puts them in the same
// position as lint.destructive: decoded, so never reaching the tolerance path,
// so nothing to hold back here. A parser arm rather than a refusal is the
// answer wherever the value has a meaning Ptah can carry out -- see
// [parseEnvAttr] and [IgnoreEnvSchemasEnvVar]. The map and
// enforcedByCE stay because the criterion above is the standing rule for the
// next name a probe catches -- an entry here is the holding pen for a construct
// CE acts on that Ptah has not implemented yet, and refusing is where such a
// construct waits.
//
// One class this map does not record -- a name CE decodes into a struct
// written as an OBJECT-VALUED ATTRIBUTE rather than as a block -- is answered
// in the structure validator's attribute/block split instead, which is where it
// belongs. It is not a holding-pen case: the attribute spelling
// carries no configuration on CE either, so matching it is a refusal and not an
// unimplemented setting. See [atlasStructAttributeRule].
//
// env.migration.baseline was the one name the probe had caught that read as a
// holding-pen case, and it turned out to be neither a holding-pen case nor a
// refusal. `migration { baseline = [1,2] }` under `schema inspect --env local`
// answers `value of attr "baseline" cannot be read as string`, exit 1, on the
// pinned binary -- while skip_report and a frobnicate9 control in the SAME
// block under the SAME command both answer 0, which is what makes baseline's
// refusal meaningful. A map entry here would have been wrong: it refuses the
// name outright, and a well-formed `baseline = "20240101000000"` exits 0 on
// that binary. The answer is [atlasDecodedLeafAttributes], which refuses the
// value the binary refuses and tolerates the value it takes.
//
// That closes the rule (a) exposure and not stokaro/ptah#934 item 5a. Acting on
// a well-formed baseline still needs `migrate apply`, which reads --baseline
// into its run options before project config is merged, so the value is carried
// out nowhere yet and the ignored-name warning says so.
var ceEnforcedConstructs = make(map[string]struct{})

// enforcedByCE reports whether a scope-qualified name is one CE acts on.
//
// The same block may sit at the top level or inside env -- `lint` and `diff`
// are both -- so the env prefix is stripped before the lookup rather than every
// name being registered twice.
func enforcedByCE(scope, name string) bool {
	if _, ok := ceEnforcedConstructs[scope+"."+name]; ok {
		return true
	}
	_, ok := ceEnforcedConstructs[strings.TrimPrefix(scope, "env.")+"."+name]
	return ok
}

// tolerateUnknownAttr accepts an attribute name Atlas CE does not recognize.
//
// The expression is still evaluated and its failure still returned: CE's
// tolerance is name-level, not subtree-level, so `env { frobnicate = var.nope }`
// is fatal on CE even though `env { frobnicate = "x" }` is not.
//
// scope is the dotted path of the enclosing body, used to keep names CE really
// enforces out of the tolerance -- see ceEnforcedConstructs.
func (p atlasParser) tolerateUnknownAttr(scope, name string, attr *hclsyntax.Attribute) error {
	// The mode parser has validated the enum. Atlas CE evaluates a bare
	// ALLOW as an undeclared variable, which strict mode retains.
	if scope == "env.schema.mode" && name == "sensitive" && !p.strictSensitiveMode {
		p.noteIgnored("attribute", name, ignoredConstructPath(scope, name), attr.NameRange, cty.StringVal("ALLOW"))
		return nil
	}
	if err := rejectEnforcedConstruct(scope, name, attr.NameRange); err != nil {
		return err
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return p.evaluationFailed(name, attr, diags)
	}
	// A name CE decodes is not tolerable in every shape. This is the right place
	// for that check rather than the structure validator: it runs once per
	// SELECTED env with `var`, `local` and `data` already in the context. See
	// [checkAtlasToleratedValue].
	if err := checkAtlasToleratedValue(scope, name, attr, value); err != nil {
		return err
	}
	p.noteIgnored("attribute", name, ignoredConstructPath(scope, name), attr.NameRange, value)
	return nil
}

// tolerateUnknownBlock accepts a block name Atlas CE does not recognize, with
// the same name-level and enforced-name rules as tolerateUnknownAttr.
func (p atlasParser) tolerateUnknownBlock(scope string, block *hclsyntax.Block) error {
	if err := rejectEnforcedConstruct(scope, block.Type, block.TypeRange); err != nil {
		return err
	}
	if err := p.evaluateIgnoredBody(scope+"."+block.Type, block.Body); err != nil {
		return err
	}
	p.noteIgnored("block", block.Type, ignoredConstructPath(scope, block.Type), block.TypeRange, cty.NilVal)
	return nil
}

func (p atlasParser) recordIgnoredAttr(scope, name string, attr *hclsyntax.Attribute) error {
	if err := rejectEnforcedConstruct(scope, name, attr.NameRange); err != nil {
		return err
	}
	p.noteIgnored("attribute", name, ignoredConstructPath(scope, name), attr.NameRange, cty.NilVal)
	return nil
}

func (p atlasParser) recordIgnoredBlock(scope string, block *hclsyntax.Block) error {
	if err := rejectEnforcedConstruct(scope, block.Type, block.TypeRange); err != nil {
		return err
	}
	p.noteIgnored("block", block.Type, ignoredConstructPath(scope, block.Type), block.TypeRange, cty.NilVal)
	return nil
}

func rejectEnforcedConstruct(scope, name string, rng hcl.Range) error {
	if enforcedByCE(scope, name) {
		return unsupported(name, rng)
	}
	return nil
}

// noteIgnored records a construct tolerated under the unknown-name policy.
// path is its [IgnoredAtlasConstruct.Path], and value what the parse
// evaluated it to, or [cty.NilVal] where it evaluated nothing.
//
// The structure pass records a construct before the tolerance path evaluates
// it, and each instance of a for_each env evaluates it again, so a construct
// seen again keeps its first record. Its first value is kept, and a value that
// disagrees with it empties it: one record cannot say what two instances hold.
func (p atlasParser) noteIgnored(kind, name, path string, rng hcl.Range, value cty.Value) {
	if p.ignored == nil {
		return
	}
	key := ignoredAtlasConstructKey{
		kind: kind, name: name, filename: rng.Filename,
		line: rng.Start.Line, column: rng.Start.Column,
	}
	if p.ignoredSeen != nil {
		if index, ok := p.ignoredSeen[key]; ok {
			p.noteIgnoredValue(index, value)
			return
		}
		p.ignoredSeen[key] = len(*p.ignored)
	}
	*p.ignored = append(*p.ignored, IgnoredAtlasConstruct{
		Name: name, Kind: kind, Path: path, Filename: rng.Filename, Line: rng.Start.Line,
	})
	*p.ignoredAt = append(*p.ignoredAt, rng.Start)
	p.noteIgnoredValue(len(*p.ignored)-1, value)
}

// noteIgnoredValue records value, what the parse evaluated the construct at
// index to, and does nothing for [cty.NilVal]: the first value is kept, and a
// later one that differs empties it.
func (p atlasParser) noteIgnoredValue(index int, value cty.Value) {
	if value == cty.NilVal {
		return
	}
	text := ignoredConstructValue(value)
	construct := &(*p.ignored)[index]
	switch {
	case p.ignoredEvaluated == nil:
		construct.Value = text
	case !p.ignoredEvaluated[index]:
		construct.Value = text
		p.ignoredEvaluated[index] = true
	case construct.Value != text:
		construct.Value = ""
		construct.Disagrees = true
	}
}

// ignoredConstructValue is the [IgnoredAtlasConstruct.Value] of value.
func ignoredConstructValue(value cty.Value) string {
	if value == cty.NilVal || value.IsNull() || !value.IsKnown() {
		return ""
	}
	switch value.Type() {
	case cty.Bool:
		return strconv.FormatBool(value.True())
	case cty.Number:
		return value.AsBigFloat().Text('f', -1)
	default:
		return ""
	}
}

// evaluateIgnoredBody evaluates every expression inside a construct whose NAME
// is being ignored, returning the first failure.
//
// This is what makes the tolerance name-level rather than subtree-level, which
// is how Atlas CE behaves: it drops the decoded result of an unrecognized name
// but still evaluates the body, so an unresolvable reference inside an ignored
// block is fatal. Measured on the pinned CE binary:
//
//	frobnicate { v = "literal" }         -> exit 0, 0 bytes on stderr
//	frobnicate { v = var.undefined_ref } -> exit 1, "Unsupported attribute"
//
// Skipping the subtree instead would accept the second file, which CE rejects,
// making this implementation LOOSER than CE -- the more dangerous direction.
//
// The value rules run here too, for the same reason and one step further: an
// ignored block can CONTAIN a name CE decodes. `test` is the measured case --
// the block is dropped whole by both binaries, and CE still decodes `schema`
// and `migrate` inside it. Scope is threaded rather than dropped so those rules
// can be keyed by where the name sits, exactly as they are on the attribute
// path.
func (p atlasParser) evaluateIgnoredBody(scope string, body *hclsyntax.Body) error {
	if body == nil {
		return nil
	}
	for _, name := range sortedAttributeNames(body.Attributes) {
		attr := body.Attributes[name]
		value, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() {
			return p.evaluationFailed(name, attr, diags)
		}
		if err := checkAtlasToleratedValue(scope, name, attr, value); err != nil {
			return err
		}
	}
	for _, block := range body.Blocks {
		if err := p.evaluateIgnoredBody(scope+"."+block.Type, block.Body); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) collectAtlasTopBlock(block *hclsyntax.Block, collected *atlasTopBlocks) error {
	switch block.Type {
	case "data":
		collected.data = append(collected.data, block)
	case "docker", "dev":
		// Read once the evaluation context exists, and only where a selected
		// env references it; see atlas_docker.go.
		collected.docker = append(collected.docker, block)
	case "diff":
		if len(block.Labels) > 0 {
			collected.dialectDiff = append(collected.dialectDiff, block)
			break
		}
		collected.globalDiff = append(collected.globalDiff, block)
	case atlasEnvBlockType:
		env, err := atlasEnvBlockFromHCL(block)
		if err != nil {
			return err
		}
		collected.envs = append(collected.envs, env)
	case "lint":
		collected.globalLint = append(collected.globalLint, block)
	case "locals":
		collected.locals = append(collected.locals, block)
	case "variable":
		collected.variables = append(collected.variables, block)
	case "exporter":
		collected.exporters = append(collected.exporters, block)
	case "atlas":
		// The one top-level name CE KNOWS and refuses, rather than not
		// recognizing. Measured across nine candidate names on the pinned CE
		// binary -- `cloud`, `docker`, `remote_dir`, `project`, `check`,
		// `exporter`, `script` and `test` are all tolerated; only `atlas` is
		// gated. Folding it into the unknown-name path would accept a config
		// CE rejects, making this surface LOOSER than CE.
		return atlasBlockNotSupported(block)
	default:
		// Atlas CE accepts an unrecognized top-level name and drops it. The
		// body is still evaluated -- see evaluateIgnoredBody.
		collected.ignored = append(collected.ignored, block)
	}
	return nil
}

func (p atlasParser) parseSingleAtlasBlock(
	blocks []*hclsyntax.Block,
	cfg *Config,
	parse func(*hclsyntax.Block, *Config) error,
) error {
	if len(blocks) > 1 {
		return unsupportedBlock(blocks[1])
	}
	if len(blocks) == 0 {
		return nil
	}
	return parse(blocks[0], cfg)
}

type atlasEnvBlock struct {
	name  string
	block *hclsyntax.Block
}

func (e atlasEnvBlock) labeled() bool {
	return len(e.block.Labels) == 1
}

func atlasEnvBlockFromHCL(block *hclsyntax.Block) (atlasEnvBlock, error) {
	if len(block.Labels) > 1 {
		return atlasEnvBlock{}, unsupportedBlock(block)
	}
	name := ""
	if len(block.Labels) == 1 {
		name = block.Labels[0]
	}
	return atlasEnvBlock{
		name:  name,
		block: block,
	}, nil
}

func (p atlasParser) parseAtlasEnvInstances(env atlasEnvBlock, selectedName string) ([]Config, error) {
	nameAttr := env.block.Body.Attributes["name"]
	forEachAttr, ok := env.block.Body.Attributes["for_each"]
	if !ok {
		instance, selected, err := p.parseAtlasEnvInstance(env, nameAttr, selectedName)
		if err != nil {
			return nil, err
		}
		if !selected {
			return nil, nil
		}
		return []Config{instance}, nil
	}
	forEach, diags := forEachAttr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed("for_each", forEachAttr, diags)
	}
	if forEach.IsNull() {
		return nil, fmt.Errorf("schemahcl: for_each cannot be null")
	}
	if !forEach.IsWhollyKnown() {
		return nil, fmt.Errorf("schemahcl: for_each must be wholly known")
	}
	forEachType := forEach.Type()
	if p.rejectListMapForEach && (forEachType.IsListType() || forEachType.IsMapType()) {
		return nil, fmt.Errorf("schemahcl: for_each does not support %s type", forEachType.FriendlyName())
	}
	if !forEachType.IsListType() &&
		!forEachType.IsTupleType() &&
		!forEachType.IsMapType() &&
		!forEachType.IsObjectType() &&
		!forEachType.IsSetType() {
		return nil, fmt.Errorf("schemahcl: for_each does not support %s type", forEachType.FriendlyName())
	}

	configs := make([]Config, 0, forEach.LengthInt())
	// cty preserves list/tuple order and gives map/object/set iterators a stable
	// key order, so one iterator defines the public expansion order.
	iterator := forEach.ElementIterator()
	instanceNumber := 0
	for iterator.Next() {
		instanceNumber++
		key, value := iterator.Element()
		child := p.ctx.NewChild()
		child.Variables = map[string]cty.Value{
			"each": cty.ObjectVal(map[string]cty.Value{
				"key":   key,
				"value": value,
			}),
		}
		if p.instanceContexts != nil {
			*p.instanceContexts = append(*p.instanceContexts, instanceContext{block: env.block.Range(), ctx: child})
		}
		instanceParser := p
		instanceParser.ctx = child
		if err := instanceParser.resolveEnvIndices(env); err != nil {
			return nil, fmt.Errorf("schemahcl: evaluate env block instance %d: %w", instanceNumber, err)
		}
		instance, selected, err := instanceParser.parseAtlasEnvInstance(env, nameAttr, selectedName)
		if err != nil {
			// Values commonly contain database URLs and may originate in a
			// sensitive variable. The ordinal identifies the failing expansion
			// without publishing credentials through the error path.
			return nil, fmt.Errorf("schemahcl: evaluate env block instance %d: %w", instanceNumber, err)
		}
		if selected {
			instance.EnvInstance = instanceNumber
			configs = append(configs, instance)
		}
	}
	return configs, nil
}

func (p atlasParser) parseAtlasEnvInstance(
	env atlasEnvBlock,
	nameAttr *hclsyntax.Attribute,
	selectedName string,
) (Config, bool, error) {
	name := env.name
	if nameAttr != nil {
		var err error
		name, err = p.nonEmptyStringAttr("name", nameAttr)
		if err != nil {
			return Config{}, false, err
		}
	}
	cfg, err := p.parseEnv(env, name)
	if err != nil {
		return Config{}, false, err
	}
	if selectedName != "" && name != selectedName {
		return Config{}, false, nil
	}
	return cfg, true, nil
}

func (p atlasParser) parseEnv(env atlasEnvBlock, name string) (Config, error) {
	cfg := Config{
		EnvName: name,
	}
	cfg.presence.mark(fieldEnvName)

	for attrName, attr := range attributesInSourceOrder(env.block.Body.Attributes) {
		if err := p.parseEnvAttr(attrName, attr, &cfg); err != nil {
			return Config{}, err
		}
	}

	seen := make(map[string]struct{})
	for _, nested := range env.block.Body.Blocks {
		if err := p.parseEnvBlock(nested, seen, &cfg); err != nil {
			return Config{}, err
		}
	}

	return cfg, nil
}

func recordEnvBlock(block *hclsyntax.Block, seen map[string]struct{}) error {
	// A check block is addressed by its label, so `check "migrate_apply"` and
	// `check "schema_apply"` are two checks rather than one block written
	// twice. The structure walk has already refused two checks with one label.
	// A labeled diff block is addressed by its dialect, so `diff "clickhouse"`
	// and `diff "ch"` are one block written twice, which the structure walk
	// cannot see.
	key := block.Type
	switch {
	case block.Type == "check" || block.Type == "hook":
		key += "\x00" + strings.Join(block.Labels, "\x00")
	case block.Type == "diff" && len(block.Labels) == 1:
		key += "\x00" + platform.NormalizeDialect(block.Labels[0])
	}
	if _, ok := seen[key]; ok {
		if block.Type == "diff" && len(block.Labels) == 1 {
			return duplicateLabeledBlock(block)
		}
		return unsupportedBlock(block)
	}
	seen[key] = struct{}{}
	return nil
}

func (p atlasParser) parseEnvBlock(block *hclsyntax.Block, seen map[string]struct{}, cfg *Config) error {
	if err := recordEnvBlock(block, seen); err != nil {
		return err
	}
	switch block.Type {
	case "data":
		return p.parseDataPolicy(block, cfg)
	case "hook":
		return p.transactionHook(block, cfg)
	case "test", "script", "security":
		if p.ignoreTests {
			return p.tolerateUnknownBlock("env", block)
		}
		switch block.Type {
		case "test":
			return p.parseTests(block, cfg)
		case "security":
			return p.parseSecurity(block, cfg)
		}
		return p.parseScript(block, cfg)
	case "check":
		return p.parseCheck(block, cfg)
	case "diff":
		// What the env writes, rather than what it sets: an empty skip block
		// replaces the top-level one too ([DiffConfig.replacedBy]).
		cfg.presence.mark(fieldDiffBlock)
		if slices.ContainsFunc(block.Body.Blocks, func(child *hclsyntax.Block) bool { return child.Type == "skip" }) {
			cfg.presence.mark(fieldDiffSkip)
		}
		if len(block.Labels) > 0 {
			return p.parseDialectDiff(block, cfg, envDiffBlock)
		}
		return p.parseDiff(block, cfg)
	case "format":
		return p.parseFormat(block, cfg)
	case "lint":
		return p.parseLint(block, cfg)
	case "migration":
		return p.parseMigration(block, cfg)
	case "schema":
		return p.parseSchema(block, cfg)
	default:
		return p.tolerateUnknownBlock("env", block)
	}
}

func (p atlasParser) parseSchema(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for attrName, attr := range attributesInSourceOrder(block.Body.Attributes) {
		switch attrName {
		case "src":
			if err := p.parseSchemaSources(attr, cfg); err != nil {
				return err
			}
		default:
			if err := p.tolerateUnknownAttr("env.schema", attrName, attr); err != nil {
				return err
			}
		}
	}
	seen := make(map[string]struct{})
	for _, nested := range block.Body.Blocks {
		switch nested.Type {
		case "mode":
			if err := p.parseSchemaModeBlock(nested, cfg, seen); err != nil {
				return err
			}
		case "repo":
			if _, duplicate := seen[nested.Type]; duplicate {
				return unsupportedBlock(nested)
			}
			seen[nested.Type] = struct{}{}
			if err := p.parseSchemaRepo(nested, cfg); err != nil {
				return err
			}
		default:
			// Same in-loop rule as the attribute switches: returning here
			// would end the loop and skip every later block.
			if err := p.tolerateUnknownBlock("env.schema", nested); err != nil {
				return err
			}
		}
	}
	return nil
}

// parseSchemaModeBlock decodes one mode block under env.schema: the unlabeled
// block, which applies to every engine, or a `mode "<engine>"` block. The
// unlabeled block and one block for each engine may sit side by side, as the
// pinned community binary accepts them; the same block twice is refused, and
// seen records the blocks already read.
func (p atlasParser) parseSchemaModeBlock(block *hclsyntax.Block, cfg *Config, seen map[string]struct{}) error {
	key := block.Type + "\x00" + strings.Join(block.Labels, "\x00")
	if _, duplicate := seen[key]; duplicate {
		return unsupportedBlock(block)
	}
	seen[key] = struct{}{}
	if len(block.Labels) > 0 {
		return p.parseEngineSchemaMode(block, cfg)
	}
	return p.parseSchemaMode(block, cfg)
}

// parseSchemaRepo decodes env.schema.repo. `name` is a string; see
// SchemaRepoConfig for what the pinned community binary was measured to do
// with it: type-check it, and nothing else. `url` and `backup` name the
// storage the env's `atlas://` desired state is read from, as they do in
// env.migration.repo.
func (p atlasParser) parseSchemaRepo(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	var storage RepoStorage
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		switch {
		case attrName == "name":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return err
			}
			cfg.Schema.Repo.Name = value
			cfg.presence.mark(fieldSchemaRepoName)
		case (attrName == "url" || attrName == "backup") && !p.ignoreRepoStorage:
			if err := p.parseRepoStorageAttr(attrName, attr, &storage); err != nil {
				return err
			}
		default:
			if err := p.tolerateUnknownAttr("env.schema.repo", attrName, attr); err != nil {
				return err
			}
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	if err := atlasregistry.ValidateStorage(storage.storage()); err != nil {
		return fmt.Errorf("atlas.hcl env.schema.repo at %s:%d: %w",
			block.TypeRange.Filename, block.TypeRange.Start.Line, err)
	}
	if storage.URL != "" || len(storage.Backups) > 0 {
		cfg.Schema.Repo.Storage = &storage
	}
	return nil
}

func (p atlasParser) parseSchemaMode(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for attrName, attr := range attributesInSourceOrder(block.Body.Attributes) {
		switch attrName {
		case "funcs", "objects", "permissions", "roles", "schemas", "sensitive", "tables", "triggers", "types", "views":
		default:
			if err := p.tolerateUnknownAttr("env.schema.mode", attrName, attr); err != nil {
				return err
			}
			continue
		}
		value, err := p.schemaModeAttr(attrName, attr)
		if err != nil {
			return err
		}
		switch attrName {
		case "funcs":
			cfg.Schema.Mode.Funcs = value
		case "objects":
			cfg.Schema.Mode.Objects = value
		case "permissions":
			cfg.Schema.Mode.Permissions = value
		case "roles":
			cfg.Schema.Mode.Roles = value
		case "schemas":
			cfg.Schema.Mode.Schemas = value
		case "tables":
			cfg.Schema.Mode.Tables = value
		case "triggers":
			cfg.Schema.Mode.Triggers = value
		case "types":
			cfg.Schema.Mode.Types = value
		case "views":
			cfg.Schema.Mode.Views = value
		case "sensitive":
			if value.Value {
				if err := p.tolerateUnknownAttr("env.schema.mode", attrName, attr); err != nil {
					return err
				}
			}
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}

// sharedModeAttributes are the attributes of the unlabeled mode block that Ptah
// carries out, which an engine's block names too.
var sharedModeAttributes = []string{"funcs", "objects", "permissions", "roles", "schemas", "tables", "triggers", "types", "views"}

// engineModeAttributes are the attribute names
// [atlasParser.parseEngineSchemaMode] decides about itself, for one engine or
// another: the ones every engine's descriptor lists, the shared ones, and
// sensitive. The structure check leaves them to it, so a name it carries out
// is not reported as ignored, and one it ignores is reported once.
func engineModeAttributes() []string {
	names := slices.Concat(sharedModeAttributes, []string{"sensitive"})
	for _, dialect := range platform.Dialects().Dialects() {
		for _, exclusion := range dialect.Atlas.ModeExclusions {
			if !slices.Contains(names, exclusion.Attribute) {
				names = append(names, exclusion.Attribute)
			}
		}
	}
	return names
}

// parseEngineSchemaMode decodes a labeled `mode "<engine>"` block under
// env.schema. The pinned community binary accepts such a block for any label
// and attribute and acts on none of it, measured on v1.3.0 with
// `mode "clickhouse" { policies = false }`, `policies = "nope"` and an unknown
// attribute, each exit 0 on `schema inspect` against SQLite; it refuses every
// clickhouse:// URL as an unknown driver.
//
// Ptah carries out the attributes the engine's descriptor lists in
// Atlas.ModeExclusions: a false value adds the selector the descriptor gives
// to every exclusion the env's commands resolve, so `mode "clickhouse" {
// policies = false }` leaves the ClickHouse row policies out before
// system.row_policies is read. A true value asks for what Ptah does by
// default. The block applies to its engine alone, so the selector names that
// engine's objects and nothing on another target the project reaches.
//
// An attribute the unlabeled block carries out, such as `tables`, is refused
// when false: Ptah cannot leave tables out on one engine alone, and dropping
// the setting would manage what the author asked to leave alone. Its true
// value, and every other attribute, is tolerated and reported as ignored, as
// an unknown name in the unlabeled block is. The report names the kinds of
// objects the block turns on that Ptah does not manage on the engine, which are
// the names the descriptor lists neither in Atlas.ModeExclusions nor in
// Atlas.ModeManaged. A label that names no engine Ptah knows is refused.
func (p atlasParser) parseEngineSchemaMode(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) != 1 {
		return unsupportedBlock(block)
	}
	dialect := platform.NormalizeDialect(block.Labels[0])
	described, found := platform.Lookup(dialect)
	if !found {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		if slices.ContainsFunc(described.Atlas.ModeExclusions, func(exclusion descriptor.ModeExclusion) bool {
			return exclusion.Attribute == attrName
		}) {
			value, err := p.configBoolAttr(attrName, attr)
			if err != nil {
				return err
			}
			cfg.Schema.Mode.Engines = append(cfg.Schema.Mode.Engines, EngineModeSetting{Dialect: dialect, Attribute: attrName, Value: value})
			continue
		}
		if attrName == "sensitive" {
			// The same enum as in the unlabeled block, read the same way:
			// DENY is what Ptah does, and ALLOW is reported as ignored.
			value, err := p.schemaModeAttr(attrName, attr)
			if err != nil {
				return err
			}
			if !value.Value {
				continue
			}
		}
		if slices.Contains(sharedModeAttributes, attrName) {
			value, err := p.configBoolAttr(attrName, attr)
			if err != nil {
				return err
			}
			if !value.Value {
				return fmt.Errorf("%w: Ptah cannot leave %s out of %s alone; set it in the unlabeled mode block, "+
					"which applies to every engine, or exclude them with a selector", unsupportedAttr(attrName, attr), attrName, dialect)
			}
		}
		if err := p.tolerateUnknownAttr("env.schema.mode", attrName, attr); err != nil {
			return err
		}
		if !slices.Contains(engineModeAttributes(), attrName) && !slices.Contains(described.Atlas.ModeManaged, attrName) {
			p.noteUnmanagedObjects(attr.NameRange)
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}

// noteUnmanagedObjects marks the construct recorded at rng as one that asks for
// objects Ptah does not manage, where its value is true.
func (p atlasParser) noteUnmanagedObjects(rng hcl.Range) {
	if p.ignored == nil {
		return
	}
	for i, construct := range *p.ignored {
		if (*p.ignoredAt)[i] == rng.Start && construct.Filename == rng.Filename {
			(*p.ignored)[i].UnmanagedObjects = construct.Value == "true"
		}
	}
}

// parseEnvInclude reads `env.include`, the default of --include. The pinned
// community binary decodes it into a list of strings, as it does `exclude`, and
// takes a set of strings too. A null or empty list selects everything, so it is
// reported as having no effect.
func (p atlasParser) parseEnvInclude(attr *hclsyntax.Attribute, cfg *Config) error {
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return p.evaluationFailed("include", attr, diags)
	}
	if !value.IsNull() && !atlasStringListValue(value) {
		return wrongValueType("include", attr, "a list of strings")
	}
	if value.IsNull() || value.LengthInt() == 0 {
		p.noteIgnored("attribute", "include", ignoredConstructPath("env", "include"), attr.NameRange, value)
		return nil
	}
	values := make([]string, 0, value.LengthInt())
	for it := value.ElementIterator(); it.Next(); {
		_, item := it.Element()
		values = append(values, item.AsString())
	}
	cfg.Include = values
	cfg.presence.mark(fieldInclude)
	return nil
}

func (p atlasParser) parseEnvAttr(attrName string, attr *hclsyntax.Attribute, cfg *Config) error {
	switch attrName {
	case "for_each", "name":
		// Meta attributes are evaluated before the instance body.
		return nil
	case "url":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.DatabaseURL = value
		cfg.presence.mark(fieldDatabaseURL)
	case "dev":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.DevURL = value
		cfg.presence.mark(fieldDevURL)
	case "exporter":
		// The env names which exporter `--export` uses. The template itself
		// lives in a top-level `exporter` block, because an output format is
		// not a property of a database (stokaro/ptah#1620).
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.ExporterName = value
	case "src":
		return p.parseSchemaSources(attr, cfg)
	case "exclude":
		values, err := p.stringListAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.Exclude = values
		cfg.presence.mark(fieldExclude)
	case "include":
		return p.parseEnvInclude(attr, cfg)
	case "schemas":
		// The type check runs before the opt-out is consulted, and returns
		// before it: the pinned binary refuses `schemas = "one"` with
		// `field is of type slice but attr "schemas" is type: string`, and a
		// Ptah environment variable may not reopen an exit-0 where the binary
		// exits 1. See [IgnoreEnvSchemasEnvVar].
		values, err := p.stringListAttr(attrName, attr)
		if err != nil {
			return err
		}
		if p.ignoreEnvSchemas {
			p.noteIgnored("attribute", attrName, ignoredConstructPath("env", attrName), attr.NameRange, cty.NilVal)
			return nil
		}
		// An empty list is not a selection. Measured on the pinned binary:
		// `schemas = []` describes the same three schemas an absent attribute
		// describes, so the presence mark must not turn it into a restriction
		// naming nothing.
		cfg.Schemas = values
		cfg.presence.mark(fieldSchemas)
	default:
		return p.parseEnvSchemaVariable(attrName, attr, cfg)
	}
	return nil
}

func (p atlasParser) parseEnvSchemaVariable(name string, attr *hclsyntax.Attribute, cfg *Config) error {
	if !atlasEnvSchemaVariable(name) {
		return p.tolerateUnknownAttr("env", name, attr)
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return p.evaluationFailed(name, attr, diags)
	}
	if cfg.schemaVariables == nil {
		cfg.schemaVariables = make(map[string]cty.Value)
	}
	cfg.schemaVariables[name] = value
	return nil
}

func atlasEnvSchemaVariable(name string) bool {
	return name != "project" && !slices.Contains(atlasStructAttributes["env"], name)
}

func (p atlasParser) parseMigration(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	migration := cfg.Migration

	// The blocks first: `dir` resolves an atlas:// reference against the
	// storage the repo block declares.
	if err := p.parseMigrationBlocks(block, &migration); err != nil {
		return err
	}
	for attrName, attr := range attributesInSourceOrder(block.Body.Attributes) {
		if err := p.parseMigrationAttr(attrName, attr, &migration, cfg); err != nil {
			return err
		}
	}
	// A migration block implies the Atlas layouts. Neither is a value the file
	// wrote, so each is recorded as a default, which a value ptah.yaml writes
	// replaces; see [Merge]. revision_format has no atlas.hcl spelling at all.
	if !cfg.presence.has(fieldMigrationFormat) && migration.Format == "" {
		migration.Format = "atlas"
		cfg.presence.mark(fieldDefaultMigrationFormat)
	}
	if !cfg.presence.has(fieldMigrationRevisionFormat) && migration.RevisionFormat == "" {
		migration.RevisionFormat = "atlas"
		cfg.presence.mark(fieldDefaultMigrationRevisionFormat)
	}
	cfg.Migration = migration
	return nil
}

// parseMigrationAttr decodes one attribute of an env.migration block into
// migration, marking its presence on cfg. It is split out of
// [atlasParser.parseMigration] so the block's own bookkeeping -- the format
// defaults, the nested blocks -- stays readable next to a switch that grows a
// case every time a documented Atlas name is implemented.
func (p atlasParser) parseMigrationAttr(
	attrName string,
	attr *hclsyntax.Attribute,
	migration *MigrationConfig,
	cfg *Config,
) error {
	switch attrName {
	case "dir":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		resolved, err := p.migrationDirValue(value, migration.Repo.storage())
		if err != nil {
			return err
		}
		migration.Dir, migration.DirReference = resolved, value
		cfg.presence.mark(fieldMigrationDir)
	case "format":
		value, err := p.scopedEnumOrStringAttr(
			attrName,
			attr,
			"atlas",
			"golang-migrate",
			"goose",
			"flyway",
			"liquibase",
			"dbmate",
		)
		if err != nil {
			return err
		}
		migration.Format = value
		cfg.presence.mark(fieldMigrationFormat)
	case "baseline":
		value, decoded, err := p.nullableStringAttr(attrName, attr)
		if err != nil {
			return err
		}
		if decoded {
			migration.Baseline = value
			cfg.presence.mark(fieldMigrationBaseline)
		}
	case "to_version", "exclude":
		return p.parseMigrationSelectionAttr(attrName, attr, migration, cfg)
	case "revisions_schema":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		migration.RevisionsSchema = value
		cfg.presence.mark(fieldMigrationRevisionsSchema)
	case "exec_order":
		value, err := p.scopedEnumOrStringAttr(attrName, attr, "LINEAR", "LINEAR_SKIP", "NON_LINEAR")
		if err != nil {
			return err
		}
		migration.ExecOrder = strings.ReplaceAll(strings.ToLower(value), "_", "-")
		cfg.presence.mark(fieldMigrationExecOrder)
	case "tx_mode":
		// The community binary declares no enum for this attribute and refuses
		// a bare word as an unknown variable.
		read := p.stringAttr
		if !p.rejectBareTxMode {
			read = func(name string, attr *hclsyntax.Attribute) (string, error) {
				return p.bareWordOrStringAttr(name, attr, "none", "file", "all")
			}
		}
		value, err := read(attrName, attr)
		if err != nil {
			return err
		}
		migration.TxMode = value
		cfg.presence.mark(fieldMigrationTxMode)
	default:
		return p.parseMigrationLockAttr(attrName, attr, migration, cfg)
	}
	return nil
}

func (p atlasParser) parseMigrationLockAttr(attrName string, attr *hclsyntax.Attribute, migration *MigrationConfig, cfg *Config) error {
	switch attrName {
	case "lock_name":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		migration.AtlasLockName = Value[string]{Value: value, Present: true}
	case "skip_lock":
		value, err := p.configBoolAttr(attrName, attr)
		if err != nil {
			return err
		}
		migration.SkipLock = value
	case "lock_timeout":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		migration.LockTimeout = value
		cfg.presence.mark(fieldMigrationLockTimeout)
	default:
		return p.tolerateUnknownAttr("env.migration", attrName, attr)
	}
	return nil
}

// parseMigrationSelectionAttr handles the versioned extensions that narrow a
// migration's target version or the schema objects it compares.
func (p atlasParser) parseMigrationSelectionAttr(attrName string, attr *hclsyntax.Attribute, migration *MigrationConfig, cfg *Config) error {
	if p.ignoreVersionedExtensions {
		return p.tolerateUnknownAttr("env.migration", attrName, attr)
	}
	if attrName == "exclude" {
		values, err := p.nullableMigrationExclude(attr)
		if err != nil {
			return err
		}
		cfg.MigrationExclude = values
		cfg.presence.mark(fieldMigrationExclude)
		return nil
	}
	value, err := p.stringAttr(attrName, attr)
	if err != nil {
		return err
	}
	if strings.TrimSpace(value) == "" {
		return p.invalidValue(attrName, attr, fmt.Errorf("a migration target version must not be empty"))
	}
	migration.ToVersion = value
	cfg.presence.mark(fieldMigrationToVersion)
	return nil
}

func (p atlasParser) nullableMigrationExclude(attr *hclsyntax.Attribute) ([]string, error) {
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed("exclude", attr, diags)
	}
	if value.IsNull() {
		return nil, nil
	}
	if !atlasStringListValue(value) {
		return nil, wrongValueType("exclude", attr, "a list of strings")
	}
	values := make([]string, 0, value.LengthInt())
	for iterator := value.ElementIterator(); iterator.Next(); {
		_, member := iterator.Element()
		values = append(values, member.AsString())
	}
	return values, nil
}

// parseMigrationBlocks handles the nested blocks of env.migration. The pinned
// community binary v1.3.0 accepts every one of them -- see the `migration`
// entry in [atlasEnvBodyStructure] for the measurement -- so the whole set is
// tolerated and only `repo` is decoded, rather than the block being refused
// wholesale.
func (p atlasParser) parseMigrationBlocks(block *hclsyntax.Block, migration *MigrationConfig) error {
	seen := make(map[string]struct{})
	for _, nested := range block.Body.Blocks {
		if nested.Type != "repo" {
			// Not a `return` on the tolerated path: that would end the loop and
			// silently skip every later block.
			if err := p.tolerateUnknownBlock("env.migration", nested); err != nil {
				return err
			}
			continue
		}
		if _, duplicate := seen[nested.Type]; duplicate {
			return unsupportedBlock(nested)
		}
		seen[nested.Type] = struct{}{}
		if err := p.parseMigrationRepo(nested, migration); err != nil {
			return err
		}
	}
	return nil
}

// parseMigrationRepo decodes env.migration.repo.
//
// `url` and `backup` name the storage the env's `atlas://` migration
// directory is read from, and are decoded into migration.Repo. `name` is
// type-checked and recorded as carrying no effect: it names the repository a
// hosted push writes, and nothing here pushes from atlas.hcl.
//
// It mirrors [atlasParser.parseSchemaRepo] deliberately, down to refusing a
// nested block and a null `name`: the two blocks are the same construct in two
// scopes, and the pinned community binary treats them the same way.
func (p atlasParser) parseMigrationRepo(block *hclsyntax.Block, migration *MigrationConfig) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	var repo RepoStorage
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		if err := p.parseMigrationRepoAttr(attrName, attr, &repo); err != nil {
			return err
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	if err := atlasregistry.ValidateStorage(repo.storage()); err != nil {
		return fmt.Errorf("atlas.hcl env.migration.repo at %s:%d: %w",
			block.TypeRange.Filename, block.TypeRange.Start.Line, err)
	}
	if repo.URL != "" || len(repo.Backups) > 0 {
		migration.Repo = &repo
	}
	return nil
}

func (p atlasParser) parseMigrationRepoAttr(attrName string, attr *hclsyntax.Attribute, repo *RepoStorage) error {
	switch {
	case attrName == "name":
		if _, err := p.stringAttr(attrName, attr); err != nil {
			return err
		}
		p.noteIgnored("attribute", attrName, ignoredConstructPath("env.migration.repo", attrName), attr.NameRange, cty.NilVal)
	case (attrName == "url" || attrName == "backup") && !p.ignoreRepoStorage:
		return p.parseRepoStorageAttr(attrName, attr, repo)
	default:
		return p.tolerateUnknownAttr("env.migration.repo", attrName, attr)
	}
	return nil
}

// parseRepoStorageAttr decodes the `url` or `backup` attribute of a repo
// block, which mean the same in env.migration.repo and env.schema.repo.
func (p atlasParser) parseRepoStorageAttr(attrName string, attr *hclsyntax.Attribute, storage *RepoStorage) error {
	if attrName == "url" {
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		storage.URL = value
		return nil
	}
	values, err := p.stringListAttr(attrName, attr)
	if err != nil {
		return err
	}
	storage.Backups = values
	return nil
}

func (p atlasParser) parseLint(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		if err := p.parseLintAttr(attrName, attr, cfg); err != nil {
			return err
		}
	}
	if err := p.parseLintPolicyBlocks(block, cfg); err != nil {
		return err
	}
	// Apply check overrides last, regardless of analyzer declaration order.
	if err := p.selectedLintBlocks(block, cfg); err != nil {
		return err
	}
	if cfg.presence.has(fieldLintLatest) &&
		cfg.presence.has(fieldLintGitBase) &&
		cfg.Lint.GitBase != "" {
		return fmt.Errorf(
			"atlas.hcl lint.latest and lint.git.base are mutually exclusive at %s:%d",
			block.TypeRange.Filename,
			block.TypeRange.Start.Line,
		)
	}
	return nil
}

func (p atlasParser) parseLintAttr(attrName string, attr *hclsyntax.Attribute, cfg *Config) error {
	switch attrName {
	case "latest":
		value, err := p.intAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.Lint.Latest = &value
		cfg.presence.mark(fieldLintLatest)
	case "log":
		// Atlas's lint.log is a Go text/template that renders the migrate lint
		// output. It shares the format IR with format.migrate.lint, so the CLI
		// --format flag and env/global merge precedence apply uniformly (env
		// lint.log overrides the global one; an explicit --format overrides both).
		value, err := p.nonEmptyStringAttr(attrName, attr)
		if err != nil {
			return err
		}
		cfg.Format.Migrate.Lint = value
		cfg.presence.mark(fieldFormatMigrateLint)
	case "review":
		parser := p
		parser.ctx = p.ctx.NewChild()
		parser.ctx.Variables = map[string]cty.Value{
			"ERROR": cty.StringVal("ERROR"), "WARNING": cty.StringVal("WARNING"), "ALWAYS": cty.StringVal("ALWAYS"),
		}
		value, present, err := parser.nullableStringAttr(attrName, attr)
		if err != nil {
			return err
		}
		if !present {
			return nil
		}
		switch value {
		case "ERROR", "WARNING", "ALWAYS":
			cfg.Lint.Review = value
		default:
			return p.invalidValue(attrName, attr, fmt.Errorf("expected ERROR, WARNING, or ALWAYS"))
		}
		cfg.presence.mark(fieldLintReview)
	default:
		if err := p.tolerateUnknownAttr("lint", attrName, attr); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) parseLintPolicyBlocks(block *hclsyntax.Block, cfg *Config) error {
	seen := make(map[string]struct{})
	for _, nested := range block.Body.Blocks {
		if selectedLintPolicy(nested.Type) {
			continue
		}
		if nested.Type == "non_linear" && p.strictLint {
			if err := p.tolerateUnknownBlock("lint", nested); err != nil {
				return err
			}
			continue
		}
		if rules, ok := lintnames.AtlasAnalyzerRules(nested.Type); ok {
			cfg.presence.mark(fieldLintAnalyzers)
			if err := p.parseSingleLintBlock(nested, seen, func() error {
				return p.parseLintAnalyzer(nested, cfg, rules...)
			}); err != nil {
				return err
			}
			continue
		}
		switch nested.Type {
		case "git":
			if err := p.parseSingleLintBlock(nested, seen, func() error {
				return p.parseLintGit(nested, cfg)
			}); err != nil {
				return err
			}
		case "rule":
			if err := p.parseLintRuleOrTolerate(nested, cfg); err != nil {
				return err
			}
		case "naming":
			cfg.presence.mark(fieldLintAnalyzers)
			if err := p.parseSingleLintBlock(nested, seen, func() error {
				return p.parseLintNaming(nested, cfg)
			}); err != nil {
				return err
			}
		default:
			// Same in-loop rule as the attribute switches: returning here
			// would end the loop and skip every later block.
			if err := p.tolerateUnknownBlock("lint", nested); err != nil {
				return err
			}
		}
	}
	return nil
}

// parseLintRuleOrTolerate routes a `rule` block by its label count.
//
// One block name carries two meanings. Atlas spells a custom rule
// `rule "hcl" "name" { src = [...] }` and CE ignores it, so Ptah keeps ignoring
// it too; Ptah DECLARES one as `rule "CODE" { ... }` and runs it
// (stokaro/ptah#1706). Honoring the Atlas form would run a rule its author
// wrote for another tool.
//
// It is also the one lint block that may appear more than once: a project has
// as many rules as it has conventions.
func (p atlasParser) parseLintRuleOrTolerate(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) != 1 {
		return p.tolerateUnknownBlock("lint", block)
	}
	return p.parseLintRuleBlock(block, cfg)
}

// parseLintRuleBlock reads `lint { rule "CODE" { ... } }`.
//
// The block label is the rule code, which is what findings print and what
// `--disable` and a `nolint` directive select. The code form itself is
// validated where every other rule code is -- in migration/lint -- rather than
// here, so the two configuration surfaces cannot drift on what a code may be.
func (p atlasParser) parseLintRuleBlock(block *hclsyntax.Block, cfg *Config) error {
	// A duplicate code is refused by the structure walk before this runs, which
	// is where every other block-level shape check lives.
	code := block.Labels[0]
	rule := LintRuleConfig{}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		if block.Body.Attributes["match"] == nil {
			if err := lintnames.ValidateOverrideField(code, attrName); err != nil {
				return err
			}
		}
		if err := p.parseLintRuleAttr(code, attrName, block.Body.Attributes[attrName], &rule); err != nil {
			return err
		}
	}
	setLintRuleConfig(cfg, code, rule)
	return nil
}

func (p atlasParser) parseLintRuleAttr(
	code, attrName string, attr *hclsyntax.Attribute, rule *LintRuleConfig,
) error {
	switch attrName {
	case "match":
		// The expression is captured as SOURCE, not evaluated here. It is
		// a predicate over a statement that does not exist yet, so
		// evaluating it against the project file's scope would fail on
		// `statement` being undefined -- and succeeding would be worse,
		// since it would freeze one statement's answer for every file.
		expression, ok := expressionSource(p.source, attr.Expr.Range())
		if !ok {
			return fmt.Errorf("lint rule %q: could not read the `match` expression", code)
		}
		rule.Match = expression
	case "message":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		rule.Message = value
	case "title":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		rule.Title = value
	case "severity":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		rule.Severity = value
	case "dialects":
		value, err := p.stringListAttr(attrName, attr)
		if err != nil {
			return err
		}
		rule.Dialects = value
	case "applies_to_down":
		value, err := p.boolAttr(attrName, attr)
		if err != nil {
			return err
		}
		rule.AppliesToDown = value
	default:
		return p.tolerateUnknownAttr("lint.rule", attrName, attr)
	}
	return nil
}

// expressionSource returns the bytes an expression was written as.
//
// Ranges are byte offsets into the document, so this is exact rather than a
// re-rendering: the author's own spelling, spacing and quoting reach the
// compiler, and a diagnostic can quote what they typed.
func expressionSource(source []byte, rng hcl.Range) (string, bool) {
	if source == nil || rng.Start.Byte < 0 || rng.End.Byte > len(source) || rng.Start.Byte > rng.End.Byte {
		return "", false
	}
	return strings.TrimSpace(string(source[rng.Start.Byte:rng.End.Byte])), true
}

func (p atlasParser) parseSingleLintBlock(
	block *hclsyntax.Block,
	seen map[string]struct{},
	parse func() error,
) error {
	if _, ok := seen[block.Type]; ok {
		return unsupportedBlock(block)
	}
	seen[block.Type] = struct{}{}
	return parse()
}

func (p atlasParser) parseLintAnalyzer(block *hclsyntax.Block, cfg *Config, rules ...string) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		if err := p.parseLintAnalyzerAttr(block.Type, block.Body.Attributes[attrName], cfg, rules); err != nil {
			return err
		}
	}
	for _, child := range block.Body.Blocks {
		if !p.deferredLintOption(block.Type, child) {
			return unsupportedBlock(child)
		}
		if err := p.tolerateUnknownBlock("lint."+block.Type, child); err != nil {
			return err
		}
		cfg.Lint.UnsupportedAnalyzerOption = block.Type + "." + child.Type
	}
	return nil
}

func (p atlasParser) parseLintAnalyzerAttr(analyzer string, attr *hclsyntax.Attribute, cfg *Config, rules []string) error {
	switch attr.Name {
	case "error":
		value, err := p.boolAttr(attr.Name, attr)
		if err != nil {
			return err
		}
		severity := "warning"
		if value {
			severity = "error"
		}
		for _, rule := range rules {
			setLintRuleSeverity(cfg, rule, severity)
		}
		return nil
	case "force":
		if !p.strictLint {
			cfg.Lint.UnsupportedAnalyzerOption = analyzer + ".force"
		}
	case "on_edit":
		if analyzer == "non_linear" {
			return p.parseOnEdit(attr, cfg)
		}
	}
	return p.tolerateUnknownAttr("lint.analyzer", attr.Name, attr)
}

// deferredLintOption keeps the structural pass and the selected policy in agreement.
func (p atlasParser) deferredLintOption(analyzer string, child *hclsyntax.Block) bool {
	if p.strictLint {
		return false
	}
	if _, ok := lintnames.AtlasAnalyzerRules(analyzer); !ok {
		return false
	}
	return child.Type == "allow_table" || child.Type == "allow_column" || child.Body.Attributes["message"] != nil
}

// Sorted attributes put on_edit after the block-wide error setting.
func (p atlasParser) parseOnEdit(attr *hclsyntax.Attribute, cfg *Config) error {
	value, err := p.scopedEnumOrStringAttr("on_edit", attr, "WARN", "ERROR", "IGNORE")
	if err != nil {
		return err
	}
	const rule = "file-form/edited-migration"
	switch value {
	case "WARN":
		setLintRuleSeverity(cfg, rule, "warning")
	case "ERROR":
		setLintRuleSeverity(cfg, rule, "error")
	case "IGNORE":
		cfg.Lint.DisabledRules = append(cfg.Lint.DisabledRules, rule)
		cfg.presence.mark(fieldLintDisabledRules)
	default:
		return wrongValueType("on_edit", attr, "one of WARN, ERROR, IGNORE")
	}
	return nil
}

func setLintRuleSeverity(cfg *Config, code, severity string) {
	config := lintRuleConfig(cfg, code)
	config.Severity = severity
	setLintRuleConfig(cfg, code, config)
}

func lintRuleConfig(cfg *Config, code string) LintRuleConfig {
	if cfg.Lint.RuleConfigs == nil {
		return LintRuleConfig{}
	}
	return cfg.Lint.RuleConfigs[code]
}

func setLintRuleConfig(cfg *Config, code string, config LintRuleConfig) {
	if cfg.Lint.RuleConfigs == nil {
		cfg.Lint.RuleConfigs = make(map[string]LintRuleConfig)
	}
	cfg.Lint.RuleConfigs[code] = config
	cfg.presence.mark(fieldLintRuleConfigs)
	cfg.presence.mark(lintRuleSeverityField(code))
}

func (p atlasParser) parseLintGit(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		switch attrName {
		case "base":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return err
			}
			cfg.Lint.GitBase = value
			cfg.presence.mark(fieldLintGitBase)
		case "dir":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return err
			}
			cfg.Lint.GitDir = value
			cfg.presence.mark(fieldLintGitDir)
		default:
			if err := p.tolerateUnknownAttr("lint.git", attrName, attr); err != nil {
				return err
			}
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}

// parseLintNaming reads `lint { naming { ... } }`: the Atlas naming
// analyzer's block, with `match`, `message` and `error` at the top and one
// optional block per kind of name, each carrying its own `match` and
// `message`. The block is the project-file spelling of the `naming` section
// of .ptah-lint.yaml, so it reaches the same six rules (stokaro/ptah#2942).
func (p atlasParser) parseLintNaming(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	naming := &LintNamingConfig{}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		switch attrName {
		case "match":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return err
			}
			naming.Match = value
		case "message":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return err
			}
			naming.Message = value
		case "error":
			value, err := p.boolAttr(attrName, attr)
			if err != nil {
				return err
			}
			naming.Error = value
		default:
			if err := p.tolerateUnknownAttr("lint.naming", attrName, attr); err != nil {
				return err
			}
		}
	}
	seen := make(map[string]struct{})
	for _, nested := range block.Body.Blocks {
		target, ok := namingPatternTarget(naming, nested.Type)
		if !ok {
			if err := p.tolerateUnknownBlock("lint.naming", nested); err != nil {
				return err
			}
			continue
		}
		if _, dup := seen[nested.Type]; dup || len(nested.Labels) > 0 {
			return unsupportedBlock(nested)
		}
		seen[nested.Type] = struct{}{}
		pattern, err := p.parseLintNamingPattern(nested)
		if err != nil {
			return err
		}
		*target = pattern
	}
	cfg.Lint.Naming = naming
	cfg.presence.mark(fieldLintNaming)
	return nil
}

// namingPatternTarget maps a block name to the kind it configures.
func namingPatternTarget(naming *LintNamingConfig, blockType string) (**LintNamingPattern, bool) {
	switch blockType {
	case "schema":
		return &naming.Schema, true
	case "table":
		return &naming.Table, true
	case "column":
		return &naming.Column, true
	case "index":
		return &naming.Index, true
	case "foreign_key":
		return &naming.ForeignKey, true
	case "check":
		return &naming.Check, true
	}
	return nil, false
}

func (p atlasParser) parseLintNamingPattern(block *hclsyntax.Block) (*LintNamingPattern, error) {
	pattern := &LintNamingPattern{}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		switch attrName {
		case "match":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return nil, err
			}
			pattern.Match = value
		case "message":
			value, err := p.stringAttr(attrName, attr)
			if err != nil {
				return nil, err
			}
			pattern.Message = value
		default:
			if err := p.tolerateUnknownAttr("lint.naming."+block.Type, attrName, attr); err != nil {
				return nil, err
			}
		}
	}
	if len(block.Body.Blocks) > 0 {
		return nil, unsupportedBlock(block.Body.Blocks[0])
	}
	return pattern, nil
}

// atlasNestedParser parses one known child of a container block.
type atlasNestedParser func(*hclsyntax.Block, *Config) error

// parseContainerBlock parses an unlabeled block that carries no attributes of
// its own and a fixed set of nested blocks, each allowed once.
//
// Attributes are all unknown by definition and go to the tolerance path;
// unknown nested blocks do too. Neither `return`s from inside the loop on the
// tolerated path -- that would end the loop and silently skip every later
// name, which map iteration order would make intermittent.
func (p atlasParser) parseContainerBlock(
	scope string,
	block *hclsyntax.Block,
	cfg *Config,
	nested map[string]atlasNestedParser,
) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		if err := p.tolerateUnknownAttr(scope, name, block.Body.Attributes[name]); err != nil {
			return err
		}
	}
	seen := make(map[string]struct{})
	for _, child := range block.Body.Blocks {
		parse, known := nested[child.Type]
		if !known {
			if err := p.tolerateUnknownBlock(scope, child); err != nil {
				return err
			}
			continue
		}
		if _, duplicate := seen[child.Type]; duplicate {
			return unsupportedBlock(child)
		}
		seen[child.Type] = struct{}{}
		if err := parse(child, cfg); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) parseFormat(block *hclsyntax.Block, cfg *Config) error {
	return p.parseContainerBlock("format", block, cfg, map[string]atlasNestedParser{
		"migrate": p.parseMigrateFormat,
		"schema":  p.parseSchemaFormat,
	})
}

func (p atlasParser) parseMigrateFormat(block *hclsyntax.Block, cfg *Config) error {
	return p.parseFormatAttributes(block, "format.migrate", &cfg.presence, map[string]atlasFormatField{
		"apply":  {destination: &cfg.Format.Migrate.Apply, presence: fieldFormatMigrateApply},
		"diff":   {destination: &cfg.Format.Migrate.Diff, presence: fieldFormatMigrateDiff},
		"lint":   {destination: &cfg.Format.Migrate.Lint, presence: fieldFormatMigrateLint},
		"down":   {destination: &cfg.Format.Migrate.Down, presence: fieldFormatMigrateDown},
		"drift":  {destination: &cfg.Format.Migrate.Drift, presence: fieldFormatMigrateDrift},
		"status": {destination: &cfg.Format.Migrate.Status, presence: fieldFormatMigrateStatus},
	})
}

func (p atlasParser) parseSchemaFormat(block *hclsyntax.Block, cfg *Config) error {
	return p.parseFormatAttributes(block, "format.schema", &cfg.presence, map[string]atlasFormatField{
		"apply":   {destination: &cfg.Format.Schema.Apply, presence: fieldFormatSchemaApply},
		"clean":   {destination: &cfg.Format.Schema.Clean, presence: fieldFormatSchemaClean},
		"diff":    {destination: &cfg.Format.Schema.Diff, presence: fieldFormatSchemaDiff},
		"inspect": {destination: &cfg.Format.Schema.Inspect, presence: fieldFormatSchemaInspect},
	})
}

type atlasFormatField struct {
	destination *string
	presence    configField
}

// parseFormatAttributes decodes the templates the command supports.
// Other names follow the tolerance policy for unknown Atlas settings.
func (p atlasParser) parseFormatAttributes(
	block *hclsyntax.Block,
	scope string,
	presence *configPresence,
	fields map[string]atlasFormatField,
) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		field, ok := fields[attrName]
		if !ok {
			// Not a `return` on the tolerated path: that would end the loop and
			// silently skip every later name, which map iteration order would
			// make intermittent.
			if err := p.tolerateUnknownAttr(scope, attrName, attr); err != nil {
				return err
			}
			continue
		}
		value, err := p.nonEmptyStringAttr(attrName, attr)
		if err != nil {
			return err
		}
		*field.destination = value
		presence.mark(field.presence)
	}
	for _, nested := range block.Body.Blocks {
		if err := p.tolerateUnknownBlock(scope, nested); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) parseDiff(block *hclsyntax.Block, cfg *Config) error {
	return p.parseContainerBlock("diff", block, cfg, p.diffPolicyBlocks())
}

// diffPolicyBlocks returns the parsers of the policy blocks a diff block
// holds. [atlasParser.parseDialectDiff] reads the same names in a labeled
// block, so the two must read one list: a name added here and not read there
// would be reported as having no effect in the labeled spelling, where the
// community binary applies it.
func (p atlasParser) diffPolicyBlocks() map[string]atlasNestedParser {
	policies := map[string]atlasNestedParser{
		"skip":             p.parseDiffSkip,
		"concurrent_index": p.parseDiffConcurrentIndex,
	}
	for name := range statementDiffFields(&DiffConfig{}) {
		policies[name] = p.parseStatementDiff
	}
	return policies
}

// parseDialectDiffs reads every top-level diff block that carries a label.
// Two of them for one dialect are refused, its aliases included, because
// nothing says which of the two holds.
func (p atlasParser) parseDialectDiffs(blocks []*hclsyntax.Block, cfg *Config) error {
	seen := make(map[string]struct{}, len(blocks))
	for _, block := range blocks {
		if len(block.Labels) == 1 {
			dialect := platform.NormalizeDialect(block.Labels[0])
			if _, duplicate := seen[dialect]; duplicate {
				return duplicateLabeledBlock(block)
			}
			seen[dialect] = struct{}{}
		}
		if err := p.parseDialectDiff(block, cfg, topLevelDiffBlock); err != nil {
			return err
		}
	}
	return nil
}

// diffBlockLevel says where a project file writes a labeled diff block: an
// env is nearer the run than the top level.
type diffBlockLevel int

const (
	topLevelDiffBlock diffBlockLevel = iota
	envDiffBlock
)

// parseDialectDiff reads a `diff "<dialect>" { ... }` block, at the top level
// or in an env, for the dialect its label names: allow_recreate, whether a
// plan for that dialect creates a table again, and keeps its rows, where the
// engine has no ALTER TABLE for the change. The dialect policy also sets
// skips, concurrent index requests and statement clauses. An
// env's block merges over the top-level one for its dialect.
//
// Atlas Community Edition plans no table rebuild, so a strict policy reads the
// block as ignored. The default refuses a label that names no dialect, and
// allow_recreate for a dialect Ptah plans no rebuild for, rather than accept a
// request it cannot meet.
//
// The community binary reads a labeled diff block as an unlabeled one, its
// label ignored, and keeps the first diff block it meets. Measured on v1.3.0
// and v1.4.0: `diff "postgres" { skip { drop_table = true } }` leaves out the
// DROP TABLE of a SQLite plan, at the top level and in an env, and so does the
// label "foo"; and of a labeled block and an unlabeled one, the one written
// first is applied and the other dropped, in either order. Ptah applies both,
// and refuses a plan for another dialect that a policy block's label would
// change ([ptah.run/internal/atlasschema.DiffPolicy.ReviewOtherDialects]),
// rather than plan the drop the user asked to leave out. Unknown attributes and blocks
// follow the compatibility policy for ignored settings.
func (p atlasParser) parseDialectDiff(block *hclsyntax.Block, cfg *Config, level diffBlockLevel) error {
	if len(block.Labels) != 1 {
		return unsupportedBlock(block)
	}
	if p.ignoreDialectDiffBlocks {
		if err := p.evaluateIgnoredBody("diff", block.Body); err != nil {
			return err
		}
		p.noteIgnored("block", block.Type, block.Type, block.TypeRange, cty.NilVal)
		return nil
	}
	dialect := platform.NormalizeDialect(block.Labels[0])
	described, found := platform.Lookup(dialect)
	if !found {
		return unsupportedBlock(block)
	}
	if err := p.parseDialectDiffAttributes(block, cfg, &described); err != nil {
		return err
	}
	var read Config
	var blocks []string
	policy := p.diffPolicyBlocks()
	for _, child := range block.Body.Blocks {
		if child.Type == "cluster" {
			if !described.Atlas.HCL.MergeTreeStorage {
				return fmt.Errorf("%w: %s does not distribute DDL with ON CLUSTER", unsupportedBlock(child), dialect)
			}
			cluster, err := p.parseDiffCluster(child)
			if err != nil {
				return err
			}
			cfg.Diff.MergeTree.Cluster = cluster
			continue
		}
		parse, known := policy[child.Type]
		if !known {
			if err := p.tolerateUnknownBlock("diff", child); err != nil {
				return err
			}
			continue
		}
		if slices.Contains(blocks, child.Type) {
			return unsupportedBlock(child)
		}
		blocks = append(blocks, child.Type)
		if err := parse(child, &read); err != nil {
			return err
		}
	}
	if len(blocks) == 0 {
		return nil
	}
	slices.Sort(blocks)
	if cfg.Diff.Dialects == nil {
		cfg.Diff.Dialects = make(map[string]DialectDiffConfig)
	}
	values := DialectDiffValues{Skip: read.Diff.Skip, ConcurrentIndex: read.Diff.ConcurrentIndex, Postgres: read.Diff.Postgres, Guards: read.Diff.Guards}
	labeled := DialectDiffConfig{TopLevel: values, Blocks: blocks}
	if level == envDiffBlock {
		labeled = DialectDiffConfig{Env: values, Blocks: blocks}
	}
	cfg.Diff.Dialects[dialect] = labeled
	return nil
}

func (p atlasParser) parseDiffSkip(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		if !slices.Contains(atlasDiffSkipAttributes, attrName) {
			if err := p.tolerateUnknownAttr("diff.skip", attrName, attr); err != nil {
				return err
			}
			continue
		}
		value, err := p.diffSkipValue(attrName, attr)
		if err != nil {
			return err
		}
		switch attrName {
		case "drop_table":
			cfg.Diff.Skip.DropTable = value
		case "drop_schema":
			cfg.Diff.Skip.DropSchema = value
		case "drop_column":
			cfg.Diff.Skip.DropColumn = value
		case "drop_index":
			cfg.Diff.Skip.DropIndex = value
		default:
			cfg.Diff.Skip.guarded[slices.Index(atlasGuardedSkipAttributes[:], attrName)] = value
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}

func (p atlasParser) diffSkipValue(name string, attr *hclsyntax.Attribute) (ConfigBool, error) {
	if !slices.Contains(atlasGuardedSkipAttributes[:], name) {
		return p.configBoolAttr(name, attr)
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return ConfigBool{}, p.evaluationFailed(name, attr, diags)
	}
	if value.IsNull() {
		return ConfigBool{}, nil
	}
	if value.Type() != cty.Bool {
		return ConfigBool{}, wrongValueType(name, attr, "a bool")
	}
	return ConfigBool{Set: true, Value: value.True()}, nil
}

func (p atlasParser) parseDiffConcurrentIndex(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, attrName := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[attrName]
		switch attrName {
		case "add", "create", "drop":
		default:
			if err := p.tolerateUnknownAttr("diff.concurrent_index", attrName, attr); err != nil {
				return err
			}
			continue
		}
		value, err := p.configBoolAttr(attrName, attr)
		if err != nil {
			return err
		}
		switch attrName {
		case "add", "create":
			value.Value = value.Value || cfg.Diff.ConcurrentIndex.Create.Value
			cfg.Diff.ConcurrentIndex.Create = value
		case "drop":
			cfg.Diff.ConcurrentIndex.Drop = value
		}
	}
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	return nil
}

func (p atlasParser) configureVariables(blocks []*hclsyntax.Block) error {
	vars := make(map[string]cty.Value)
	for _, block := range blocks {
		if len(block.Labels) != 1 {
			return unsupportedBlock(block)
		}
		name := block.Labels[0]
		if _, ok := vars[name]; ok {
			return fmt.Errorf("duplicate atlas.hcl variable %q at %s:%d", name, block.TypeRange.Filename, block.TypeRange.Start.Line)
		}
		variable, err := p.parseVariableBlock(block)
		if err != nil {
			return err
		}
		value, err := p.variableValue(variable)
		if err != nil {
			return err
		}
		if variable.sensitive {
			if p.sensitiveValues != nil {
				appendStringLeaves(p.sensitiveValues, value)
			}
			if p.sensitiveNames != nil {
				(*p.sensitiveNames)[name] = struct{}{}
			}
		}
		vars[name] = value
	}
	for name, value := range p.varOverride {
		if _, ok := vars[name]; !ok {
			vars[name] = value
		}
	}
	if len(vars) > 0 {
		p.ctx.Variables["var"] = cty.ObjectVal(vars)
	}
	return atlashcl.ValidateVariables(p.ctx, blocks, p.sensitiveVariableIn)
}

// atlasVariable is one parsed atlas.hcl variable block.
type atlasVariable struct {
	name       string
	typ        cty.Type // cty.NilType when the block declares no type
	sensitive  bool
	defValue   cty.Value
	hasDefault bool
}

// typed reports whether the variable block declared a type constraint.
func (v atlasVariable) typed() bool {
	return v.typ != cty.NilType
}

// atlasSupportedVariableTypes names the variable type constraints Ptah
// implements, for error messages. Anything else fails loudly so a config never
// silently drops a constraint Atlas enforces.
const atlasSupportedVariableTypes = atlashcl.VariableTypes

func (p atlasParser) parseVariableBlock(block *hclsyntax.Block) (atlasVariable, error) {
	variable := atlasVariable{name: block.Labels[0]}
	for attrName, attr := range attributesInSourceOrder(block.Body.Attributes) {
		switch attrName {
		case "default", "description", "sensitive", "type":
		default:
			return atlasVariable{}, unsupportedAttr(attrName, attr)
		}
	}
	for _, nested := range block.Body.Blocks {
		if nested.Type != "validation" {
			return atlasVariable{}, unsupportedBlock(nested)
		}
	}
	if attr, ok := block.Body.Attributes["type"]; ok {
		typ, err := atlasVariableTypeAttr(variable.name, attr)
		if err != nil {
			return atlasVariable{}, err
		}
		variable.typ = typ
	}
	if attr, ok := block.Body.Attributes["sensitive"]; ok {
		sensitive, err := p.boolAttr("sensitive", attr)
		if err != nil {
			return atlasVariable{}, err
		}
		variable.sensitive = sensitive
	}
	attr, ok := block.Body.Attributes["default"]
	if !ok {
		return variable, nil
	}
	if _, overridden := p.varOverride[variable.name]; overridden {
		// An override replaces the default, so the default expression stays
		// unevaluated: a default that only resolves in another environment
		// (for example file() on a machine-specific path) must not fail an
		// invocation that supplies the value. variableValue checks the
		// override before hasDefault, so the unset default is never read.
		return variable, nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		if variable.sensitive {
			return atlasVariable{}, fmt.Errorf(
				"cannot evaluate atlas.hcl %q at %s:%d: the underlying diagnostic is withheld because it may "+
					"quote the value of the sensitive variable %q",
				attr.Name, attr.NameRange.Filename, attr.NameRange.Start.Line, variable.name)
		}
		return atlasVariable{}, p.evaluationFailed(attr.Name, attr, diags)
	}
	if variable.typed() {
		converted, err := convert.Convert(value, variable.typ)
		if err != nil {
			// The default value stays out of the message: for sensitive
			// variables it must not leak, and the file location already
			// pinpoints it for everyone else.
			return atlasVariable{}, fmt.Errorf(
				"atlas.hcl variable %q default does not match type %s at %s:%d",
				variable.name,
				atlasVariableTypeName(variable.typ),
				attr.NameRange.Filename,
				attr.NameRange.Start.Line,
			)
		}
		value = converted
	}
	variable.defValue = value
	variable.hasDefault = true
	return variable, nil
}

func (p atlasParser) variableValue(variable atlasVariable) (cty.Value, error) {
	if value, ok := p.varOverride[variable.name]; ok {
		return convertAtlasVariableOverride(variable, value)
	}
	if !variable.hasDefault {
		return cty.NilVal, fmt.Errorf("atlas.hcl variable %q requires a default or --var %s=value", variable.name, variable.name)
	}
	return variable.defValue, nil
}

// convertAtlasVariableOverride converts a --var override (a string, or a list
// of strings when the flag was repeated) to the variable's declared type.
// Overrides for untyped variables keep their raw shape.
func convertAtlasVariableOverride(variable atlasVariable, value cty.Value) (cty.Value, error) {
	if !variable.typed() {
		return value, nil
	}
	collection := variable.typ.IsListType() || variable.typ.IsSetType()
	if collection && value.Type().IsPrimitiveType() {
		value = cty.TupleVal([]cty.Value{value})
	}
	if value.Type().IsListType() && !collection && !variable.typ.IsTupleType() {
		return cty.NilVal, fmt.Errorf(
			"atlas.hcl variable %q expects %s, got %d --var values",
			variable.name,
			atlasVariableTypeName(variable.typ),
			value.LengthInt(),
		)
	}
	converted, err := convert.Convert(value, variable.typ)
	if err != nil {
		return cty.NilVal, fmt.Errorf(
			"atlas.hcl variable %q expects %s, got --var value %s",
			variable.name,
			atlasVariableTypeName(variable.typ),
			redactedAtlasVariableValue(variable, value),
		)
	}
	return converted, nil
}

// redactedAtlasVariableValue renders an override value for an error message.
// Sensitive variables never leak their raw value into error text.
func redactedAtlasVariableValue(variable atlasVariable, value cty.Value) string {
	if variable.sensitive {
		return "(sensitive value)"
	}
	if value.Type() != cty.String {
		return value.Type().FriendlyName()
	}
	return fmt.Sprintf("%q", value.AsString())
}

func atlasVariableTypeAttr(name string, attr *hclsyntax.Attribute) (cty.Type, error) {
	if typ, ok := atlashcl.VariableType(attr.Expr); ok {
		return typ, nil
	}
	return cty.NilType, fmt.Errorf(
		"atlas.hcl variable %q type at %s:%d is not supported: supported types are %s",
		name,
		attr.NameRange.Filename,
		attr.NameRange.Start.Line,
		atlasSupportedVariableTypes,
	)
}

func atlasVariableTypeName(typ cty.Type) string {
	switch {
	case typ == cty.String:
		return "string"
	case typ == cty.Number:
		return "number"
	case typ == cty.Bool:
		return "bool"
	case typ.IsListType():
		return "list(" + atlasVariableTypeName(typ.ElementType()) + ")"
	case typ.IsMapType():
		return "map(" + atlasVariableTypeName(typ.ElementType()) + ")"
	default:
		return typ.FriendlyName()
	}
}

// externalSchemaMarkerScheme prefixes the opaque data.external_schema.<name>.url
// value. It is a Ptah-internal marker, never a runnable location: the scheme is
// reserved (Classify and the schema-file loaders reject it), so a
// user-provided URL cannot collide with a declared data source.
const externalSchemaMarkerScheme = "ptah-external-schema://"

// externalSchemaMarkerName reports whether value is a data.external_schema
// marker URL and returns the declared data source name it references.
func externalSchemaMarkerName(value string) (string, bool) {
	return strings.CutPrefix(value, externalSchemaMarkerScheme)
}

// externalSchemaDataSource is one declared data.external_schema source. It
// mirrors ExternalSchemaConfig: program is an explicit argv list run without a
// shell, format is the stdout format, working_dir is the program's working
// directory, and env holds extra KEY=VALUE entries.
type externalSchemaDataSource struct {
	timeout    time.Duration
	program    []string
	format     string
	workingDir string
	env        []string
}

func (p atlasParser) externalSchemaDataSource(block *hclsyntax.Block) (externalSchemaDataSource, error) {
	name := block.Labels[1]
	source := externalSchemaDataSource{format: "sql"}
	for attrName, attr := range attributesInSourceOrder(block.Body.Attributes) {
		if err := p.parseExternalSchemaAttr(name, attrName, attr, &source); err != nil {
			return externalSchemaDataSource{}, err
		}
	}
	return source, nil
}

// parseExternalSchemaAttr reads one attribute into source. The names it can be
// asked for are those [validateAtlasDataSourceShape] accepts.
func (p atlasParser) parseExternalSchemaAttr(
	name,
	attrName string,
	attr *hclsyntax.Attribute,
	source *externalSchemaDataSource,
) error {
	switch attrName {
	case "program":
		values, err := p.stringListAttr(attrName, attr)
		if err != nil {
			return err
		}
		if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
			return fmt.Errorf(
				"atlas.hcl data.external_schema %q requires a non-empty program list at %s:%d",
				name, attr.NameRange.Filename, attr.NameRange.Start.Line,
			)
		}
		source.program = values
		return nil
	case "format":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		return applyExternalSchemaFormat(name, value, attr, source)
	case "working_dir":
		value, err := p.stringAttr(attrName, attr)
		if err != nil {
			return err
		}
		source.workingDir = value
		return nil
	case "timeout":
		timeout, err := p.programTimeout(attr)
		if err != nil {
			return err
		}
		source.timeout = timeout
		return nil
	case "env":
		values, err := p.stringListAttr(attrName, attr)
		if err != nil {
			return err
		}
		return applyExternalSchemaEnv(name, values, attr, source)
	}
	return nil
}

func applyExternalSchemaFormat(
	name,
	value string,
	attr *hclsyntax.Attribute,
	source *externalSchemaDataSource,
) error {
	switch normalized := strings.ToLower(strings.TrimSpace(value)); normalized {
	case "sql", "hcl", "yaml":
		source.format = normalized
		return nil
	case "yml":
		source.format = "yaml"
		return nil
	default:
		return fmt.Errorf(
			"atlas.hcl data.external_schema %q format must be sql, hcl, or yaml, got %q at %s:%d",
			name, value, attr.NameRange.Filename, attr.NameRange.Start.Line,
		)
	}
}

func applyExternalSchemaEnv(
	name string,
	values []string,
	attr *hclsyntax.Attribute,
	source *externalSchemaDataSource,
) error {
	for _, entry := range values {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(key) == "" {
			return fmt.Errorf(
				"atlas.hcl data.external_schema %q env entries must be KEY=VALUE, got %q at %s:%d",
				name, entry, attr.NameRange.Filename, attr.NameRange.Start.Line,
			)
		}
	}
	source.env = values
	return nil
}

// resolveExternalSchemaMarkers translates a data.external_schema marker
// referenced by the selected env into the merged config's ExternalSchema
// block. The marker is only valid as the env desired-state source (env src or
// schema.src); any other reference is rejected. Declared-but-unreferenced data
// sources are ignored and never executed.
func (p atlasParser) resolveExternalSchemaMarkers(cfg *Config) error {
	if err := rejectCompositeSchemaMarkers(cfg); err != nil {
		return err
	}
	if err := rejectExternalSchemaMarker(cfg.DatabaseURL, "env url"); err != nil {
		return err
	}
	if err := rejectExternalSchemaMarker(cfg.DevURL, "env dev"); err != nil {
		return err
	}
	if err := rejectExternalSchemaMarker(cfg.Migration.Dir, "env migration.dir"); err != nil {
		return err
	}
	for _, value := range cfg.Exclude {
		if err := rejectExternalSchemaMarker(value, "env exclude"); err != nil {
			return err
		}
	}
	for _, value := range cfg.Include {
		if err := rejectExternalSchemaMarker(value, "env include"); err != nil {
			return err
		}
	}
	return p.consumeExternalSchemaMarker(cfg)
}

func rejectExternalSchemaMarker(value, location string) error {
	name, ok := externalSchemaMarkerName(value)
	if !ok {
		return nil
	}
	return fmt.Errorf(
		"atlas.hcl data.external_schema.%s.url can only be the env desired-state source (env src or schema.src), not %s",
		name, location,
	)
}

func (p atlasParser) consumeExternalSchemaMarker(cfg *Config) error {
	for _, value := range cfg.SchemaSources {
		name, ok := externalSchemaMarkerName(value)
		if !ok {
			continue
		}
		if len(cfg.SchemaSources) > 1 {
			return fmt.Errorf("atlas.hcl data.external_schema.%s.url must be the only env src value", name)
		}
		source, declared := p.externalSchemas[name]
		if !declared {
			return fmt.Errorf("atlas.hcl env src references undeclared data.external_schema %q", name)
		}
		p.applyExternalSchemaSource(cfg, source)
		return nil
	}
	return nil
}

// applyExternalSchemaSource replaces the config's external schema wholesale
// with the referenced data source and drops the marker from the schema
// sources, so downstream consumers see the ordinary "external schema
// configured" state. Every field is marked present, defaults included, so an
// atlas.hcl data source never mixes with a ptah.yaml external_schema block.
func (p atlasParser) applyExternalSchemaSource(cfg *Config, source externalSchemaDataSource) {
	cfg.ExternalSchema = ExternalSchemaConfig{
		Program:    slices.Clone(source.program),
		Format:     source.format,
		WorkingDir: p.resolveExternalSchemaWorkingDir(source.workingDir),
		Timeout:    source.timeout,
		Env:        slices.Clone(source.env),
		Origin:     AtlasFileName,
	}
	cfg.presence.mark(fieldExternalSchemaProgram)
	cfg.presence.mark(fieldExternalSchemaFormat)
	cfg.presence.mark(fieldExternalSchemaWorkingDir)
	cfg.presence.mark(fieldExternalSchemaTimeout)
	cfg.presence.mark(fieldExternalSchemaEnv)
	cfg.SchemaSources = nil
	// The scope map describes entries of that list, so it goes with it. An
	// external-schema env has no local schema files for a variable scope to
	// reach.
	cfg.schemaSourceVars = nil
	cfg.presence.unmark(fieldSchemaSources)
}

// resolveExternalSchemaWorkingDir resolves a relative working_dir against the
// atlas.hcl directory, so the program runs where the config file lives no
// matter which directory the CLI was invoked from.
func (p atlasParser) resolveExternalSchemaWorkingDir(dir string) string {
	if dir == "" || filepath.IsAbs(dir) {
		return dir
	}
	return filepath.Join(p.baseDir, dir)
}

func (p atlasParser) hclSchemaDataSource(block *hclsyntax.Block) (cty.Value, error) {
	values, err := p.hclSchemaVarsAttr(block.Body.Attributes["vars"])
	if err != nil {
		return cty.NilVal, err
	}
	urls, value, err := p.hclSchemaDataSourceURLs(block)
	if err != nil {
		return cty.NilVal, err
	}
	p.hclSchemaScopes[block.Labels[1]] = hclSchemaVarScope{values: values, urls: urls}
	return value, nil
}

// hclSchemaDataSourceURLs mints the data source's file:// URLs and the `url`
// object an expression reads them through, returning both so the caller can
// record the scope without re-deriving the list from the cty value.
func (p atlasParser) hclSchemaDataSourceURLs(block *hclsyntax.Block) ([]string, cty.Value, error) {
	if pathAttr, hasPath := block.Body.Attributes["path"]; hasPath {
		value, err := p.stringAttr("path", pathAttr)
		if err != nil {
			return nil, cty.NilVal, err
		}
		url, err := p.atlasLocalFileURL(value, pathAttr)
		if err != nil {
			return nil, cty.NilVal, err
		}
		return []string{url}, cty.ObjectVal(map[string]cty.Value{
			"url": cty.StringVal(url),
		}), nil
	}
	pathsAttr := block.Body.Attributes["paths"]
	values, err := p.stringListAttr("paths", pathsAttr)
	if err != nil {
		return nil, cty.NilVal, err
	}
	urls := make([]string, 0, len(values))
	for _, value := range values {
		url, err := p.atlasLocalFileURL(value, pathsAttr)
		if err != nil {
			return nil, cty.NilVal, err
		}
		urls = append(urls, url)
	}
	return urls, cty.ObjectVal(map[string]cty.Value{
		"url": ctyStringList(urls),
	}), nil
}

// parseSchemaSources reads the desired-state sources of an env, from either
// spelling of the attribute -- `env.src` and `env.schema.src` are the same
// setting -- together with the variable scope each one carries.
//
// One function for both, so the scope cannot be attached on one spelling and
// forgotten on the other.
func (p atlasParser) parseSchemaSources(attr *hclsyntax.Attribute, cfg *Config) error {
	values, err := p.stringOrStringListAttr("src", attr)
	if err != nil {
		return err
	}
	scopes, err := p.schemaSourceVarScopes(attr, values)
	if err != nil {
		return err
	}
	cfg.SchemaSources = values
	cfg.schemaSourceVars = scopes
	cfg.presence.mark(fieldSchemaSources)
	return nil
}

// schemaSourceVarScopes attributes each evaluated `src` URL back to the
// data "hcl_schema" block that minted it, so the loader can hand that block's
// `vars` to those files and only those files.
//
// Attribution is the intersection of two facts, and needs both:
//
//   - which data sources the src EXPRESSION references, read off
//     `data.hcl_schema.<name>` traversals by [atlasParser.hclSchemaReferences],
//     which follows the branch a conditional takes rather than both;
//   - which URLs each of those data sources minted.
//
// The expression half is what keeps a declared-but-unreferenced data source out
// of it. A file with `data "hcl_schema" "app" { paths = ["s.hcl"] vars = {…} }`
// and `src = "file://s.hcl"` names the same file without going through the data
// source, and the pinned binary passes it `--var` rather than the block's vars,
// because nothing selected the block. Matching URLs alone would have handed it
// the vars.
//
// The URL half is what keeps two referenced data sources apart. When two of
// them mint the SAME url with different values there is no honest answer, so
// this refuses rather than picking one -- silently choosing would make the
// desired state depend on map order. That verdict is reached over the URLs the
// src EVALUATED to and no others: a URL no evaluated source names carries no
// scope, so two blocks minting it disagree about nothing.
//
// One case stays approximate and is called out rather than hidden: a src
// expression that references a data source AND repeats one of that source's own
// paths as a literal gets the block's vars for both copies. They are the same
// file, so the only way to tell them apart would be to track provenance through
// arbitrary HCL expressions.
func (p atlasParser) schemaSourceVarScopes(
	attr *hclsyntax.Attribute,
	urls []string,
) (map[string]map[string]cty.Value, error) {
	referenced := p.hclSchemaReferences(attr.Expr)
	if len(referenced) == 0 {
		return nil, nil
	}
	minted := make(map[string]string)
	scopes := make(map[string]map[string]cty.Value)
	// file records one spelling of one URL under the data source that minted
	// it, and refuses when a block already filed that spelling with different
	// values. reported is the URL the refusal names, which is always the
	// project file's own spelling even when the key is the resolved one.
	file := func(key, reported, owner string, values map[string]cty.Value) error {
		if previous, taken := minted[key]; taken && !maps.EqualFunc(p.hclSchemaScopes[previous].values, values, cty.Value.RawEquals) {
			return fmt.Errorf(
				"atlas.hcl data.hcl_schema %q and %q both select %q with different vars at %s:%d",
				previous, owner, reported, attr.NameRange.Filename, attr.NameRange.Start.Line,
			)
		}
		minted[key] = owner
		scopes[key] = values
		return nil
	}
	for _, name := range referenced {
		scope, declared := p.hclSchemaScopes[name]
		if !declared {
			continue
		}
		for _, url := range scope.urls {
			// Ambiguity is decided among the URLs this src EVALUATED to, not
			// among every URL the referenced blocks could mint. A URL no
			// evaluated source names carries no scope, so two blocks minting it
			// have nothing to disagree about, and refusing on it would reject a
			// project whose desired state is perfectly determined.
			if !slices.Contains(urls, url) {
				continue
			}
			if err := file(url, url, name, scope.values); err != nil {
				return nil, err
			}
			// The same scope is filed a second time under the base-directory
			// resolved spelling, because two consumers reach it by two different
			// strings and both are legitimate. `env://src` expansion asks with
			// the value exactly as this file minted it; `schema apply`,
			// `schema diff` and `migrate diff` resolve the project's schema
			// sources against the atlas.hcl directory first and ask with the
			// absolute URL. Resolving through the SAME function those commands
			// use is what keeps the two keys from drifting -- an independent
			// filepath.Join here would answer differently the moment a symlink
			// or a `..` segment is involved.
			//
			// The resolved key goes through the same conflict test as the raw
			// one, and that is not belt and braces: two blocks can select ONE
			// file under two spellings -- `path = "s.hcl"` and
			// `path = "./s.hcl"` -- which the raw keys cannot see, and the
			// resolved key is the one every command asks with. Filing it
			// unchecked let the second block's values silently replace the
			// first's.
			resolved, err := atlasprojectpath.SchemaFileURL(url, p.baseDir)
			if err != nil {
				continue
			}
			if err := file(resolved, url, name, scope.values); err != nil {
				return nil, err
			}
		}
	}
	if len(scopes) == 0 {
		return nil, nil
	}
	return scopes, nil
}

// hclSchemaReferences reports the data "hcl_schema" names an expression reads,
// in a stable order so a refusal names the same pair on every run.
//
// A conditional is read as the branch it takes. [hclsyntax.Expression.Variables]
// reports both branches of `src = var.use_app ? data.hcl_schema.app.url :
// data.hcl_schema.other.url`, but the attribute evaluates to exactly one of
// them, and the pinned Atlas community binary v1.3.0 hands that block's vars to
// the file it names. Measured with two blocks selecting the same s.hcl with
// different vars, `schema apply --env local --dry-run`, exit codes read
// directly from unpiped invocations:
//
//	predicate true   0  DEFAULT 'acme'
//	predicate false  0  DEFAULT 'zzz'
//
// Reading both branches made every such project ambiguous, so this side refused
// both rows at exit 1 where that binary exits 0.
//
// The predicate is decided with the very context the attribute is evaluated
// with, including the `each` of a dynamic env instance, so nothing is settled
// here that HCL settles differently one step later. An undecidable predicate
// keeps both branches: that reading can only add a name, never drop one, so an
// expression this walk does not follow stays as conservative as it was.
func (p atlasParser) hclSchemaReferences(expr hclsyntax.Expression) []string {
	names := make([]string, 0, 1)
	p.appendHCLSchemaReferences(expr, &names)
	slices.Sort(names)
	return names
}

// appendHCLSchemaReferences walks the expression shapes that can select one
// data source out of several, and falls back to the flat variable list for
// everything else.
//
// The shapes it follows are the ones that carry a selected URL through
// unchanged: a list, a parenthesized expression, an index into one, and a
// relative traversal off one. Each can wrap a conditional -- `(var.pick ?
// data.hcl_schema.app.url : data.hcl_schema.other.url)[0]` is the shape that
// motivated the index arm -- and the flat variable list would report both
// branches again from inside them. Anything else lands in the default and stays
// conservative.
func (p atlasParser) appendHCLSchemaReferences(expr hclsyntax.Expression, names *[]string) {
	switch typed := expr.(type) {
	case *hclsyntax.ConditionalExpr:
		// The predicate's own references are kept. A data source read there
		// contributes no URL, but dropping it would narrow a refusal this
		// change is not measuring.
		p.appendHCLSchemaReferences(typed.Condition, names)
		for _, branch := range p.conditionalBranches(typed) {
			p.appendHCLSchemaReferences(branch, names)
		}
	case *hclsyntax.ParenthesesExpr:
		p.appendHCLSchemaReferences(typed.Expression, names)
	case *hclsyntax.TupleConsExpr:
		for _, item := range typed.Exprs {
			p.appendHCLSchemaReferences(item, names)
		}
	case *hclsyntax.IndexExpr:
		p.appendHCLSchemaReferences(typed.Collection, names)
		p.appendHCLSchemaReferences(typed.Key, names)
	case *hclsyntax.RelativeTraversalExpr:
		p.appendHCLSchemaReferences(typed.Source, names)
	default:
		appendHCLSchemaTraversalNames(expr.Variables(), names)
	}
}

// conditionalBranches returns the branch a conditional takes, or both branches
// when the predicate cannot be decided while the project file is parsed.
func (p atlasParser) conditionalBranches(expr *hclsyntax.ConditionalExpr) []hclsyntax.Expression {
	both := []hclsyntax.Expression{expr.TrueResult, expr.FalseResult}
	value, diags := expr.Condition.Value(p.ctx)
	if diags.HasErrors() {
		return both
	}
	decided, err := convert.Convert(value, cty.Bool)
	if err != nil || decided.IsNull() || !decided.IsKnown() {
		return both
	}
	if decided.True() {
		return []hclsyntax.Expression{expr.TrueResult}
	}
	return []hclsyntax.Expression{expr.FalseResult}
}

// appendHCLSchemaTraversalNames collects the data "hcl_schema" names of a flat
// traversal list, skipping duplicates.
func appendHCLSchemaTraversalNames(traversals []hcl.Traversal, names *[]string) {
	for _, traversal := range traversals {
		if len(traversal) < 3 || traversal.RootName() != "data" {
			continue
		}
		if kind, _ := stepName(traversal[1]); kind != "hcl_schema" {
			continue
		}
		name, ok := stepName(traversal[2])
		if !ok || slices.Contains(*names, name) {
			continue
		}
		*names = append(*names, name)
	}
}

// hclSchemaVarsAttr decodes `data "hcl_schema" { vars }` into the variable
// values the referenced schema files are parsed with. A nil attr -- the block
// declares no `vars` -- yields a nil map, which still closes the scope; see
// [Config.SchemaSourceVars].
//
// Measured on the pinned Atlas community binary v1.3.0 with
// `schema apply --env local --dry-run` against `s.hcl` declaring
// `variable "tenant" { type = string }` with no default, exit codes read
// directly from unpiped invocations:
//
//	vars = { tenant = "acme" }                -> 0  DEFAULT 'acme'
//	vars = { tenant = 42 }                    -> 0  DEFAULT '42'
//	vars = { tenant = true }                  -> 0  DEFAULT 'true'
//	vars = { tenant = "acme", count = 7 }     -> 0  DEFAULT 'acme'  (mixed member
//	                                                 types still decode)
//	vars = { tenant = "acme", frobnicate9 = "x" }
//	                                          -> 0  (an undeclared name is ignored)
//	vars = {}                                 -> 1  missing value for required
//	vars = null                               -> 1  variable "tenant" -- both read
//	                                                 as "no values given", which is
//	                                                 the control that the earlier
//	                                                 rows are carrying a value
//	vars = "acme"                             -> 1  Unsuitable value: map of any
//	vars = [1, 2]                             -> 1  single type required
//	vars = { tenant = [1, 2] }                -> 1  variable "tenant": string
//	                                                 required
//
// A string, a number and a bool are carried as text, which the declared type of
// the variable converts back. A list, a set and a map keep their type, so that
// the schema file converts each element, and refuses a value that does not fit
// with the name of its variable, as the last row does.
func (p atlasParser) hclSchemaVarsAttr(attr *hclsyntax.Attribute) (map[string]cty.Value, error) {
	members, err := p.varsAttr(attr)
	if members == nil || err != nil {
		return nil, err
	}
	values := make(map[string]cty.Value, len(members))
	for name, member := range members {
		if collection := member.Type(); !collection.IsPrimitiveType() && member.CanIterateElements() {
			values[name] = member
			continue
		}
		text, err := convert.Convert(member, cty.String)
		if err != nil || text.IsNull() {
			return nil, wrongValueType("vars."+name, attr, "a string, a number, a bool, a list, a set, or a map")
		}
		values[name] = text
	}
	return values, nil
}

// testVarsAttr decodes the `vars` of a `test` block into text, the form in which
// the test runner takes its variables. It has no form for a list or a map.
func (p atlasParser) testVarsAttr(attr *hclsyntax.Attribute) (map[string]string, error) {
	members, err := p.varsAttr(attr)
	if members == nil || err != nil {
		return nil, err
	}
	values := make(map[string]string, len(members))
	for name, member := range members {
		text, err := convert.Convert(member, cty.String)
		if err != nil || text.IsNull() {
			return nil, wrongValueType("vars."+name, attr, "a string, a number, or a bool")
		}
		values[name] = text.AsString()
	}
	return values, nil
}

// varsAttr evaluates a `vars` map. An absent and a null attribute both yield a
// nil map.
func (p atlasParser) varsAttr(attr *hclsyntax.Attribute) (map[string]cty.Value, error) {
	if attr == nil {
		return nil, nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed("vars", attr, diags)
	}
	if value.IsNull() {
		return nil, nil
	}
	valueType := value.Type()
	if !valueType.IsObjectType() && !valueType.IsMapType() {
		return nil, wrongValueType("vars", attr, "a map of values")
	}
	members := make(map[string]cty.Value, value.LengthInt())
	for it := value.ElementIterator(); it.Next(); {
		name, member := it.Element()
		members[name.AsString()] = member
	}
	return members, nil
}

// selectAtlasEnvBlocks returns the blocks a non-empty envName selects: the
// blocks labeled with it, or else the unlabeled blocks whose name reads
// atlas.env.
func selectAtlasEnvBlocks(envs []atlasEnvBlock, envName string) []atlasEnvBlock {
	if envName == "" {
		return nil
	}
	labeled := make([]atlasEnvBlock, 0, 1)
	for _, env := range envs {
		if env.labeled() && env.name == envName {
			labeled = append(labeled, env)
		}
	}
	if len(labeled) > 0 {
		return labeled
	}

	dynamic := make([]atlasEnvBlock, 0, 1)
	for _, env := range envs {
		if !env.labeled() && atlasEnvNameUsesSelection(env) {
			dynamic = append(dynamic, env)
		}
	}
	return dynamic
}

func atlasEnvNameUsesSelection(env atlasEnvBlock) bool {
	name, ok := env.block.Body.Attributes["name"]
	if !ok {
		return false
	}
	for _, traversal := range name.Expr.Variables() {
		if len(traversal) < 2 || traversal.RootName() != "atlas" {
			continue
		}
		if attribute, _ := stepName(traversal[1]); attribute == "env" {
			return true
		}
	}
	return false
}

// decodedAttrValue evaluates attr for a name Ptah DECODES and refuses the two
// shapes no such name takes: an expression that fails to evaluate, and a null.
//
// Null is refused here rather than in each type gate because a cty type does
// not separate a value from the absence of one. `cty.NullVal(cty.String)` --
// which is what a typed variable produces, as in
// `variable "s" { type = string, default = null }` followed by `dev = var.s` --
// answers cty.String to Type(), so it walks straight through a
// `value.Type() != cty.String` gate and panics in AsString(). A bare `null`
// literal carries cty.DynamicPseudoType instead and the same gate refuses it.
// Without this the two spellings of one value take two different paths: a bare
// `null` a location-aware refusal at exit 1, a typed null an internal error at
// exit 2. `want` is the same phrase the type gate uses, so the message does not
// depend on which spelling arrived.
//
// Refusing is what the eight decoded names measured for this all already do for
// a bare `null` -- `dev`, `env.migration.dir`, `env.migration.tx_mode`,
// `env.migration.repo.name`, `env.schema.repo.name`, `env.schema.mode.tables`,
// `env.exclude` and `lint.latest` are each exit 1 with "must be a <type>" -- so
// on every string-valued and number-valued name this gives the exit 1 the bare
// spelling already produces. The BOOL-valued names need it for the quieter
// reason: a typed null does not crash there, because cty.Value.True() answers
// false for one, so `mode { tables = var.b }` and
// `lint { destructive { error = var.b } }` would read a null as "off" and
// disable table inspection, or destructive-change linting, in silence.
//
// Names Ptah only TOLERATES are unaffected: they are answered by
// [checkAtlasDecodedLeafAttribute], which returns before its type gate on a
// null because the pinned community binary accepts null for every one of them.
func (p atlasParser) decodedAttrValue(
	name string,
	attr *hclsyntax.Attribute,
	want string,
) (cty.Value, error) {
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return cty.NilVal, p.evaluationFailed(name, attr, diags)
	}
	if value.IsNull() {
		return cty.NilVal, wrongValueType(name, attr, want)
	}
	return value, nil
}

func (p atlasParser) stringAttr(name string, attr *hclsyntax.Attribute) (string, error) {
	value, err := p.decodedAttrValue(name, attr, "a string")
	if err != nil {
		return "", err
	}
	if value.Type() != cty.String {
		return "", wrongValueType(name, attr, "a string")
	}
	return value.AsString(), nil
}

// nullableStringAttr decodes a string-valued name whose null spelling the
// pinned community binary v1.3.0 reads as "no value given" rather than as an
// error. decoded is false for a null, and the caller must leave its field and
// its presence mark alone.
//
// It is separate from [atlasParser.stringAttr] because that helper goes through
// [atlasParser.decodedAttrValue], which refuses every null. That refusal is
// deliberate for the eight names it was measured against -- see the comment
// there -- but it is a divergence in the loud direction, and a name added after
// the fact should not inherit it. Measured with
// `migrate apply --env local --dry-run` against a hashed two-migration
// directory, exit codes read directly from unpiped invocations:
//
//	migration { baseline = null }              -> 0  "2 migrations in total"
//	migration { baseline = "" }                -> 0  "2 migrations in total"
//	migration { baseline = "20260719010000" }  -> 0  "from 20260719010000
//	                                                 (1 migrations in total)"
//	migration { baseline = "20200101000000" }  -> 1  baseline version
//	                                                 "20200101000000" not found
//	migration { baseline = [1, 2] }            -> 1  value of attr "baseline"
//	                                                 cannot be read as string
//
// The first row is the one this helper exists for, and the third is the control
// that keeps it honest: a binary that ignored `baseline` entirely would answer
// "2 migrations in total" to both.
func (p atlasParser) nullableStringAttr(
	name string,
	attr *hclsyntax.Attribute,
) (value string, decoded bool, err error) {
	evaluated, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return "", false, p.evaluationFailed(name, attr, diags)
	}
	if evaluated.IsNull() {
		return "", false, nil
	}
	if evaluated.Type() != cty.String {
		return "", false, wrongValueType(name, attr, "a string")
	}
	return evaluated.AsString(), true, nil
}

func (p atlasParser) nonEmptyStringAttr(name string, attr *hclsyntax.Attribute) (string, error) {
	value, err := p.stringAttr(name, attr)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(value) == "" {
		return "", emptyValue(name, attr)
	}
	return value, nil
}

func (p atlasParser) schemaModeAttr(name string, attr *hclsyntax.Attribute) (ConfigBool, error) {
	if name == "sensitive" {
		value, err := p.sensitiveModeAttr(name, attr)
		if err != nil {
			return ConfigBool{}, err
		}
		return ConfigBool{Value: value, Set: true}, nil
	}
	return p.configBoolAttr(name, attr)
}

func (p atlasParser) sensitiveModeAttr(name string, attr *hclsyntax.Attribute) (bool, error) {
	value, err := p.identifierOrStringAttr(name, attr)
	if err != nil {
		return false, err
	}
	switch strings.ToUpper(value) {
	case "DENY":
		return false, nil
	case "ALLOW":
		return true, nil
	default:
		return false, wrongValueType(name, attr, "one of DENY, ALLOW")
	}
}

func (p atlasParser) identifierOrStringAttr(name string, attr *hclsyntax.Attribute) (string, error) {
	value, diags := attr.Expr.Value(p.ctx)
	// !value.IsNull() for the reason given on [atlasParser.decodedAttrValue]:
	// a typed null answers cty.String to Type() and panics in AsString(). This
	// arm cannot use that helper, because an evaluation failure is not fatal
	// here -- a bare identifier such as `sensitive = ALLOW` is an unresolvable
	// traversal that the fallback below reads as a word.
	if !diags.HasErrors() && !value.IsNull() && value.Type() == cty.String {
		return value.AsString(), nil
	}
	traversal, ok := attr.Expr.(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(traversal.Traversal) != 1 {
		return "", wrongValueType(name, attr, "a string or a bare identifier")
	}
	root, ok := traversal.Traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", wrongValueType(name, attr, "a string or a bare identifier")
	}
	return root.Name, nil
}

// bareWordOrStringAttr reads a string attribute that may also hold one of words
// without quotes. Every other expression is read, and refused, as a string.
func (p atlasParser) bareWordOrStringAttr(name string, attr *hclsyntax.Attribute, words ...string) (string, error) {
	if word := hcl.ExprAsKeyword(attr.Expr); slices.Contains(words, word) {
		return word, nil
	}
	return p.stringAttr(name, attr)
}

func (p atlasParser) scopedEnumOrStringAttr(
	name string,
	attr *hclsyntax.Attribute,
	allowed ...string,
) (string, error) {
	value, diags := attr.Expr.Value(p.ctx)
	// !value.IsNull() for the same reason as in
	// [atlasParser.identifierOrStringAttr].
	if !diags.HasErrors() && !value.IsNull() && value.Type() == cty.String {
		return value.AsString(), nil
	}
	traversal, ok := attr.Expr.(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(traversal.Traversal) != 1 {
		return "", wrongValueType(name, attr, "one of "+strings.Join(allowed, ", "))
	}
	root, ok := traversal.Traversal[0].(hcl.TraverseRoot)
	if !ok || !slices.Contains(allowed, root.Name) {
		return "", wrongValueType(name, attr, "one of "+strings.Join(allowed, ", "))
	}
	return root.Name, nil
}

func (p atlasParser) configBoolAttr(name string, attr *hclsyntax.Attribute) (ConfigBool, error) {
	value, err := p.boolAttr(name, attr)
	if err != nil {
		return ConfigBool{}, err
	}
	return ConfigBool{Value: value, Set: true}, nil
}

func (p atlasParser) boolAttr(name string, attr *hclsyntax.Attribute) (bool, error) {
	// A null is refused rather than reaching cty.Value.True(), which does not
	// panic on one -- it answers false. That is the quiet half of the same
	// defect: `mode { tables = var.b }` with a null bool would disable table
	// inspection instead of saying anything.
	value, err := p.decodedAttrValue(name, attr, "a bool")
	if err != nil {
		return false, err
	}
	if value.Type() != cty.Bool {
		return false, wrongValueType(name, attr, "a bool")
	}
	return value.True(), nil
}

func (p atlasParser) stringOrStringListAttr(name string, attr *hclsyntax.Attribute) ([]string, error) {
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed(name, attr, diags)
	}
	// A null reaches [stringListValue], which refuses it as "a list of strings"
	// -- the phrase a bare `null` already produced here, since the string arm
	// never took it either.
	if !value.IsNull() && value.Type() == cty.String {
		return []string{value.AsString()}, nil
	}
	return stringListValue(name, attr, value)
}

func (p atlasParser) intAttr(name string, attr *hclsyntax.Attribute) (int, error) {
	value, err := p.decodedAttrValue(name, attr, "a number")
	if err != nil {
		return 0, err
	}
	if value.Type() != cty.Number {
		return 0, wrongValueType(name, attr, "a number")
	}
	raw, accuracy := value.AsBigFloat().Int64()
	if accuracy != big.Exact {
		return 0, wrongValueType(name, attr, "a whole number")
	}
	return int(raw), nil
}

func (p atlasParser) stringListAttr(name string, attr *hclsyntax.Attribute) ([]string, error) {
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed(name, attr, diags)
	}
	return stringListValue(name, attr, value)
}

// stringListValue reads a decoded list-of-strings attribute.
//
// The two null tests are the collection counterpart of the rule on
// [atlasParser.decodedAttrValue], and both are load-bearing:
//
//   - A null LIST answers true to CanIterateElements, because that answer comes
//     from the type. LengthInt() on it then panics. A bare `exclude = null`
//     never got that far, because cty.DynamicPseudoType is neither a tuple nor
//     a list; `list(string)` holding null does.
//   - A null ELEMENT answers cty.String to Type(), so it passed the element
//     gate and panicked in AsString(). The pinned community binary refuses one:
//     `exclude`, `schemas` and `src` fed a `list(string)` variable holding
//     ["public.t1", null] each answer exit 1 there,
//     `cannot read attribute … as string list: null value is not allowed`.
func stringListValue(name string, attr *hclsyntax.Attribute, value cty.Value) ([]string, error) {
	valueType := value.Type()
	if value.IsNull() || !value.CanIterateElements() ||
		(!valueType.IsTupleType() && !valueType.IsListType()) {
		return nil, wrongValueType(name, attr, "a list of strings")
	}
	values := make([]string, 0, value.LengthInt())
	it := value.ElementIterator()
	for it.Next() {
		_, item := it.Element()
		if item.IsNull() || item.Type() != cty.String {
			return nil, wrongValueType(name, attr, "a list of strings")
		}
		values = append(values, item.AsString())
	}
	return values, nil
}

// migrationDirValue resolves what `migration.dir` names into what the rest of
// the tree can open.
//
// A local path stays a local path. An `atlas://`, `oci://`, `s3://`, `gs://`
// or `azureblob://` reference names a directory held in a registry or a
// bucket, and is registered as an in-memory read-only
// directory -- the same shape `data "remote_dir"` produces, so every consumer
// that already accepts one accepts this. Resolving it here rather than at the
// consumer is what makes the capability reach every verb without a second pull
// path (stokaro/ptah#1210).
//
// `oci://` is here because the project file could not spell what the analysis
// tells an adopter their `atlas://` reference becomes. `--migrations-dir`
// accepted `oci://` while `migration.dir` did not, so normalizing the project
// file would have produced a reference nothing resolves -- a hole in the
// principle that every construct Ptah supports semantically is valid in native
// Ptah HCL (stokaro/ptah#1215).
//
// Resolution and fetch are BOTH deferred: see [lazyMigrationDirFS]. A project
// file is read by every verb, so a command that never opens the directory must
// not fail because a namespace is unset or a registry is unreachable -- and the
// refusal, when it comes, has to name the reference the project wrote rather
// than one nothing resolved.
//
// Under [AtlasLoadOptions.RejectArtifactMigrationDir] an artifact location is
// registered as a directory every read of which fails with the community
// binary's refusal, so the refusal comes from the verb that opens the
// directory and a verb that never opens it is unaffected, as on that binary.
func (p atlasParser) migrationDirValue(value string, storage atlasregistry.Storage) (string, error) {
	trimmed := strings.TrimSpace(value)
	artifact := atlasregistry.IsRegistryReference(trimmed) || artifactstore.IsReference(trimmed)
	if !atlasregistry.IsReference(trimmed) && !artifact {
		return normalizeAtlasMigrationDir(value), nil
	}
	if artifact && p.rejectArtifactMigrationDir {
		return p.registerRefusedMigrationDir(trimmed), nil
	}
	return p.registerRemoteMigrationDir(trimmed, storage), nil
}

// errLocalMigrationDirOnly is the community binary's refusal of a migration
// directory it cannot read.
var errLocalMigrationDirOnly = errors.New("only local file:// migration directories are supported")

// registerRefusedMigrationDir registers a migration directory whose every
// read fails with [errLocalMigrationDirOnly].
func (p atlasParser) registerRefusedMigrationDir(reference string) string {
	memURL := memDirectoryURL("/migration_dir", reference)
	p.migrationDirectories[memURL] = MigrationDirectorySource{
		FileSystem: refusedFS{err: errLocalMigrationDirOnly},
		Path:       reference,
		ReadOnly:   true,
		Refusal:    errLocalMigrationDirOnly,
	}
	return memURL
}

// refusedFS answers every open with err, unwrapped, so the refusal reads as
// the community binary words it.
type refusedFS struct {
	err error
}

func (f refusedFS) Open(string) (fs.File, error) { return nil, f.err }

func normalizeAtlasMigrationDir(value string) string {
	if path, found := fileurl.Cut(value); found && path != "" {
		// Preserve URL spelling when later resolution needs query or escape semantics.
		if strings.ContainsAny(path, "?%") {
			return value
		}
		return path
	}
	return value
}

func atlasGetenvFunc() function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{
			{
				Name: "name",
				Type: cty.String,
			},
		},
		Type: function.StaticReturnType(cty.String),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return cty.StringVal(os.Getenv(args[0].AsString())), nil
		},
	})
}

func atlasFileFunc(fsys fs.FS) function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{
			{
				Name: "path",
				Type: cty.String,
			},
		},
		Type: function.StaticReturnType(cty.String),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			value := args[0].AsString()
			path, err := atlasSandboxedFSPath(fsys, value)
			if err != nil {
				return cty.NilVal, err
			}
			raw, err := fs.ReadFile(fsys, path)
			if err != nil {
				return cty.NilVal, err
			}
			return cty.StringVal(string(raw)), nil
		},
	})
}

type recursiveGlob bool

func atlasFilesetFunc(fsys fs.FS, recursive recursiveGlob) function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{
			{
				Name: "pattern",
				Type: cty.String,
			},
		},
		Type: function.StaticReturnType(cty.List(cty.String)),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			values, err := atlasFileset(fsys, args[0].AsString(), recursive)
			if err != nil {
				return cty.NilVal, err
			}
			return ctyStringList(values), nil
		},
	})
}

func atlasFileset(fsys fs.FS, pattern string, recursive recursiveGlob) ([]string, error) {
	if err := validateAtlasLocalPathValue(pattern); err != nil {
		return nil, err
	}
	if bool(recursive) && strings.Contains(pattern, "**") {
		return atlasRecursiveFileset(fsys, pattern)
	}
	localPattern, err := atlasLocalFSPath(pattern)
	if err != nil {
		return nil, err
	}
	matches, err := fs.Glob(fsys, localPattern)
	if err != nil {
		return nil, err
	}
	values := make([]string, 0, len(matches))
	for _, match := range matches {
		if err := atlasCheckSandboxedFSPath(fsys, match); err != nil {
			return nil, err
		}
		info, err := fs.Stat(fsys, match)
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			continue
		}
		values = append(values, filepath.ToSlash(match))
	}
	sort.Strings(values)
	return values, nil
}

// WalkDir calls us before opening the directory. Until the first **, each
// directory must match its corresponding pattern segment. Below that prefix
// every child may still match the recursive glob.
func atlasFilesetDirectory(prefix []string, name string) error {
	if name == "." || len(prefix) == 0 {
		return nil
	}
	dirs := strings.Split(name, "/")
	n := min(len(dirs), len(prefix))
	ok, err := atlasMatchSegments(prefix[:n], dirs[:n])
	if err != nil {
		return err
	}
	if !ok {
		return fs.SkipDir
	}
	return nil
}

func atlasRecursiveFileset(fsys fs.FS, pattern string) ([]string, error) {
	localPattern, err := atlasLocalFSPath(pattern)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(localPattern, "/")
	prefix := parts
	if i := slices.Index(parts, "**"); i >= 0 {
		prefix = parts[:i]
	}
	values := make([]string, 0)
	err = fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return atlasFilesetDirectory(prefix, name)
		}
		slashRel := filepath.ToSlash(name)
		matched, err := atlasMatchDoubleStar(localPattern, slashRel)
		if err != nil {
			return err
		}
		if matched {
			if err := atlasCheckSandboxedFSPath(fsys, name); err != nil {
				return err
			}
			if _, err := fs.Stat(fsys, name); err != nil {
				return err
			}
			values = append(values, slashRel)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(values)
	return values, nil
}

func atlasMatchDoubleStar(pattern, name string) (bool, error) {
	return atlasMatchSegments(strings.Split(pattern, "/"), strings.Split(name, "/"))
}

func atlasMatchSegments(patternParts, nameParts []string) (bool, error) {
	if len(patternParts) == 0 {
		return len(nameParts) == 0, nil
	}
	if patternParts[0] == "**" {
		matched, err := atlasMatchSegments(patternParts[1:], nameParts)
		if matched || err != nil {
			return matched, err
		}
		if len(nameParts) == 0 {
			return false, nil
		}
		return atlasMatchSegments(patternParts, nameParts[1:])
	}
	if len(nameParts) == 0 {
		return false, nil
	}
	matched, err := pathpkg.Match(patternParts[0], nameParts[0])
	if !matched || err != nil {
		return matched, err
	}
	return atlasMatchSegments(patternParts[1:], nameParts[1:])
}

// atlasFileSandboxHint names what to do instead, so a refusal is a redirection
// rather than a dead end. A value that genuinely lives outside the config
// directory -- a mounted secret, a shared CA bundle -- reaches atlas.hcl
// through the environment, which is what getenv() is for.
const atlasFileSandboxHint = "atlas.hcl file() and fileset() read only inside the directory holding atlas.hcl; " +
	"pass a value from outside it through getenv()"

// atlasDataSourcePathHint is the same redirection for data.hcl_schema paths,
// which need their own wording because their rule is not the file() sandbox.
// A data source path is only required to be relative -- "../sibling.hcl" is
// accepted here and refused by file() -- so promising a directory sandbox would
// be false, and pointing at getenv() would be useless: the value it returns is
// used as a path and would be just as absolute.
const atlasDataSourcePathHint = "give a path relative to the directory holding atlas.hcl"

// atlasSandboxedFSPath resolves an atlas.hcl file()/fileset() argument to a
// path inside fsys, refusing every shape that reads outside the directory that
// holds atlas.hcl: an absolute path, parent traversal, and a symbolic link
// whose target leaves the directory.
func atlasSandboxedFSPath(fsys fs.FS, value string) (string, error) {
	path, err := atlasLocalFSPath(value)
	if err != nil {
		return "", err
	}
	if err := atlasCheckSandboxedFSPath(fsys, path); err != nil {
		return "", err
	}
	return path, nil
}

// atlasCheckSandboxedFSPath refuses name when a symbolic link on the way to it
// points out of fsys.
//
// A rooted filesystem (os.Root.FS()) refuses these reads on its own, and it,
// not this walk, is what makes the refusal reliable: it resolves each component
// in the kernel, so nothing can be swapped for a link between this check and
// the read. This walk exists for two other reasons -- it names the offending
// link and the sandbox rule in the error instead of leaving an "openat: path
// escapes from parent" for the user to interpret, and it holds the line for a
// caller that passes ParseAtlasFSWithOptions a filesystem with no such
// protection. Whatever it cannot resolve it leaves alone: the read that follows
// reports the real error.
func atlasCheckSandboxedFSPath(fsys fs.FS, name string) error {
	if via, escapes := pathguard.EscapingLink(fsys, name); escapes {
		return atlasSymlinkEscapeError(name, via)
	}
	return nil
}

func atlasSymlinkEscapeError(name, via string) error {
	if via == "" {
		return fmt.Errorf("path escapes atlas.hcl directory: %s: %s", name, atlasFileSandboxHint)
	}
	return fmt.Errorf("path escapes atlas.hcl directory: %s: %s is a symbolic link pointing outside it: %s",
		name, via, atlasFileSandboxHint)
}

func atlasLocalFSPath(value string) (string, error) {
	if err := validateAtlasLocalPathValue(value); err != nil {
		return "", err
	}
	rawPath := fileurl.Trim(value)
	localPath := filepath.Clean(filepath.FromSlash(rawPath))
	if localPath == ".." || strings.HasPrefix(localPath, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes atlas.hcl directory: %s: %s", value, atlasFileSandboxHint)
	}
	return filepath.ToSlash(localPath), nil
}

func validateAtlasLocalPathValue(value string) error {
	return atlasLocalPathRule(value, atlasFileSandboxHint)
}

// atlasLocalPathRule reports which of the two local-path rules value breaks, or
// nil when it breaks neither.
//
// hint is appended to the absolute-path refusal only. A scheme is refused
// because ptah reads no remote schemas at all, and no hint about which directory
// to use explains that; an absolute path is refused because of where it points,
// which is exactly what a hint can redirect.
func atlasLocalPathRule(value, hint string) error {
	switch {
	case leavesTheProjectDirectory(fileurl.Trim(value)):
		return fmt.Errorf("absolute paths are not supported: %s: %s", value, hint)
	case strings.Contains(value, "://") && !fileurl.Is(value):
		return fmt.Errorf("unsupported URL scheme: %s", value)
	default:
		return nil
	}
}

// leavesTheProjectDirectory reports whether a path starts at a root rather than
// inside the project. [pathguard.StartsAtRoot] says why the answer is the same on
// every operating system.
func leavesTheProjectDirectory(path string) bool {
	return pathguard.StartsAtRoot(path)
}

// atlasLocalFileURL turns a data.hcl_schema path into a file:// URL, or reports
// why the path cannot be read.
//
// It carries the reason from validateAtlasLocalPathValue instead of replacing it
// with unsupportedAttr, the way atlasLocalFSPath above already does not replace
// it. "path" is a supported key; an absolute path and an unreadable URL scheme
// are two different rules it breaks, and reporting both as an unsupported
// construct names the one thing here that is not the problem.
func (p atlasParser) atlasLocalFileURL(value string, attr *hclsyntax.Attribute) (string, error) {
	if err := atlasLocalPathRule(value, atlasDataSourcePathHint); err != nil {
		return "", p.invalidValue(attr.Name, attr, err)
	}
	return "file://" + filepath.ToSlash(fileurl.Trim(value)), nil
}

func ctyStringList(values []string) cty.Value {
	if len(values) == 0 {
		return cty.ListValEmpty(cty.String)
	}
	items := make([]cty.Value, 0, len(values))
	for _, value := range values {
		items = append(items, cty.StringVal(value))
	}
	return cty.ListVal(items)
}

// attributesInSourceOrder yields the attributes of a body as the file writes
// them. A reader that stops at the first mistake walks a body through it, so a
// file with several mistakes always reports the first one.
func attributesInSourceOrder(attrs hclsyntax.Attributes) iter.Seq2[string, *hclsyntax.Attribute] {
	ordered := slices.SortedFunc(maps.Values(attrs), func(left, right *hclsyntax.Attribute) int {
		return cmp.Compare(left.NameRange.Start.Byte, right.NameRange.Start.Byte)
	})
	return func(yield func(string, *hclsyntax.Attribute) bool) {
		for _, attr := range ordered {
			if !yield(attr.Name, attr) {
				return
			}
		}
	}
}

func sortedAttributeNames(attrs hclsyntax.Attributes) []string {
	names := make([]string, 0, len(attrs))
	for name := range attrs {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func unsupportedBlock(block *hclsyntax.Block) error {
	return unsupported(block.Type, block.TypeRange)
}

// duplicateLabeledBlock names a labeled block written twice. A labeled block is
// addressed by its label, so the useful message names it: two `rule
// "design/no-varchar"` blocks are a collision between two definitions, not an
// unsupported construct, and "unsupported" sends the reader looking for a
// spelling mistake that is not there.
func duplicateLabeledBlock(block *hclsyntax.Block) error {
	return fmt.Errorf("duplicate %s %q at %s:%d",
		block.Type, strings.Join(block.Labels, " "),
		block.TypeRange.Filename, block.TypeRange.Start.Line)
}

func unsupportedAttr(name string, attr *hclsyntax.Attribute) error {
	return unsupported(name, attr.NameRange)
}

func unsupported(name string, rng hcl.Range) error {
	return fmt.Errorf("unsupported atlas.hcl construct %q at %s:%d", name, rng.Filename, rng.Start.Line)
}

// The three failures below must not share one message. Reported alike as
// "unsupported atlas.hcl construct" they are indistinguishable to a reader and
// to a test.
//
// They are not the same thing, and the difference is load-bearing for the work
// in stokaro/ptah#1014. Atlas CE tolerates an unknown NAME while still failing
// on a bad VALUE and on an expression it cannot evaluate -- so an
// accept-and-ignore change must relax exactly the first and leave the other two
// alone. While one message covers all three, no test can tell whether a
// refusal came from the branch that is meant to relax or from a branch that is
// meant to stay, and a relaxation would silently convert real agreements with
// CE into coincidental ones.
//
// Exit codes do not separate them: all three fail. Only the message does.

// evaluationFailed reports an expression that could not be evaluated -- an
// undefined reference, a failing function call. The HCL diagnostic is carried
// through because it names the offending sub-expression, which our own message
// cannot.
func (p atlasParser) evaluationFailed(name string, attr *hclsyntax.Attribute, diags hcl.Diagnostics) error {
	if secret, found := p.sensitiveVariableIn(attr.Expr); found {
		return fmt.Errorf(
			"cannot evaluate atlas.hcl %q at %s:%d: the expression reads the sensitive variable %q and failed; "+
				"the underlying diagnostic is withheld because it quotes the evaluated argument, which a "+
				"function may have derived from that variable in a form scrubbing cannot recognize",
			name, attr.NameRange.Filename, attr.NameRange.Start.Line, secret)
	}
	if p.diagnosticQuotesShortSensitiveValue(attr.Expr, diags) {
		return fmt.Errorf(
			"cannot evaluate atlas.hcl %q at %s:%d: the underlying diagnostic is withheld because it may quote "+
				"the value of a sensitive variable, which is too short to take out of it without taking "+
				"letters out of its words",
			name, attr.NameRange.Filename, attr.NameRange.Start.Line)
	}
	return &evaluationError{
		prefix:     fmt.Sprintf("cannot evaluate atlas.hcl %q at %s:%d: ", name, attr.NameRange.Filename, attr.NameRange.Start.Line),
		diagnostic: p.scrubSensitive(hcldiag.Stable(diags).Error()),
	}
}

// evaluationError is an expression that could not be evaluated: Ptah's words
// naming the attribute, and the HCL diagnostic they carry. The two are kept
// apart so the masking of a value HCL quotes reads the diagnostic alone, and a
// name Ptah quotes keeps its text; see [maskQuotedValues].
type evaluationError struct {
	prefix     string
	diagnostic string
}

func (e *evaluationError) Error() string { return e.prefix + e.diagnostic }

// sensitiveVariableIn reports the first `sensitive = true` variable expr reads.
//
// The traversals are what the expression NAMES, so this stays correct however
// the value is transformed on the way to the failing call -- which is the half
// [atlasParser.scrubSensitive] cannot cover.
func (p atlasParser) sensitiveVariableIn(expr hcl.Expression) (string, bool) {
	if p.sensitiveNames == nil || expr == nil || len(*p.sensitiveNames) == 0 {
		return "", false
	}
	for _, traversal := range expr.Variables() {
		if len(traversal) < 2 || traversal.RootName() != "var" {
			continue
		}
		name, ok := stepName(traversal[1])
		if !ok {
			continue
		}
		if _, sensitive := (*p.sensitiveNames)[name]; sensitive {
			return name, true
		}
	}
	return "", false
}

// scrubSensitive removes the values of `sensitive = true` variables from text
// that is about to be shown to the user.
//
// It is needed because HCL renders evaluated arguments into its own diagnostics
// -- `file(var.secret)` fails with `openat <the secret>: no such file or
// directory` -- so passing a diagnostic through verbatim publishes the value
// that `sensitive` exists to hide. The rest of this parser already refuses to
// put variable values in messages; this keeps that invariant when the message
// comes from HCL rather than from us.
//
// A value is taken out as [secretmask.Mask] takes a secret out: one of five
// characters or more wherever it occurs, and a shorter one only where it stands
// as a credential. A value of a character or two taken out of every word it
// occurs in would garble the message and show the value by the gaps, so the
// callers withhold a message that may quote one rather than show it; see
// [atlasParser.diagnosticQuotesShortSensitiveValue].
func (p atlasParser) scrubSensitive(text string) string {
	if p.sensitiveValues == nil {
		return text
	}
	return secretmask.Mask(text, *p.sensitiveValues, nil, "(sensitive value)")
}

// invalidValue reports a known key whose value is of the right type but breaks a
// rule this parser enforces -- an absolute path, an unsupported URL scheme, a
// malformed duration. The rule's own error is carried through because it names
// both the rule and the offending value; "unsupported atlas.hcl construct" names
// neither, and blames the key, which is supported.
//
// The rule's error quotes the value, and the value may have come from a
// `sensitive = true` variable. The error is withheld only when the value was
// DERIVED from a sensitive variable, and scrubbed otherwise. The distinction is
// what keeps the message useful. A bare `path = var.secret` reaches the error
// with the variable's own bytes, so scrubbing replaces them and the operator
// still learns what was wrong with the value. `path = upper(var.secret)` does
// not: it puts `S3://SECRET` in the error while the scrubber looks for
// `s3://secret`, which is measured and is the reason this branch exists
// (stokaro/ptah#1810).
//
// [atlasParser.evaluationFailed] withholds for a bare reference too, and that
// asymmetry is deliberate: an HCL diagnostic quotes whatever sub-expression it
// blames, so there is no equivalent guarantee that the bytes survived.
//
// A reason that still holds a sensitive value too short for scrubbing to take
// out wherever it occurs, of an expression that reads a sensitive variable, is
// withheld as well; see [atlasParser.reasonQuotesShortSensitiveValue].
func (p atlasParser) invalidValue(name string, attr *hclsyntax.Attribute, err error) error {
	if secret, found := p.derivedSensitiveVariableIn(attr.Expr); found {
		return fmt.Errorf(
			"atlas.hcl %q at %s:%d: the expression reads the sensitive variable %q and its value was "+
				"refused; the underlying reason is withheld because it quotes the evaluated value, which "+
				"a function may have derived from that variable in a form scrubbing cannot recognize",
			name, attr.NameRange.Filename, attr.NameRange.Start.Line, secret)
	}
	reason := p.scrubSensitive(err.Error())
	if p.reasonQuotesShortSensitiveValue(attr.Expr, err.Error()) {
		return fmt.Errorf(
			"atlas.hcl %q at %s:%d: the value was refused; the underlying reason is withheld because it may "+
				"quote the value of a sensitive variable, which is too short to take out of it without "+
				"taking letters out of its words",
			name, attr.NameRange.Filename, attr.NameRange.Start.Line)
	}
	return fmt.Errorf("atlas.hcl %q at %s:%d: %s",
		name, attr.NameRange.Filename, attr.NameRange.Start.Line, reason)
}

// wrongValueType reports a known key given a value of the wrong type. The key
// is supported; the value is not.
func wrongValueType(name string, attr *hclsyntax.Attribute, want string) error {
	return fmt.Errorf("atlas.hcl %q at %s:%d must be %s",
		name, attr.NameRange.Filename, attr.NameRange.Start.Line, want)
}

// emptyValue reports a known key given a value that is syntactically fine but
// carries nothing usable.
func emptyValue(name string, attr *hclsyntax.Attribute) error {
	return fmt.Errorf("atlas.hcl %q at %s:%d must not be empty",
		name, attr.NameRange.Filename, attr.NameRange.Start.Line)
}

// atlasProjectFunctions is the function set an atlas.hcl is evaluated with: the
// schema evaluator's set with the names this file binds itself overlaid on top.
//
// Writing the set out here as a short list of names makes `atlas.hcl` refuse
// expressions a schema file evaluates -- `join(",", var.schemas)` among them,
// in the block most likely to assemble a list of schemas (stokaro/ptah#1810).
// Sharing the set rather than lengthening a copy is what keeps the two from
// drifting.
//
// The overlay direction is load-bearing: `file` and `fileset` here read the
// PROJECT filesystem, and a shared entry of either name would read some other
// directory while looking entirely correct.
//
// The set holds functions that change the bytes of their argument, such as
// upper, so replacing a secret's bytes in a diagnostic is not enough to hide it.
// The error paths withhold the text of an expression that derives a value from a
// sensitive variable; see [atlasParser.invalidValue].
func atlasProjectFunctions(fsys fs.FS) map[string]function.Function {
	return atlashcl.WithProjectBoundFunctions(
		atlashcl.ProjectFunctions(),
		atlasProjectBoundFunctions(fsys),
	)
}

// atlasProjectBoundFunctions are the functions whose meaning depends on where the
// project file lives; see [atlashcl.ProjectBoundFunctionNames].
func atlasProjectBoundFunctions(fsys fs.FS) map[string]function.Function {
	return map[string]function.Function{
		"file":    atlasFileFunc(fsys),
		"fileset": atlasFilesetFunc(fsys, true),
		"glob":    atlasFilesetFunc(fsys, false),
		"getenv":  atlasGetenvFunc(),
	}
}

// derivedSensitiveVariableIn reports the first sensitive variable an expression
// TRANSFORMS, as opposed to naming directly.
//
// A bare traversal -- `var.secret` -- reaches a message unchanged, which is
// what makes scrubbing sufficient for it. Anything else may have passed the
// value through a function, and a function's output is not something byte
// replacement can find.
func (p atlasParser) derivedSensitiveVariableIn(expr hclsyntax.Expression) (string, bool) {
	if _, bare := expr.(*hclsyntax.ScopeTraversalExpr); bare {
		return "", false
	}
	return p.sensitiveVariableIn(expr)
}

func (p atlasParser) resolveEnvIndices(env atlasEnvBlock) error {
	if p.evaluator == nil {
		return nil
	}
	for _, expr := range atlasBodyExpressions(env.block.Body) {
		if err := p.evaluator.resolveComputedIndices(expr, p.ctx); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) parseDialectDiffAttributes(block *hclsyntax.Block, cfg *Config, d *descriptor.Dialect) error {
	dialect := d.Name
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		if name == "materialize_index" {
			if !d.Atlas.HCL.MergeTreeStorage {
				return fmt.Errorf("%w: %s has no MATERIALIZE INDEX", unsupportedAttr(name, attr), dialect)
			}
			value, err := p.configBoolAttr(name, attr)
			if err != nil {
				return err
			}
			cfg.Diff.MergeTree.MaterializeIndex = value
			continue
		}
		if name != "allow_recreate" {
			if err := p.tolerateUnknownAttr("diff", name, attr); err != nil {
				return err
			}
			continue
		}
		if !d.TableRebuild {
			return fmt.Errorf("%w: Ptah plans no table rebuild for %s", unsupportedAttr(name, attr), dialect)
		}
		value, err := p.configBoolAttr(name, attr)
		if err != nil {
			return err
		}
		if cfg.Diff.AllowRecreate == nil {
			cfg.Diff.AllowRecreate = make(map[string]ConfigBool)
		}
		cfg.Diff.AllowRecreate[dialect] = value
	}
	return nil
}
