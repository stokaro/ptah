package atlas

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascodes"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlasprojectpath"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/remotemigrationdir"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaroot"
)

const (
	atlasConfigFlagName = "config"
	atlasVarFlagName    = "var"
)

type atlasProjectFlagValues struct {
	configPath string
	// configNamed reports that --config (or PTAH_CONFIG) named the project
	// file, as opposed to configPath holding the default ./atlas.hcl.
	configNamed bool
	envName     string
	// emptyEnv is PTAH_ENV when the variable is set but empty or only white
	// space and --env was not typed, and is empty otherwise; emptyEnvValue is
	// its value. See [refuseEmptyAtlasEnv].
	emptyEnv      string
	emptyEnvValue string
	vars          []string
	mergePtahEnv  bool
}

// readsProject reports whether the invocation reads a project file at all.
//
// The pinned community binary reads one only when --env or --config
// names it. Without either, the flags and their defaults are the whole
// configuration: an ./atlas.hcl beside the command is not opened, so its env
// blocks, its top-level blocks and even a syntax error in it change nothing.
// --var supplies values to a file and selects none. Measured with an atlas.hcl
// holding only `env "prod" { url = "sqlite://prod.db" }`:
//
//	migrate apply --dir file://migrations           -> exit 1, required flag "url" not set
//	migrate apply --dir file://migrations --var x=1 -> exit 1, required flag "url" not set
//	migrate apply --dir file://migrations --env ""  -> exit 1, required flag "url" not set
//
// A file that is read is always required: a named --config or --env with no
// file behind it is an error on both binaries.
func (f atlasProjectFlagValues) readsProject() bool {
	return f.configNamed || f.envName != ""
}

type atlasProjectArgValues struct {
	flags      atlasProjectFlagValues
	changed    bool
	envChanged bool
}

type atlasProject struct {
	projectconfig.Config
	root              *pathguard.OpenedDirectory
	migrationDir      atlasargs.LocalDir
	migrationWriteDir atlasargs.LocalDir
	migrationFS       fs.FS
	migrationDisplay  string
	migrationOrigin   string
	migrationVirtual  bool
	// migrationReadOnly marks a migration directory fetched from a registry:
	// there is no local directory to write back to (stokaro/ptah#1210).
	migrationReadOnly bool
	// migrationRefusal is why no verb may use the migration directory; see
	// [projectconfig.MigrationDirectorySource.Refusal].
	migrationRefusal     error
	migrationDirResolved bool
}

// atlasProjectSet owns one rooted project directory and exposes one non-owning
// project view per selected Atlas environment instance. The root is shared so
// dynamic expansion cannot reopen or resolve the same project through a
// different filesystem boundary for each target.
type atlasProjectSet struct {
	projects []atlasProject
	root     *pathguard.OpenedDirectory
}

func (s *atlasProjectSet) Close() error {
	if s == nil || s.root == nil {
		return nil
	}
	err := s.root.Close()
	s.root = nil
	return err
}

type atlasProjectSource struct {
	path string
	raw  []byte
	root *pathguard.OpenedDirectory
}

func (s *atlasProjectSource) Close() error {
	if s == nil || s.root == nil {
		return nil
	}
	err := s.root.Close()
	s.root = nil
	return err
}

func (p *atlasProject) Close() error {
	if p == nil || p.root == nil {
		return nil
	}
	err := p.root.Close()
	p.root = nil
	return err
}

func closeAtlasProject(project *atlasProject, runErr *error) {
	*runErr = errors.Join(*runErr, project.Close())
}

func closeAtlasProjectOnError(project *atlasProject, runErr *error) {
	if *runErr != nil {
		closeAtlasProject(project, runErr)
	}
}

func closeAtlasProjectSet(projects *atlasProjectSet, runErr *error) {
	*runErr = errors.Join(*runErr, projects.Close())
}

func (p atlasProject) localDirWithQuery(raw string) (atlasargs.LocalDir, error) {
	if p.migrationVirtual && p.migrationFS != nil && raw == p.migrationDisplay {
		return p.migrationDir, nil
	}
	if p.root == nil {
		return atlasargs.LocalDir{}, fmt.Errorf("atlas project root is unavailable")
	}
	return atlasProjectConfigLocalDirWithQueryFromBaseDir(raw, p.root.Path())
}

// migrationDirFromProject reports whether atlas.hcl names the migration
// directory of the run, and refuses a dir that comes from --dir, PTAH_DIR or
// the default and names no scheme.
//
// Only such a value still carries its scheme: the project loader strips it. The
// pinned community binary opens the directory first, so `migrate apply`, `set`
// and `status` ask this ahead of a missing --url and of every other bad value.
func migrationDirFromProject(cmd *cobra.Command, loaded bool, project projectconfig.Config, dir string) (bool, error) { //revive:disable-line:flag-parameter loaded says whether project was read at all
	if loaded && !cmd.Flags().Changed("dir") && project.StringValue(projectconfig.StringMigrationDir).Present {
		return true, nil
	}
	return false, atlasargs.RequireDirScheme(dir)
}

// resolveMigrationDirFlag resolves an explicit `--dir` value, and adopts a
// registry reference as this command's virtual migration directory.
//
// An `atlas://` reference has no local path for the verbs to open, so it is
// registered the way a project-file one is: a lazy filesystem, a display value
// that is what the OPERATOR typed, and read-only, which is what makes the
// writing verbs refuse and name the reference rather than create a directory
// called after it.
//
// A local value is untouched and does not become virtual: the identity below
// is what stops an explicit --dir from picking up a project's rendered
// directory merely by spelling its path the same way (stokaro/ptah#1210).
func (p *atlasProject) resolveMigrationDirFlag(
	ctx context.Context,
	raw string,
) (atlasargs.LocalDir, error) {
	if !remotemigrationdir.Names(raw) {
		return atlasargs.ParseLocalDir(raw)
	}
	reference := strings.TrimSpace(raw)
	digest := sha256.Sum256([]byte(reference))
	p.migrationDir = atlasargs.LocalDir{Path: fmt.Sprintf(".ptah-registry-dir-%x", digest)}
	// The selected env's repo block decides where the flag's reference is
	// read from, as it does for one the env's migration.dir names.
	p.migrationFS = remotemigrationdir.Open(ctx, reference, repoStorage(p.Migration.Repo))
	p.migrationDisplay = reference
	p.migrationOrigin = reference
	p.migrationVirtual = true
	p.migrationReadOnly = true
	p.migrationDirResolved = true
	return p.migrationDir, nil
}

// resolveProjectMigrationDir resolves a migration.dir selected from atlas.hcl
// and records that it, rather than an explicit --dir, owns the command's
// migration source. The recorded identity is what lets data.template_dir use
// its immutable rendered filesystem without making an explicit CLI override
// virtual merely because it happens to have the same path spelling.
func (p *atlasProject) resolveProjectMigrationDir(raw string) (atlasargs.LocalDir, error) {
	dir, err := p.localDirWithQuery(raw)
	if err != nil {
		return atlasargs.LocalDir{}, err
	}
	p.migrationDir = dir
	p.migrationDirResolved = true
	return dir, nil
}

func newAtlasProject(cfg projectconfig.Config, root *pathguard.OpenedDirectory) atlasProject {
	project := atlasProject{Config: cfg, root: root}
	migrationDir := cfg.StringValue(projectconfig.StringMigrationDir)
	if !migrationDir.Present {
		return project
	}
	virtual, ok := cfg.MigrationDirectorySource(migrationDir.Value)
	if !ok {
		return project
	}
	digest := sha256.Sum256([]byte(migrationDir.Value))
	project.migrationDir = atlasargs.LocalDir{Path: fmt.Sprintf(".ptah-template-dir-%x", digest)}
	// A read-only source has no local directory to synchronize into, so it gets
	// no write path at all. Joining its display value to the project root would
	// create a directory named after a registry reference and report success
	// while the registry stayed unchanged (stokaro/ptah#1210).
	if !virtual.ReadOnly {
		writePath := virtual.Path
		if root != nil {
			writePath = filepath.Join(root.Path(), filepath.FromSlash(virtual.Path))
			project.migrationWriteDir.AllowedRoot = root.Path()
		}
		project.migrationWriteDir.Path = writePath
	}
	project.migrationReadOnly = virtual.ReadOnly
	project.migrationRefusal = virtual.Refusal
	// The refusal names the registry reference the directory came from, not the
	// in-memory URL it is registered under, which means nothing to the caller.
	project.migrationOrigin = virtual.Path
	project.migrationFS = virtual.FileSystem
	project.migrationDisplay = migrationDir.Value
	project.migrationVirtual = true
	return project
}

func (p *atlasProject) resolveMigrationDirForArgs(
	verb atlasVerb,
	args []string,
) error {
	flags := verb.flags
	migrationDir := p.StringValue(projectconfig.StringMigrationDir)
	if !migrationDir.Present ||
		!atlasFlagRegistered(flags, "dir") ||
		atlasFlagValueSet(flags, args, "dir") {
		return nil
	}
	dir, err := p.resolveProjectMigrationDir(migrationDir.Value)
	if err != nil {
		return fmt.Errorf("atlas.hcl migration.dir: %w", err)
	}
	if len(dir.Query) > 0 {
		switch verb.use {
		case "new", "validate", "hash":
			// resolveAtlasMigrateSource reads the query on this confined path.
			return nil
		}
		return fmt.Errorf("atlas.hcl migration.dir: migration directory URL query parameters are not supported yet")
	}
	return nil
}

func (p atlasProject) localOptions(dir atlasargs.LocalDir) migrationsource.LocalOptions {
	if dir.AllowedRoot != "" && p.root != nil {
		return migrationsource.LocalOptions{Root: p.root}
	}
	return migrationsource.LocalOptions{AllowedRoot: dir.AllowedRoot}
}

func (p atlasProject) captureLocal(dir atlasargs.LocalDir) (migrationsource.LocalSource, error) {
	if p.isVirtualMigrationDir(dir) {
		return migrationsource.CaptureVirtual(p.migrationFS, p.migrationDisplay)
	}
	return migrationsource.CaptureLocal(dir.Path, p.localOptions(dir))
}

func (p atlasProject) openLocal(dir atlasargs.LocalDir) (*migrationsource.LocalDirectory, error) {
	if p.isVirtualMigrationDir(dir) {
		return migrationsource.OpenVirtual(p.migrationFS, p.migrationDisplay), nil
	}
	return migrationsource.OpenLocal(dir.Path, p.localOptions(dir))
}

func (p atlasProject) statLocalDir(dir atlasargs.LocalDir) (fs.FileInfo, error) {
	if p.isVirtualMigrationDir(dir) {
		return fs.Stat(p.migrationFS, ".")
	}
	if dir.AllowedRoot == "" || p.root == nil {
		return os.Stat(dir.Path)
	}
	opened, err := p.root.OpenDirectory(dir.Path)
	if err != nil {
		return nil, err
	}
	info, statErr := opened.Stat(".")
	closeErr := opened.Close()
	return info, errors.Join(statErr, closeErr)
}

func (p atlasProject) isVirtualMigrationDir(dir atlasargs.LocalDir) bool {
	return p.migrationDirResolved &&
		p.migrationVirtual &&
		p.migrationFS != nil &&
		dir.Path == p.migrationDir.Path
}

func (p atlasProject) writeLocalDir(dir atlasargs.LocalDir) atlasargs.LocalDir {
	if p.isVirtualMigrationDir(dir) && p.migrationWriteDir.Path != "" {
		return p.migrationWriteDir
	}
	return dir
}

// refuseWriteToReadOnlyMigrationDir stops a writing verb whose migration
// directory came from a registry.
//
// Without it the verb writes nowhere and exits 0: the directory has no local
// path, so the writer is handed the unresolved one and produces nothing, while
// the operator is told the command succeeded and the registry is untouched
// (stokaro/ptah#1210).
func (p atlasProject) refuseWriteToReadOnlyMigrationDir(dir atlasargs.LocalDir, verb string) error {
	if !p.isVirtualMigrationDir(dir) || !p.migrationReadOnly {
		return nil
	}
	if p.migrationRefusal != nil {
		// The directory is refused outright, so a writing verb answers as a
		// reading verb does rather than about a registry.
		return p.migrationRefusal
	}
	return fmt.Errorf(
		"%s writes to the migration directory, and %s came from a registry, which Ptah reads and does not write "+
			"back to; write to a local directory and publish it with `ptah migrations push`",
		verb, p.migrationOrigin)
}

func (p atlasProject) replaySource(dir atlasargs.LocalDir) fs.FS {
	if p.isVirtualMigrationDir(dir) {
		return p.migrationFS
	}
	return nil
}

func registerAtlasProjectFlags(flags *pflag.FlagSet, target *atlasProjectFlagValues) {
	if flags.Lookup(atlasConfigFlagName) == nil {
		// Registered as [atlasConfigValue] rather than as a plain string so a
		// selection naming more than one file is refused by name. See the type.
		target.configPath = "file://" + projectconfig.AtlasFileName
		flags.VarP(
			newAtlasConfigValue(&target.configPath), atlasConfigFlagName, "c",
			"select config (project) file using URL format",
		)
	}
	// --var is registered before --env, and the order is load-bearing:
	// dbcli.RegisterEnvFlag also registers --var (idempotently), so letting it
	// run first would leave this surface with the native flag — unbound to
	// target.vars and carrying the native help text where Atlas's belongs.
	// TestCompatVarFlagKeepsAtlasUsage fails if this order is swapped.
	// Registered as [atlasVarValue] rather than as a plain string array so the
	// help line carries the pinned binary's own placeholder,
	// `--var <name>=<value>`, which the conformance cli-surface tier asserts.
	// The value only renders and collects; the syntax rule is
	// [validateAtlasVarFlagValue].
	if flags.Lookup(atlasVarFlagName) == nil {
		flags.Var(newAtlasVarValue(&target.vars), atlasVarFlagName, "input variables")
	}
	if flags.Lookup(dbcli.EnvFlagName) == nil {
		dbcli.RegisterEnvFlag(flags, &target.envName)
	}
}

func openAtlasProjectWithPolicy(
	ctx context.Context,
	flags atlasProjectFlagValues,
	policy atlascompatpolicy.Policy,
	verb string,
) (atlasProject, bool, error) {
	source, loaded, err := openAtlasProjectSource(flags)
	if err != nil || !loaded {
		return atlasProject{}, loaded, err
	}
	cfg, err := projectconfig.ParseAtlasFSWithOptions(
		source.raw,
		source.path,
		source.root.FS(),
		atlasProjectLoadOptions(ctx, flags, policy, verb),
	)
	if err != nil {
		return atlasProject{}, false, errors.Join(err, source.Close())
	}
	root := source.root
	source.root = nil
	return newAtlasProject(cfg, root), true, nil
}

func openAtlasProjectsWithPolicy(
	ctx context.Context,
	flags atlasProjectFlagValues,
	policy atlascompatpolicy.Policy,
) (atlasProjectSet, bool, error) {
	source, loaded, err := openAtlasProjectSource(flags)
	if err != nil || !loaded {
		return atlasProjectSet{}, loaded, err
	}
	configs, err := projectconfig.ParseAtlasFSCollectionWithOptions(
		source.raw,
		source.path,
		source.root.FS(),
		// No verb: this is the COLLECTION load, which never reaches the
		// singular refusal that names one.
		atlasProjectLoadOptions(ctx, flags, policy, ""),
	)
	if err != nil {
		return atlasProjectSet{}, false, errors.Join(err, source.Close())
	}
	projects := make([]atlasProject, 0, len(configs))
	for _, cfg := range configs {
		projects = append(projects, newAtlasProject(cfg, source.root))
	}
	root := source.root
	source.root = nil
	return atlasProjectSet{projects: projects, root: root}, true, nil
}

func atlasProjectLoadOptions(
	ctx context.Context,
	flags atlasProjectFlagValues,
	policy atlascompatpolicy.Policy,
	verb string,
) projectconfig.AtlasLoadOptions {
	return projectconfig.AtlasLoadOptions{
		IgnoreTests: policy.IsStrictCE(),
		Context:     ctx,
		// The community binary selects an env only by name, and so does the
		// loader: a --config with no --env reads the file's top-level blocks
		// and evaluates no env, however many the file declares. Measured, a
		// lone `env "prod" { url = nosuch() }` named this way exits 0.
		EnvName:              flags.envName,
		Vars:                 flags.vars,
		AllowUnmatchedEnv:    flags.mergePtahEnv,
		RequireEnv:           true,
		RejectListMapForEach: policy.IsStrictCE(),
		// The pinned community binary has no handler for this data source and
		// refuses a project that declares one, referenced or not.
		RejectCompositeSchema: policy.IsStrictCE(),
		// The community binary refuses this data source when an env it
		// selects evaluates one; the default surface runs its program, as
		// Atlas does.
		RejectExternalSchema: policy.IsStrictCE(),
		// The pinned community binary has no handler for this data source and
		// refuses a project that declares one, referenced or not; the default
		// surface mints the token from the Azure default credential chain.
		RejectAzureDBToken:            policy.IsStrictCE(),
		RejectDatabricksLakebaseToken: policy.IsStrictCE(),
		// The community binary reads no docker block; the default surface
		// starts the one a selected env references (stokaro/ptah#4041).
		IgnoreDockerBlocks: policy.IsStrictCE(),
		// The community binary plans no table rebuild, so it applies no
		// allow_recreate under any label.
		IgnoreDialectDiffBlocks: policy.IsStrictCE(),
		// The community binary reads only `name` from a migration repo
		// block; the default surface reads the storage `url` and `backup`
		// name for an atlas:// migration directory.
		IgnoreRepoStorage:         policy.IsStrictCE(),
		StrictSensitiveMode:       policy.IsStrictCE(),
		RejectCloudDatabases:      policy.IsStrictCE(),
		StrictLint:                policy.IsStrictCE(),
		RejectBareTxMode:          policy.IsStrictCE(),
		ResolveLintCheck:          atlascodes.NamesFor,
		IgnoreVersionedExtensions: policy.IsStrictCE(),
		// The community binary reads a migration directory from a local
		// path or atlas:// only; the default surface pulls an oci://,
		// s3://, gs:// or azureblob:// one.
		RejectArtifactMigrationDir: policy.IsStrictCE(),
		// So a refusal about a for_each env names the command the operator
		// ran (stokaro/ptah#1696). Empty where no command is in scope, which
		// leaves the sentence general rather than wrong.
		Verb: verb,
	}
}

// openAtlasProjectSource reads the project file for one command, and reports
// `false` when the invocation names no project file. See
// [atlasProjectFlagValues.readsProject].
//
// The environment is refused FIRST, before the path is even spelled, and that
// ordering is the point. This function is the compatibility adapter's own
// project-load boundary: it opens atlas.hcl itself and short-circuits on a
// missing file, so the missing-file arm reaches neither
// [projectconfig.LoadAtlasFileCollectionWithOptions] nor
// [projectconfig.ParseAtlasFSCollectionWithOptions], where the same refusal
// lives. Measured on ptah-compat with `PTAH_ATLAS_IGNORE_ENV_SCHEMAS` exported
// empty, running `schema inspect --url sqlite://probe.db`: in a directory
// holding an atlas.hcl it exits 1 naming the variable, and in a directory
// holding none it exited 0 and described the database. A boolean `PTAH_*`
// variable is a property of the environment, so the presence of a file it says
// nothing about may not choose the answer.
func openAtlasProjectSource(flags atlasProjectFlagValues) (atlasProjectSource, bool, error) {
	if err := projectconfig.ValidateAtlasEnvironmentVariables(); err != nil {
		return atlasProjectSource{}, false, err
	}
	if !flags.readsProject() {
		return atlasProjectSource{}, false, nil
	}
	path, err := atlasConfigPathValue(flags.configPath)
	if err != nil {
		return atlasProjectSource{}, false, err
	}
	source, err := readAtlasProjectSource(path)
	return source, err == nil, err
}

// readAtlasProjectSource reads the project file at path through a handle on
// its directory. The caller owns the handle.
func readAtlasProjectSource(path string) (atlasProjectSource, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return atlasProjectSource{}, fmt.Errorf("resolve atlas config path %s: %w", path, err)
	}
	root, err := pathguard.OpenDirectory(filepath.Dir(absolute))
	if err != nil {
		return atlasProjectSource{}, fmt.Errorf("open atlas config directory %s: %w", filepath.Dir(path), err)
	}
	raw, err := atlasprojectpath.ReadProjectFile(root.FS(), filepath.Base(absolute))
	if err != nil {
		return atlasProjectSource{}, errors.Join(
			fmt.Errorf("failed to read atlas config %s: %w", path, err),
			root.Close(),
		)
	}
	return atlasProjectSource{path: path, raw: raw, root: root}, nil
}

// openMergedProjectConfigWithPolicy opens the project file and merges the
// ./ptah.yaml settings under it, for a forwarded native command that consumes
// project configuration itself.
//
// ptah.yaml is read only when --env names an environment. The community binary
// reads no ptah.yaml, and without --env its top-level settings, a `url` among
// them, would reach a command whose flags named no database.
func openMergedProjectConfigWithPolicy(
	ctx context.Context,
	flags atlasProjectFlagValues,
	policy atlascompatpolicy.Policy,
	verbPath string,
) (selectedAtlasProject, error) {
	flags.mergePtahEnv = true
	project, loaded, err := openAtlasProjectWithPolicy(ctx, flags, policy, verbPath)
	if err != nil || !loaded {
		return selectedAtlasProject{}, err
	}
	if flags.envName == "" {
		return selectedAtlasProject{project: project, targetConfig: project.Config, loaded: true}, nil
	}
	ptah, err := projectconfig.LoadPtahForAtlas(projectconfig.PtahFileName, flags.envName, project.Config)
	if err != nil {
		closeErr := project.Close()
		return selectedAtlasProject{}, errors.Join(err, closeErr)
	}
	return selectedAtlasProject{
		project:      project,
		targetConfig: projectconfig.Merge(ptah, project.Config),
		loaded:       true,
	}, nil
}

// atlasConfigPathValue returns the path a --config value names. A file:// URL
// is percent-decoded, as the other flags that take one decode it, and a path
// without a scheme is the name as it is on disk.
func atlasConfigPathValue(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("--config must not be empty")
	}
	if escaped, found := fileurl.Cut(value); found {
		if strings.TrimSpace(escaped) == "" {
			return "", fmt.Errorf("--config must not be empty")
		}
		path, err := url.PathUnescape(escaped)
		if err != nil {
			return "", fmt.Errorf("decode --config URL %q: it holds a %% that starts no escape; "+
				"write a %% of the name as %%25, or give the path without file://", value)
		}
		return path, nil
	}
	if strings.Contains(value, "://") {
		return "", fmt.Errorf("unsupported atlas --config URL %q: only local file:// config files are supported", value)
	}
	return value, nil
}

func atlasProjectConfigSchemaURLs(cmd *cobra.Command, raw []string) ([]string, error) {
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return nil, err
	}
	return atlasProjectConfigSchemaURLsFromFlags(flags, raw)
}

func atlasProjectConfigLocalDirWithQueryFromBaseDir(
	raw,
	baseDir string,
) (atlasargs.LocalDir, error) {
	path, query, err := atlasprojectpath.LocalDirWithQuery(raw, baseDir)
	if err != nil {
		return atlasargs.LocalDir{}, err
	}
	return atlasargs.LocalDir{
		Path:        path,
		Query:       query,
		AllowedRoot: baseDir,
	}, nil
}

func atlasProjectConfigSchemaURLsFromFlags(flags atlasProjectFlagValues, raw []string) ([]string, error) {
	baseDir, err := atlasProjectConfigBaseDir(flags)
	if err != nil {
		return nil, err
	}
	return atlasprojectpath.SchemaFileURLs(raw, baseDir)
}

func atlasProjectConfigBaseDir(flags atlasProjectFlagValues) (string, error) {
	configPath, err := atlasConfigPathValue(flags.configPath)
	if err != nil {
		return "", err
	}
	return filepath.Dir(configPath), nil
}

// atlasRowFileRoots bounds the row files a desired state may make a compatibility
// command read: the working directory, as on the native surface, and the directory
// holding atlas.hcl, which is what the schema sources it names are relative to. A
// --config from another directory would otherwise refuse the rows beside the
// schema it selected.
//
// A --config this cannot read leaves the working directory alone. The command
// reports that value itself, and reading it here would only change which error
// the operator sees.
func atlasRowFileRoots(cmd *cobra.Command) []string {
	roots := schemaroot.Of(nil)
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return roots
	}
	baseDir, err := atlasProjectConfigBaseDir(flags)
	if err != nil {
		return roots
	}
	return append(roots, schemaroot.Of([]string{baseDir})...)
}

func loadAtlasProjectConfigForCommand(cmd *cobra.Command) (projectconfig.Config, bool, error) {
	project, loaded, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return projectconfig.Config{}, false, err
	}
	closeErr := project.Close()
	return project.Config, loaded, closeErr
}

func openAtlasProjectForCommand(cmd *cobra.Command) (atlasProject, bool, error) {
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return atlasProject{}, false, err
	}
	project, loaded, err := openAtlasProjectWithPolicy(
		cmd.Context(),
		flags,
		atlasCompatibilityPolicy(cmd),
		cmd.CommandPath(),
	)
	if err != nil {
		return atlasProject{}, false, err
	}
	if loaded {
		if err := atlasCompatibilityPolicy(cmd).ValidateProjectConfig(project.Config); err != nil {
			return atlasProject{}, false, errors.Join(err, project.Close())
		}
		if err := dbcli.ReportIgnoredAtlasConstructs(cmd.Context(), cmd.ErrOrStderr(), project.Config); err != nil {
			return atlasProject{}, false, errors.Join(err, project.Close())
		}
	}
	return project, loaded, nil
}

func openAtlasProjectsForCommand(cmd *cobra.Command) (atlasProjectSet, bool, error) {
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return atlasProjectSet{}, false, err
	}
	projects, loaded, err := openAtlasProjectsWithPolicy(
		cmd.Context(),
		flags,
		atlasCompatibilityPolicy(cmd),
	)
	if err != nil {
		return atlasProjectSet{}, false, err
	}
	if loaded && len(projects.projects) > 0 {
		policy := atlasCompatibilityPolicy(cmd)
		for _, project := range projects.projects {
			if err := policy.ValidateProjectConfig(project.Config); err != nil {
				return atlasProjectSet{}, false, errors.Join(err, projects.Close())
			}
		}
		if err := dbcli.ReportIgnoredAtlasConstructs(cmd.Context(), cmd.ErrOrStderr(), projects.projects[0].Config); err != nil {
			return atlasProjectSet{}, false, errors.Join(err, projects.Close())
		}
	}
	return projects, loaded, nil
}

func atlasProjectFlagsFromCommand(cmd *cobra.Command) (atlasProjectFlagValues, bool, error) {
	if err := refreshAtlasProjectFlagEnvironment(cmd); err != nil {
		return atlasProjectFlagValues{}, false, err
	}
	flags := atlasProjectFlagValues{configPath: "file://" + projectconfig.AtlasFileName}
	changed := false
	if flag := cmd.Flags().Lookup(atlasConfigFlagName); flag != nil {
		flags.configPath = flag.Value.String()
		flags.configNamed = flag.Changed
		changed = changed || flag.Changed
	}
	if flag := cmd.Flags().Lookup(dbcli.EnvFlagName); flag != nil {
		flags.envName = flag.Value.String()
		changed = changed || flag.Changed
		if !flag.Changed {
			flags.emptyEnv, flags.emptyEnvValue = emptyAtlasEnvVariable()
		}
	}
	// --var deliberately does NOT contribute to `changed`: it supplies values
	// to a project file and selects none, so it neither requires nor opens one
	// (see [atlasProjectFlagValues.readsProject]). Measured on the pinned
	// Atlas community binary v1.3.0 in a directory holding no atlas.hcl:
	//
	//	schema diff --from file://empty.hcl --to file://v.hcl --var status=live
	//	  -> exit 0, DEFAULT 'live'
	//
	// The values are still carried below, so a file that --env or --config
	// names gets them, and so do the HCL schema files the command loads.
	values, err := atlasVarFlagValues(cmd)
	if err != nil {
		return atlasProjectFlagValues{}, false, err
	}
	flags.vars = values
	return flags, changed, nil
}

// atlasVarFlagValues reads --var, which the Atlas-compatible commands hand both
// to the project config and to the HCL schema files they load.
//
// It re-checks the syntax rather than trusting the caller. Every value cobra
// parsed has already been through [validateAtlasVarFlagsOnCommand], but a value
// [refreshAtlasProjectFlagEnvironment] lifted out of `PTAH_VAR` arrives here
// first: that runs inside the verb, after every PreRunE has returned.
func atlasVarFlagValues(cmd *cobra.Command) ([]string, error) {
	flag := cmd.Flags().Lookup(atlasVarFlagName)
	if flag == nil {
		return nil, nil
	}
	values, err := atlasVarFlagRawValues(flag)
	if err != nil {
		return nil, err
	}
	for _, value := range values {
		if err := validateAtlasVarValue(cmd, value); err != nil {
			return nil, err
		}
	}
	return values, nil
}

// atlasVarFlagSpelling is the flag name the pinned binary quotes in its own
// refusal. pflag wraps a flag value parser's failure as
// `invalid argument %q for %q flag: %v`, and that binary's --var is such a
// value, so the wording below is that wrapper reproduced rather than invented.
const atlasVarFlagSpelling = "--" + atlasVarFlagName

// validateAtlasVarFlagValue refuses a --var value whose syntax the pinned Atlas
// community binary refuses, at the point the value is READ rather than
// at the point a project file consumes it.
//
// Where the check runs is the whole point. That binary parses --var while
// parsing flags, before it looks for an atlas.hcl, so a malformed value is
// refused with no project file in sight. Ptah checked it only inside
// config/projectconfig and internal/atlashcl, both of which run after a project
// file has been found, so `--var foo` in a directory with no atlas.hcl was
// accepted -- and on `migrate new` it wrote a migration directory, a migration
// file and an atlas.sum on an argv the pinned binary refuses without touching
// the disk (stokaro/ptah#1241).
//
// Measured on 2026-08-08 in a directory holding a hashed ./migrations and no
// atlas.hcl, each cell's exit status read on a line of its own:
//
//	--var foo      exit 1  invalid argument "foo" for "--var" flag: variables must be format as key=value, got: "foo"
//	--var=foo      exit 1  the same message
//	--var a=1      exit 0
//	--var a=1,b    exit 1  ... got: "b"      (the value is CSV, and each field is checked)
//	--var ""       exit 1  invalid argument "" for "--var" flag: EOF
//	--var a="b     exit 1  invalid argument "a=\"b" for "--var" flag: parse error on line 1, column 3: bare " in non-quoted-field
//	--var =v       exit 0
//
// The last row is why this tests for the separator alone and not for a
// non-empty name: that binary accepts `=v`. config/projectconfig still refuses
// an empty name later, where a project file is actually being evaluated, and
// stays stricter there deliberately.
func validateAtlasVarFlagValue(raw string) error {
	err := atlasVarSyntaxError(raw)
	if err == nil {
		return nil
	}
	return fmt.Errorf("invalid argument %q for %q flag: %w", raw, atlasVarFlagSpelling, err)
}

// atlasVarSyntaxError returns why the pinned binary refuses raw, or nil when it
// accepts it. It is the INNER error only: on that binary --var is a pflag value,
// so pflag adds the `invalid argument %q for %q flag: %v` wrapper around
// whatever its value parser returned, and [validateAtlasVarFlagValue] is that
// wrapper reproduced. Keeping the two apart is what lets the wrapped message and
// the raw rule be one rule rather than two strings that have to agree.
//
// The CSV reader is not decoration: that binary splits a --var value as CSV and
// checks each field, so `--var a=1,b` is refused naming `b`, an empty --var
// fails with `EOF`, and a --var carrying an unbalanced quote fails with the
// reader's own parse error. All three are in [validateAtlasVarFlagValue]'s
// measured table.
func atlasVarSyntaxError(raw string) error {
	values, err := csv.NewReader(strings.NewReader(raw)).Read()
	if err != nil {
		return err
	}
	for _, value := range values {
		if strings.Contains(value, "=") {
			continue
		}
		return fmt.Errorf("variables must be format as key=value, got: %q", value)
	}
	return nil
}

// validateAtlasVarFlagsOnCommand refuses every malformed --var value cobra
// parsed for cmd.
//
// It is the tree-wide gate, and it exists because per-consumer checking left
// holes. --var is registered once, on the PersistentFlags of the `schema` and
// `migrate` groups, so EVERY descendant accepts it -- but the syntax was checked
// only where a consumer asked for the values, through [atlasVarFlagValues] or
// through [extractAtlasProjectArgs]. Four commands ask for them nowhere and so
// checked nothing. Measured on 2026-08-08 against the pinned Atlas community
// binary v1.3.0, each cell in its own directory with the exit status read on a
// line of its own after a redirect:
//
//	schema fmt --var foo                     that binary 1, ptah-compat 0 (and it reformatted a.hcl)
//	migrate import --from … --to … --var foo  that binary 1 writing NOTHING,
//	                                         ptah-compat 0 CREATING ./dst, two
//	                                         migration files and an atlas.sum
//	schema --var foo                         that binary 1, ptah-compat 0 (group help)
//	migrate --var foo                        that binary 1, ptah-compat 0 (group help)
//
// The gate runs from the PreRunE that [wrapAtlasProjectFlagReset] installs on
// every descendant of both groups, which is the one hook a verb cannot opt out
// of by not consuming the flag. That binary refuses the value while PARSING
// flags, one step earlier, and the step between the two is cobra's positional
// check: an argv carrying both a bad positional and a malformed --var is
// answered here by the positional and there by the flag. Both exit 1, so the
// order cannot make this surface the looser one.
//
// A pflag value whose Set refuses would land on that binary's exact step, and
// was rejected with a measurement rather than on taste: a registered value that
// does not implement [pflag.SliceValue] drops out of that branch of
// [resetAtlasProjectFlags], whose fallback appends flag.DefValue instead of
// clearing -- measured, `[a=1]` became `[a=1,[]]` -- so `--var` would leak and
// grow across Execute calls on a reused root, with the error discarded. The
// flag IS registered as a value, [atlasVarValue], for the help placeholder the
// cli-surface tier asserts; that value implements [pflag.SliceValue] so the
// reset still clears it, and it deliberately does not refuse in Set, so the
// rule stays here where the CSV semantics live.
func validateAtlasVarFlagsOnCommand(cmd *cobra.Command) error {
	flag := cmd.Flags().Lookup(atlasVarFlagName)
	if flag == nil {
		return nil
	}
	values, err := atlasVarFlagRawValues(flag)
	if err != nil {
		return err
	}
	for _, value := range values {
		if err := validateAtlasVarValue(cmd, value); err != nil {
			return err
		}
	}
	return nil
}

// emptyAtlasEnvVariable returns PTAH_ENV and its value when it is set but
// empty or only white space, which [refreshAtlasProjectFlagEnvironment] leaves
// off the flag, and "" otherwise.
func emptyAtlasEnvVariable() (name, value string) {
	name = cmdflags.EnvName("PTAH", dbcli.EnvFlagName)
	if value, ok := os.LookupEnv(name); ok && strings.TrimSpace(value) == "" {
		return name, value
	}
	return "", ""
}

// refuseEmptyAtlasEnv refuses an empty PTAH_ENV beside a project file that
// declares envs, as the native commands do; see [dbcli.RefuseEmptyProjectEnv].
// Read as unset, the variable selects no env, and this surface then reads no
// project file at all: a run meant for an env whose revisions_schema names its
// history reads the default one and reports every migration pending.
//
// Every command of the schema, migrate and script groups that parses its own flags
// asks before its own pre-run, in [wrapAtlasProjectFlagReset]; a forwarding
// command reads --env out of its arguments and asks in
// [resolveAtlasProjectArgs]. Either way the refusal comes before the command
// looks at anything else, so it is the same whether or not the run would have
// failed later for a value the env was meant to give.
//
// The file is the one --config names, or ./atlas.hcl. Its env blocks are listed
// without evaluating it ([projectconfig.DeclaredAtlasEnvs]), since a run that
// selects no env does not read the file and must not run what it names. A
// missing file is not one the env could select from, and nothing is refused.
// Neither is a run beside a link Ptah does not follow, where the file it points
// at declares no env.
func refuseEmptyAtlasEnv(flags atlasProjectFlagValues) error {
	if flags.emptyEnv == "" || flags.envName != "" {
		return nil
	}
	path, err := atlasConfigPathValue(flags.configPath)
	if err != nil {
		return err
	}
	source, err := readAtlasProjectSource(path)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, atlasprojectpath.ErrLinkNotFollowed) && linkedFileDeclaresNoEnv(path) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := source.root.Close(); err != nil {
		return fmt.Errorf("close atlas config directory %s: %w", filepath.Dir(path), err)
	}
	declared, err := projectconfig.DeclaredAtlasEnvs(source.raw, path)
	if err != nil {
		return dbcli.UnreadableProjectEnvError(flags.emptyEnv, flags.emptyEnvValue, path, err)
	}
	if len(declared) == 0 {
		return nil
	}
	return dbcli.EmptyProjectEnvError(flags.emptyEnv, flags.emptyEnvValue, declared)
}

// linkedFileDeclaresNoEnv reports whether the file behind path, a link the
// project load refuses, is missing or declares no env. It reads the file for
// this answer alone: the caller reports the link, and nothing the file holds.
func linkedFileDeclaresNoEnv(path string) bool {
	raw, err := os.ReadFile(path) // #nosec G304 -- the project file this run would read, by the path --config names
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	declared, err := projectconfig.DeclaredAtlasEnvs(raw, path)
	return err == nil && len(declared) == 0
}

// refuseEmptyAtlasEnvOnCommand is [refuseEmptyAtlasEnv] over the flags cmd
// parsed. A forwarding command parses none: its --env is still in its
// arguments, so reading the flag set would refuse a run that types one, and
// [resolveAtlasProjectArgs] asks instead.
func refuseEmptyAtlasEnvOnCommand(cmd *cobra.Command) error {
	if cmd.DisableFlagParsing {
		return nil
	}
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return err
	}
	return refuseEmptyAtlasEnv(flags)
}

// resolveAtlasProjectArgs reads the project selection of a forwarding command:
// the flags cmd inherited, merged with --config, --env and --var read out of
// args, and the arguments left. It refuses an empty PTAH_ENV the merged
// selection leaves in place, as [refuseEmptyAtlasEnvOnCommand] does for a
// command that parses its own flags.
func resolveAtlasProjectArgs(cmd *cobra.Command, args []string) (atlasProjectArgValues, []string, error) {
	parentFlags, parentChanged, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return atlasProjectArgValues{}, nil, err
	}
	project, remaining, err := extractAtlasProjectArgs(args)
	if err != nil {
		return atlasProjectArgValues{}, nil, err
	}
	project = mergeAtlasProjectArgs(atlasProjectArgValues{flags: parentFlags, changed: parentChanged}, project)
	if err := refuseEmptyAtlasEnv(project.flags); err != nil {
		return atlasProjectArgValues{}, nil, err
	}
	return project, remaining, nil
}

func refreshAtlasProjectFlagEnvironment(cmd *cobra.Command) error {
	for _, name := range []string{atlasConfigFlagName, dbcli.EnvFlagName, atlasVarFlagName} {
		flag := cmd.Flags().Lookup(name)
		if flag == nil || flag.Changed {
			continue
		}
		value, ok := os.LookupEnv(cmdflags.EnvName("PTAH", name))
		// No env has a blank name, so a blank PTAH_ENV is left off the flag as
		// the empty one is, and [refuseEmptyAtlasEnv] refuses it.
		if !ok || value == "" || (name == dbcli.EnvFlagName && strings.TrimSpace(value) == "") {
			continue
		}
		if name == atlasVarFlagName {
			if err := validateAtlasVarEnvironment(value); err != nil {
				return err
			}
		}
		if err := cmd.Flags().Set(name, value); err != nil {
			return fmt.Errorf("apply %s: %w", cmdflags.EnvName("PTAH", name), err)
		}
	}
	return nil
}

// validateAtlasVarValue refuses a malformed value of cmd's --var in the words
// for where it came from: the command line, or PTAH_VAR that the binding of the
// environment put on the flag.
func validateAtlasVarValue(cmd *cobra.Command, value string) error {
	if _, applied := cmdflags.AppliedEnvName(cmd.Flags(), atlasVarFlagName); applied {
		return validateAtlasVarEnvironment(value)
	}
	return validateAtlasVarFlagValue(value)
}

// validateAtlasVarEnvironment refuses a value of PTAH_VAR that
// [validateAtlasVarFlagValue] refuses as one of --var. That wording repeats the
// value, as the pinned binary's own --var does, and a variable of the
// environment is where a secret is kept out of the command line. So this one
// names PTAH_VAR and what is wrong with it, and none of the value.
func validateAtlasVarEnvironment(raw string) error {
	if atlasVarSyntaxError(raw) == nil {
		return nil
	}
	_, err := atlashcl.ParseVarOverrides([]string{raw})
	return fmt.Errorf("%s: %w", cmdflags.EnvName("PTAH", atlasVarFlagName), err)
}

func installAtlasProjectFlagResetTree(group *cobra.Command) {
	wrapAtlasProjectFlagReset(group, group)
	for _, child := range group.Commands() {
		installAtlasProjectFlagResetSubtree(child, group)
	}
}

func installAtlasProjectFlagResetSubtree(cmd, group *cobra.Command) {
	wrapAtlasProjectFlagReset(cmd, group)
	for _, child := range cmd.Commands() {
		installAtlasProjectFlagResetSubtree(child, group)
	}
}

func wrapAtlasProjectFlagReset(cmd, group *cobra.Command) {
	validateArgs := cmd.Args
	cmd.Args = func(cmd *cobra.Command, args []string) error {
		// Cobra retains a child command's first context when a root command is
		// reused. Refresh it before validation so each ExecuteContext call
		// reaches direct commands as well as adapter-backed commands.
		cmd.SetContext(cmd.Root().Context())
		if validateArgs == nil {
			return nil
		}
		err := validateArgs(cmd, args)
		if err != nil {
			resetAtlasExecutionFlags(cmd, group)
		}
		return err
	}
	if persistentPreRunE := cmd.PersistentPreRunE; persistentPreRunE != nil {
		cmd.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
			err := persistentPreRunE(cmd, args)
			if err != nil {
				resetAtlasExecutionFlags(cmd, group)
			}
			return err
		}
	}
	preRunE := cmd.PreRunE
	preRun := cmd.PreRun
	cmd.PreRun = nil
	cmd.PreRunE = func(cmd *cobra.Command, args []string) error {
		// Before the verb's own PreRunE, so a malformed --var cannot reach any
		// work the verb does there either. See validateAtlasVarFlagsOnCommand:
		// this PreRunE is installed on every descendant of both groups, which is
		// what makes it the one place the check covers the verbs that never
		// consume the flag.
		if err := validateAtlasVarFlagsOnCommand(cmd); err != nil {
			resetAtlasExecutionFlags(cmd, group)
			// Through cmdutil.Fail, like every other refusal on this surface, so
			// the diagnostic reaches the COMMAND's writer rather than only the
			// process's stderr. A caller embedding the tree and reading
			// cmd.SetErr sees the refusal either way, and the printed bytes stay
			// the one line the pinned binary prints.
			return cmdutil.Fail(cmd, err)
		}
		if err := refuseEmptyAtlasEnvOnCommand(cmd); err != nil {
			resetAtlasExecutionFlags(cmd, group)
			return cmdutil.Fail(cmd, err)
		}
		if preRunE != nil {
			if err := preRunE(cmd, args); err != nil {
				resetAtlasExecutionFlags(cmd, group)
				return err
			}
		} else if preRun != nil {
			preRun(cmd, args)
		}
		if err := cmd.ValidateRequiredFlags(); err != nil {
			resetAtlasExecutionFlags(cmd, group)
			return err
		}
		if err := cmd.ValidateFlagGroups(); err != nil {
			resetAtlasExecutionFlags(cmd, group)
			return err
		}
		return nil
	}
	if runE := cmd.RunE; runE != nil {
		cmd.RunE = func(cmd *cobra.Command, args []string) error {
			defer resetAtlasExecutionFlags(cmd, group)
			return runE(cmd, args)
		}
	}
	if run := cmd.Run; run != nil {
		cmd.Run = func(cmd *cobra.Command, args []string) {
			defer resetAtlasExecutionFlags(cmd, group)
			run(cmd, args)
		}
	}
	help := cmd.HelpFunc()
	cmd.SetHelpFunc(func(cmd *cobra.Command, args []string) {
		defer resetAtlasExecutionFlags(cmd, group)
		help(cmd, args)
	})
	flagError := cmd.FlagErrorFunc()
	cmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		defer resetAtlasExecutionFlags(cmd, group)
		return flagError(cmd, err)
	})
}

func resetAtlasExecutionFlags(cmd, group *cobra.Command) {
	resetAtlasProjectFlags(group)
	cmd.LocalNonPersistentFlags().VisitAll(func(flag *pflag.Flag) {
		if value, ok := flag.Value.(pflag.SliceValue); ok {
			_ = value.Replace(nil)
		} else {
			_ = flag.Value.Set(flag.DefValue)
		}
		flag.Changed = false
	})
}

func installAtlasProjectFlagResetRoot(root *cobra.Command, groups ...*cobra.Command) {
	resetGroups := func() {
		for _, group := range groups {
			resetAtlasProjectFlags(group)
		}
	}
	rootArgs := root.Args
	root.Args = func(cmd *cobra.Command, args []string) error {
		err := rootArgs(cmd, args)
		if err != nil {
			resetGroups()
		}
		return err
	}
	rootHelp := root.HelpFunc()
	root.SetHelpFunc(func(cmd *cobra.Command, args []string) {
		defer resetGroups()
		rootHelp(cmd, args)
	})
	rootFlagError := root.FlagErrorFunc()
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		defer resetGroups()
		return rootFlagError(cmd, err)
	})
	if runE := root.RunE; runE != nil {
		root.RunE = func(cmd *cobra.Command, args []string) error {
			defer resetGroups()
			return runE(cmd, args)
		}
	}
	if run := root.Run; run != nil {
		root.Run = func(cmd *cobra.Command, args []string) {
			defer resetGroups()
			run(cmd, args)
		}
	}
	// Generated commands such as __complete do not pass through the wrapped
	// static tree, so successful child execution needs the same cleanup.
	persistentPostRunE := root.PersistentPostRunE
	persistentPostRun := root.PersistentPostRun
	root.PersistentPostRun = nil
	root.PersistentPostRunE = func(cmd *cobra.Command, args []string) error {
		defer resetGroups()
		if persistentPostRunE != nil {
			return persistentPostRunE(cmd, args)
		}
		if persistentPostRun != nil {
			persistentPostRun(cmd, args)
		}
		return nil
	}
}

func resetAtlasProjectFlags(group *cobra.Command) {
	for _, name := range []string{atlasConfigFlagName, dbcli.EnvFlagName, atlasVarFlagName} {
		flag := group.PersistentFlags().Lookup(name)
		if flag == nil {
			continue
		}
		if value, ok := flag.Value.(pflag.SliceValue); ok {
			_ = value.Replace(nil)
		} else {
			_ = flag.Value.Set(flag.DefValue)
		}
		flag.Changed = false
	}
}

//nolint:gocognit // Each accepted flag consumes a different number of arguments.
func extractAtlasProjectArgs(args []string) (atlasProjectArgValues, []string, error) {
	project := atlasProjectArgValues{
		flags: atlasProjectFlagValues{configPath: "file://" + projectconfig.AtlasFileName},
	}
	config := newAtlasConfigValue(&project.flags.configPath)
	remaining := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			remaining = append(remaining, args[i:]...)
			break
		}
		if arg == "--config" || arg == "-c" || strings.HasPrefix(arg, "--config=") || strings.HasPrefix(arg, "-c") {
			value, attached := strings.CutPrefix(arg, "--config=")
			if !attached {
				value = strings.TrimPrefix(strings.TrimPrefix(arg, "-c"), "=")
			}
			if arg == "--config" || arg == "-c" {
				nextValue, next, err := nextAtlasProjectArgValue(args, i, arg)
				if err != nil {
					return atlasProjectArgValues{}, nil, err
				}
				value = nextValue
				i = next
			}
			if err := config.Set(value); err != nil {
				return atlasProjectArgValues{}, nil, err
			}
			project.changed = true
			project.flags.configNamed = true
			continue
		}
		if value, ok := strings.CutPrefix(arg, "--env="); ok {
			project.flags.envName = value
			project.changed = true
			project.envChanged = true
			continue
		}
		if arg == "--env" {
			value, next, err := nextAtlasProjectArgValue(args, i, arg)
			if err != nil {
				return atlasProjectArgValues{}, nil, err
			}
			project.flags.envName = value
			project.changed = true
			project.envChanged = true
			i = next
			continue
		}
		// --var collects its value but deliberately does NOT set `changed`,
		// so it can neither require nor open a project file. This is the same
		// rule atlasProjectFlagsFromCommand applies to the parsed-flag surface;
		// the two paths differ only in where the flag arrives, and a flag whose
		// meaning depends on that is a flag with two meanings.
		//
		// Measured on the pinned Atlas community binary v1.3.0, in a directory
		// holding no atlas.hcl:
		//
		//	migrate validate --dir file://migrations --var foo=bar -> exit 0
		//	migrate new nm   --dir file://migrations --var foo=bar -> exit 0
		//
		// Ptah answered `failed to read atlas config atlas.hcl: openat
		// atlas.hcl: no such file or directory` at exit 1 on every verb whose
		// command disables flag parsing and therefore reaches this extractor:
		// migrate hash, validate, new, down, checkpoint, edit, rebase, rm,
		// test and schema test (stokaro/ptah#1241 item 12).
		//
		// The values are still carried, so `--var` keeps feeding a project file
		// that --env or --config names.
		//
		// The SYNTAX is checked here all the same. Not requiring a project file
		// is not the same as not reading the flag: the pinned binary refuses a
		// malformed value while parsing flags, before it looks for an atlas.hcl,
		// and dropping the requirement without keeping the check is what made
		// `migrate new nm --var foo` write a migration directory where that
		// binary writes nothing. See [validateAtlasVarFlagValue].
		if value, ok := strings.CutPrefix(arg, "--var="); ok {
			if err := validateAtlasVarFlagValue(value); err != nil {
				return atlasProjectArgValues{}, nil, err
			}
			project.flags.vars = append(project.flags.vars, value)
			continue
		}
		if arg == "--var" {
			value, next, err := nextAtlasProjectArgValue(args, i, arg)
			if err != nil {
				return atlasProjectArgValues{}, nil, err
			}
			if err := validateAtlasVarFlagValue(value); err != nil {
				return atlasProjectArgValues{}, nil, err
			}
			project.flags.vars = append(project.flags.vars, value)
			i = next
			continue
		}
		remaining = append(remaining, arg)
	}
	return project, remaining, nil
}

func mergeAtlasProjectArgs(
	parent,
	raw atlasProjectArgValues,
) atlasProjectArgValues {
	// --var marks neither side as changed, so the variables have to be merged
	// BEFORE the two short circuits below. Returning one side whole would drop
	// the other side's variables, which is how `--var` reaching a command
	// through both the parsed flag set and the raw arguments would end up
	// carrying only one of them.
	vars := make([]string, 0, len(parent.flags.vars)+len(raw.flags.vars))
	vars = append(vars, parent.flags.vars...)
	vars = append(vars, raw.flags.vars...)
	// An empty PTAH_ENV changes neither side, so it is carried before the
	// short circuits too, unless the arguments typed --env.
	if !raw.envChanged {
		raw.flags.emptyEnv = parent.flags.emptyEnv
		raw.flags.emptyEnvValue = parent.flags.emptyEnvValue
	}
	if !parent.changed {
		raw.flags.vars = vars
		return raw
	}
	if !raw.changed {
		parent.flags.vars = vars
		return parent
	}
	if !raw.flags.configNamed {
		raw.flags.configPath = parent.flags.configPath
		raw.flags.configNamed = parent.flags.configNamed
	}
	if !raw.envChanged {
		raw.flags.envName = parent.flags.envName
	}
	raw.flags.vars = vars
	raw.changed = true
	return raw
}

func nextAtlasProjectArgValue(args []string, index int, flagName string) (string, int, error) {
	next := index + 1
	if next >= len(args) || args[next] == "--" {
		return "", index, fmt.Errorf("%s requires a value", flagName)
	}
	return args[next], next, nil
}

// atlasProjectArgsApplier maps loaded atlas.hcl values onto a verb's Atlas
// flags before atlasargs.Map translates them to native flags.
type atlasProjectArgsApplier func(
	flags []atlasargs.Flag,
	args []string,
	project atlasProject,
	projectFlags atlasProjectFlagValues,
) (mappedArgs, nativeArgs []string, err error)

func applyAtlasProjectConfigToArgs(
	flags []atlasargs.Flag,
	args []string,
	project atlasProject,
	_ atlasProjectFlagValues,
) (mappedArgs, nativeArgs []string, err error) {
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"url",
		project.StringValue(projectconfig.StringDatabaseURL),
	)
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"dev-url",
		project.StringValue(projectconfig.StringDevURL),
	)
	if project.migrationDirResolved {
		args = append(args, "--dir", project.migrationDir.Path)
	}
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"dir-format",
		project.StringValue(projectconfig.StringMigrationFormat),
	)
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"revisions-schema",
		project.StringValue(projectconfig.StringMigrationRevisionsSchema),
	)
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"lock-timeout",
		project.StringValue(projectconfig.StringMigrationLockTimeout),
	)
	cliLatest := atlasFlagValueSet(flags, args, "latest")
	cliGitBase := atlasFlagValueSet(flags, args, "git-base")
	if !cliGitBase {
		args = appendAtlasProjectStringArg(flags, args, "latest", atlasProjectLatest(project.Config))
	}
	gitBase := project.StringValue(projectconfig.StringLintGitBase)
	if !cliLatest && gitBase.Value != "" {
		args = appendAtlasProjectStringArg(flags, args, "git-base", gitBase)
	}
	gitDir := project.StringValue(projectconfig.StringLintGitDir)
	if !cliLatest && gitDir.Value != "" {
		args = appendAtlasProjectStringArg(flags, args, "git-dir", gitDir)
	}
	args, err = appendAtlasProjectSchemaArgs(flags, args, project.Config)
	if err != nil {
		return nil, nil, err
	}
	return args, nil, nil
}

// applyAtlasSchemaTestProjectConfig maps atlas.hcl values onto the schema test
// verb. Unlike the generic applier, the verb's --url flag is the desired
// schema source (env schema.src), not the target database URL (env url), so
// env url must never be injected into it. A single schema.src entry becomes
// the desired-schema --url; multiple sources cannot map onto the native
// single-root scan and are rejected loudly.
func applyAtlasSchemaTestProjectConfig(
	flags []atlasargs.Flag,
	args []string,
	project atlasProject,
	projectFlags atlasProjectFlagValues,
) (mappedArgs, nativeArgs []string, err error) {
	cfg := project.Config
	nativeVars := atlasTestNativeVarArgs(projectFlags.vars)
	args = appendAtlasProjectStringArg(
		flags,
		args,
		"dev-url",
		cfg.StringValue(projectconfig.StringDevURL),
	)
	args, err = appendAtlasProjectSchemaArgs(flags, args, cfg)
	if err != nil {
		return nil, nil, err
	}
	if atlasFlagValueSet(flags, args, "url") {
		return args, nativeVars, nil
	}
	// The schema test verb consumes one local schema file or one database URL
	// as --url. An external schema program, a composition and a registry
	// artifact have no such spelling to map onto it.
	if atlasExternalSchemaConfigured(cfg) {
		return append(args, "--url", "env://src"), nativeVars, nil
	}
	sources := cfg.SchemaSourcesValue()
	if !sources.Present {
		return args, nativeVars, nil
	}
	if len(sources.Value) == 0 {
		return nil, nil, fmt.Errorf("atlas.hcl schema.src: desired schema source is required")
	}
	if len(sources.Value) > 1 {
		return nil, nil, fmt.Errorf("atlas schema test supports one atlas.hcl schema source, got %d", len(sources.Value))
	}
	if values, scoped := cfg.SchemaSourceVars(sources.Value[0]); scoped {
		var err error
		nativeVars, err = atlasSchemaTestScopedVarArgs(values)
		if err != nil {
			return nil, nil, err
		}
	}
	// A database desired-state source has no local path to resolve against the
	// atlas.hcl directory, so the local-file resolver below cannot take it. The
	// verb reads a database URL as --url directly, which is why this comes
	// before the refusal of every other non-file state.
	if source, err := atlassource.Classify(sources.Value[0], nil); err == nil && source.Kind == atlassource.KindDatabase {
		return append(args, "--url", strings.TrimSpace(sources.Value[0])), nativeVars, nil
	}
	if atlasExpandedDesiredState(cfg) != "" {
		return append(args, "--url", "env://src"), nativeVars, nil
	}
	urls, err := atlasProjectConfigSchemaURLsFromFlags(projectFlags, sources.Value)
	if err != nil {
		return nil, nil, fmt.Errorf("atlas.hcl schema.src: %w", err)
	}
	return append(args, "--url", urls[0]), nativeVars, nil
}

// atlasSchemaTestExpandedRefusal refuses a desired state the schema test verb
// cannot map onto --url, naming it.

func atlasTestNativeVarArgs(vars []string) []string {
	args := make([]string, 0, len(vars)*2)
	for _, value := range vars {
		args = append(args, "--"+dbcli.ProjectVarFlagName, value)
	}
	return args
}

// atlasSchemaTestScopedVarArgs spells the variables of a data source as the
// native command's --var flags. A list or a set of scalars is one flag for each
// element, which is how --var spells a list. The flag has no form for an empty
// list, a map or a nested list, and the test would otherwise run against
// another schema than the env names, so those are refused.
func atlasSchemaTestScopedVarArgs(values map[string]cty.Value) ([]string, error) {
	var vars []string
	for _, name := range slices.Sorted(maps.Keys(values)) {
		texts, ok := atlasVarTexts(values[name])
		if !ok {
			return nil, fmt.Errorf("atlas.hcl schema variable %q: schema test passes variables as --var flags, "+
				"which have no form for an empty list, a map or a nested list", name)
		}
		for _, text := range texts {
			encoded, err := atlasVarAssignment(name, text)
			if err != nil {
				return nil, err
			}
			vars = append(vars, encoded)
		}
	}
	return atlasTestNativeVarArgs(vars), nil
}

// atlasVarTexts is the text of a scalar, or of each element of a list or a set
// of scalars.
func atlasVarTexts(value cty.Value) ([]string, bool) {
	parts := []cty.Value{value}
	if typ := value.Type(); typ.IsListType() || typ.IsSetType() || typ.IsTupleType() {
		parts = value.AsValueSlice()
	}
	texts := make([]string, 0, len(parts))
	for _, part := range parts {
		text, err := convert.Convert(part, cty.String)
		if err != nil || text.IsNull() {
			return nil, false
		}
		texts = append(texts, text.AsString())
	}
	return texts, len(texts) > 0
}

func atlasSchemaTestScopedVars(values map[string]string) ([]string, error) {
	vars := make([]string, 0, len(values))
	for _, name := range slices.Sorted(maps.Keys(values)) {
		encoded, err := atlasVarAssignment(name, values[name])
		if err != nil {
			return nil, err
		}
		vars = append(vars, encoded)
	}
	return vars, nil
}

// atlasVarAssignment spells one assignment in the CSV grammar of --var.
func atlasVarAssignment(name, value string) (string, error) {
	var encoded strings.Builder
	writer := csv.NewWriter(&encoded)
	if err := writer.Write([]string{name + "=" + value}); err != nil {
		return "", fmt.Errorf("encode atlas.hcl schema variable %q: %w", name, err)
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return "", fmt.Errorf("encode atlas.hcl schema variable %q: %w", name, err)
	}
	return strings.TrimSuffix(encoded.String(), "\n"), nil
}

// atlasExternalSchemaConfigured reports whether the loaded atlas.hcl env's
// desired state is a data.external_schema program. The parser consumed the
// data source marker into ExternalSchema and cleared the schema sources, so
// commands spell the desired state as env://src and let the source resolver
// expand (and gate) the program.
func atlasExternalSchemaConfigured(cfg projectconfig.Config) bool {
	return len(cfg.ExternalSchema.Program) > 0
}

// atlasExpandedDesiredState names the loaded env's desired state when it is
// anything other than local schema files, and is empty otherwise.
//
// Such a state is spelled env://src and expanded by the source resolver, which
// is the only layer that classifies it; resolving it as file:// URLs here
// would refuse it as "only local file:// schema files are supported". Which
// values those are is [atlassource.EnvSourceIsLocal]'s answer, the branch the
// expansion itself takes, so every kind env://src accepts reaches it and none
// is listed here. The commands that substitute env://src for an omitted --to
// and the commands that refuse a non-file state ask this one question.
func atlasExpandedDesiredState(cfg projectconfig.Config) string {
	if atlasExternalSchemaConfigured(cfg) {
		return "data.external_schema"
	}
	for _, value := range cfg.SchemaSources {
		if !atlassource.EnvSourceIsLocal(value) {
			return atlasEnvSourceName(value)
		}
	}
	return ""
}

// atlasEnvSourceName names a non-file desired-state source for a refusal: the
// data source that minted a marker, or the scheme of a URL the env names
// directly. It words a message and decides nothing; which values are expanded
// is [atlasExpandedDesiredState]'s question.
func atlasEnvSourceName(value string) string {
	scheme, rest, _ := strings.Cut(strings.TrimSpace(value), ":")
	if !strings.HasPrefix(rest, "//") {
		return scheme + ":"
	}
	switch scheme {
	case projectconfig.CompositeSchemaMarkerScheme:
		return "data.composite_schema"
	case projectconfig.RemoteSchemaMarkerScheme:
		return "data.remote_schema"
	default:
		return scheme + "://"
	}
}

func atlasProjectLatest(cfg projectconfig.Config) projectconfig.Value[string] {
	latest := cfg.LintLatestValue()
	return projectconfig.Value[string]{
		Value:   fmt.Sprint(latest.Value),
		Present: latest.Present,
	}
}

func appendAtlasProjectStringArg(
	flags []atlasargs.Flag,
	args []string,
	name string,
	value projectconfig.Value[string],
) []string {
	if !value.Present || !atlasFlagRegistered(flags, name) || atlasFlagValueSet(flags, args, name) {
		return args
	}
	return append(args, "--"+name, value.Value)
}

func atlasFlagRegistered(flags []atlasargs.Flag, name string) bool {
	_, ok := atlasFlagNamed(flags, name)
	return ok
}

// atlasFlagNamed returns the flag of flags called name, and false when there
// is none.
func atlasFlagNamed(flags []atlasargs.Flag, name string) (atlasargs.Flag, bool) {
	for _, flag := range flags {
		if flag.Name == name {
			return flag, true
		}
	}
	return atlasargs.Flag{}, false
}

func atlasFlagValueSet(flags []atlasargs.Flag, args []string, name string) bool {
	return atlasargs.FlagPresent(flags, args, name) || atlasFlagEnvironmentPresent(flags, name)
}

func atlasFlagEnvironmentPresent(flags []atlasargs.Flag, name string) bool {
	for _, flag := range flags {
		if flag.Name != name || flag.EnvDisabled {
			continue
		}
		if nonEmptyEnvironmentVariable(cmdflags.EnvName("PTAH", flag.Name)) {
			return true
		}
		if flag.NativeName != "" && !flag.TargetEnvDisabled &&
			nonEmptyEnvironmentVariable(cmdflags.EnvName("PTAH", flag.NativeName)) {
			return true
		}
	}
	return false
}

func nonEmptyEnvironmentVariable(name string) bool {
	value, ok := os.LookupEnv(name)
	return ok && value != ""
}

// atlasSourceProjectEnv packages the evaluated atlas.hcl environment for the
// desired-state URL resolver, so env:// references expand with the selected
// env's values and relative paths resolve against the config directory.
// Callers pass the zero ProjectEnv instead when no configuration was loaded.
//
// A file --config names without --env is loaded with no env selected, and it
// returns the zero value too: an env:// reference has no environment to read,
// so it takes the same refusal as a run with no project file. The pinned
// community binary refuses it as well, with `cannot use env://
// variables without selecting an environment`.
func atlasSourceProjectEnv(
	cmd *cobra.Command,
	cfg projectconfig.Config,
) (atlassource.ProjectEnv, error) {
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return atlassource.ProjectEnv{}, err
	}
	if flags.envName == "" {
		return atlassource.ProjectEnv{}, nil
	}
	baseDir, err := atlasProjectConfigBaseDir(flags)
	if err != nil {
		return atlassource.ProjectEnv{}, err
	}
	return atlassource.ProjectEnv{
		Loaded:   true,
		Config:   cfg,
		BaseDir:  baseDir,
		Programs: execpolicy.From(cmd.Context()),
	}, nil
}

// atlasProjectSourceURLs records the desired-state URLs a run took from the
// project's schema sources, under the flag they stand in for.
//
// Only these carry an atlas.hcl `data "hcl_schema"` variable scope. A URL the
// operator typed keeps flag-variable precedence even when it names the same
// file, because that is what the pinned Atlas community binary does:
// `schema apply --env local --to file://s.hcl --dry-run` exits 1 with `missing
// value for required variable "tenant"` where the same env with no --to exits 0
// and plans `DEFAULT 'acme'`. See [ptah.run/internal/atlassource.ProjectEnv.SuppliedSource].
//
// nil for an empty list, so a run that substituted nothing scopes nothing.
func atlasProjectSourceURLs(flag string, urls []string) map[string][]string {
	if len(urls) == 0 {
		return nil
	}
	return map[string][]string{flag: slices.Clone(urls)}
}

// atlasProjectSchemaFileSources pairs desired-state URLs the run took from the
// project with the variable scope the project attached to each one.
//
// It exists for the loaders that never classify: `schema plan` and
// `schema plan validate` read local files directly, so
// [ptah.run/internal/atlassource.ClassifySet] -- where every other verb
// picks the scope up -- is not on their path. The caller decides provenance by
// where it calls this, exactly as it does for [atlasProjectSourceURLs].
func atlasProjectSchemaFileSources(cfg projectconfig.Config, urls []string, scope func(string) (map[string]cty.Value, bool)) []schemafile.Source {
	projectVars := cfg.SchemaVariables()
	if scope == nil && len(projectVars) == 0 {
		return nil
	}
	sources := make([]schemafile.Source, 0, len(urls))
	for _, rawURL := range urls {
		source := schemafile.Source{URL: rawURL, ProjectVars: projectVars}
		if scope != nil {
			source.VarValues, source.VarsScoped = scope(rawURL)
		}
		sources = append(sources, source)
	}
	return sources
}

// effectiveAtlasExclude resolves a command's exclusion from its --exclude
// values and the selected env: the flag replaces `env.exclude` when it carries
// a value, and [withAtlasSchemaModeExcludes] adds what `schema.mode` implies.
//
// The sources map each selector the env's list supplied to the project file,
// as the run spelled its path, so the warning or the refusal for one that
// matched nothing names the file the operator wrote it in rather than a flag
// nobody typed. A selector the flag supplied has no source, which names
// --exclude, and one that `schema.mode` alone implies is never reported; see
// [atlasfilter.ExcludeSources.Written].
func effectiveAtlasExclude(
	cmd *cobra.Command,
	flagValues []string,
	cfg projectconfig.Config,
) ([]string, atlasfilter.ExcludeSources) {
	values := effectiveStringArray(cmd, "exclude", flagValues, cfg.Exclude)
	sources := atlasfilter.ExcludeSources{}
	if projectListStandsIn(cmd, "exclude", cfg.Exclude) {
		sources.Add(atlasExcludeOrigin(cfg), cfg.Exclude...)
	}
	sources.Add("", values...)
	sources.Imply(cfg.Schema.Mode.ExcludePatterns()...)
	return withAtlasSchemaModeExcludes(values, cfg), sources
}

// effectiveAtlasInclude resolves a command's positive selection: its --include
// values where the command line, or PTAH_INCLUDE, gave the flag a value, and
// the selected env's `include` otherwise, with the name a refusal gives the
// env's list. The name is empty for the flag's values. An env list that names
// nothing is refused; see [dbcli.CheckProjectInclude].
func effectiveAtlasInclude(cmd *cobra.Command, flagValues []string, cfg projectconfig.Config) ([]string, string, error) {
	if !projectListStandsIn(cmd, "include", cfg.Include) {
		return flagValues, "", nil
	}
	if err := dbcli.CheckProjectInclude(cfg); err != nil {
		return nil, "", err
	}
	return slices.Clone(cfg.Include), dbcli.IncludeSource(cfg), nil
}

// atlasIncludeError names the env's include list, as source spells it, in the
// refusal of one of its selectors.
func atlasIncludeError(source string, err error) error {
	if source == "" || err == nil {
		return err
	}
	return fmt.Errorf("invalid %s: %w", source, err)
}

// atlasExcludeOrigin names the project file an env's exclude list came from.
func atlasExcludeOrigin(cfg projectconfig.Config) string {
	if cfg.ExcludeOrigin != "" {
		return cfg.ExcludeOrigin
	}
	return projectconfig.AtlasFileName
}

// withAtlasSchemaModeExcludes returns a copy of values followed by the
// patterns a disabled `schema.mode` implies, which every exclusion a command
// resolves from the selected env carries.
func withAtlasSchemaModeExcludes(values []string, cfg projectconfig.Config) []string {
	return append(slices.Clone(values), cfg.Schema.Mode.ExcludePatterns()...)
}

// effectiveAtlasSchemas resolves the schema universe from --schema and from
// `env { schemas }`, with the flag winning.
//
// The precedence is measured, not assumed. Against a PostgreSQL database
// holding schemas `one`, `two` and `public`, on the pinned Atlas community
// binary:
//
//	schemas = ["one"]              schema inspect --env local             -> one
//	schemas = ["one","two"]        schema inspect --env local             -> one, two
//	schemas = ["nosuchschema"]     schema inspect --env local             -> nothing, exit 0
//	schemas = []                   schema inspect --env local             -> one, two, public
//	(absent)                       schema inspect --env local             -> one, two, public
//	schemas = ["one"]              schema inspect --env local --schema two -> two
//	schemas = ["one","two"]        schema inspect --env local --schema one -> one
//	schemas = ["nosuchschema"]     schema inspect --env local --schema one -> one
//
// The last three rows are the ones this helper exists for: the flag replaces
// the configured list rather than intersecting with it, which is what
// [projectListStandsIn] decides from cobra's Changed bit. The empty-list row is
// why a zero-length configured value must fall through to the flag instead of
// restricting to nothing.
//
// Each configured value is read as the pinned binary reads it, as one value of
// -s/--schema, so the list and the flag share one grammar:
//
//	schemas = ["one,two"]   -> one, two
//	schemas = ["\"one\""]   -> one
//	schemas = ["a,b"]       -> schemas a and b
//	schemas = ["a\"b"]      -> refused: invalid argument "a\"b" for "-s, --schema" flag
//	schemas = [""]          -> refused: atlas.hcl: env "local": schemas value "": ...
//
// Two divergences are deliberate. The pinned binary keeps the space in
// `schemas = [" one"]` and `--schema "one, two"`, so ` one` and ` two` name no
// schema and are dropped without a word: the first describes nothing, the
// second describes `one` alone. The default surface trims a bare name in the
// flag's grammar, so Ptah describes `one`, and `one` and `two`; a quoted name
// keeps its bytes there, as on the pinned binary, and the strict policy keeps
// the space of a bare one too and describes what the pinned binary describes.
// And an element that names no schema, `""` or `"\"\""`, is refused as the flag
// refuses it; see [registerAtlasSchemaFlag]. Those refusals are Ptah's
// own, so they name the file and the env the element came from rather than a
// flag nobody typed. The refusal of `a"b` names the flag, in the pinned
// binary's words.
func effectiveAtlasSchemas(cmd *cobra.Command, flagValues []string, cfg projectconfig.Config) ([]string, error) {
	if !projectListStandsIn(cmd, atlasSchemaFlagName, cfg.Schemas) {
		return flagValues, nil
	}
	schemas, err := readAtlasSchemaList(cfg.Schemas, atlasCompatibilityPolicy(cmd))
	if invalid, ok := errors.AsType[*pflag.InvalidValueError](err); ok {
		return nil, atlasConfiguredSchemaError(cfg, invalid.GetValue(), err)
	}
	return schemas, err
}

// atlasConfiguredSchemaError is the refusal of value, one element of the
// selected env's `schemas`. A refusal that is Ptah's own names the project
// file and the env, where pflag names the flag; one in the pinned binary's
// words is returned as it is.
func atlasConfiguredSchemaError(cfg projectconfig.Config, value string, err error) error {
	own, ok := errors.AsType[*schemaValueError](err)
	if !ok {
		return err
	}
	return fmt.Errorf("%s: env %q: schemas value %q: %w", atlasEnvOrigin(cfg), cfg.EnvName, value, own)
}

// appendAtlasProjectSchemaArgs gives a forwarded verb's -s/--schema the list
// the selected env's `schemas` sets, one --schema value per element, so the
// list takes the flag's grammar and [forwardAtlasSchemaValue] maps each value
// as it maps one on the command line.
//
// The list stands in only where the run leaves the flag unset, as on the verbs
// that read it themselves ([effectiveAtlasSchemas]): the flag wins, and so does
// a PTAH_SCHEMA that names a schema, or the native variable a flag marked
// [atlasargs.Flag.NativeEnv] reads, PTAH_SCHEMAS on `migrate checkpoint`. A
// variable that names no schema is refused rather than outranked, as on those
// verbs: someone set it, and the list does not say what they meant. The
// refusal is asked for here, before the list is appended, because the appended
// list reads as a typed --schema and [atlasargs.Map] then never consults the
// variable.
//
// Each element is read here as well, before anything is forwarded, so a
// refusal that is Ptah's own names the file and the env rather than the flag
// the forward would name.
func appendAtlasProjectSchemaArgs(flags []atlasargs.Flag, args []string, cfg projectconfig.Config) ([]string, error) {
	flag, registered := atlasFlagNamed(flags, atlasSchemaFlagName)
	if len(cfg.Schemas) == 0 || !registered || atlasargs.FlagPresent(flags, args, atlasSchemaFlagName) {
		return args, nil
	}
	if err := atlasargs.CheckEmptyEnv(flag); err != nil {
		return nil, err
	}
	if atlasFlagEnvironmentPresent(flags, atlasSchemaFlagName) {
		return args, nil
	}
	for _, value := range cfg.Schemas {
		if _, err := forwardAtlasSchemaValue(value); err != nil {
			return nil, atlasConfiguredSchemaError(cfg, value, err)
		}
		args = append(args, "--"+atlasSchemaFlagName, value)
	}
	return args, nil
}

// atlasEnvOrigin names the project file that declares the selected env, as the
// run spelled its path, or atlas.hcl when the load recorded none.
func atlasEnvOrigin(cfg projectconfig.Config) string {
	for _, env := range cfg.DeclaredEnvs {
		if env.Name == cfg.EnvName && env.File != "" {
			return env.File
		}
	}
	return projectconfig.AtlasFileName
}

// readAtlasSchemaList reads a project file's schema list through the flag
// [registerAtlasSchemaFlag] declares, so a configured value is split, unquoted
// and refused exactly as the same text on the command line is, and a refusal
// names the flag the way pflag names it there.
func readAtlasSchemaList(values []string, policy atlascompatpolicy.Policy) ([]string, error) {
	flags := pflag.NewFlagSet(atlasSchemaFlagName, pflag.ContinueOnError)
	var schemas []string
	registerAtlasSchemaFlag(flags, &schemas, "", policy)
	for _, value := range values {
		if err := flags.Set(atlasSchemaFlagName, value); err != nil {
			return nil, err
		}
	}
	return schemas, nil
}

// repoStorage is the storage an env's migration.repo block names; a nil block
// names none.
func repoStorage(repo *projectconfig.RepoStorage) atlasregistry.Storage {
	if repo == nil {
		return atlasregistry.Storage{}
	}
	return atlasregistry.Storage{URL: repo.URL, Backups: repo.Backups}
}

func applyAtlasMigrateTestProjectConfig(
	flags []atlasargs.Flag, args []string, project atlasProject, values atlasProjectFlagValues,
) (mapped, native []string, err error) {
	mapped, native, err = applyAtlasProjectConfigToArgs(flags, args, project, values)
	return mapped, append(native, atlasTestNativeVarArgs(values.vars)...), err
}

// Validation reads schema.src, never the environment's database URL. A
// repeated --schema-file reaches the same native load as a repeated --url.
func applyAtlasSchemaValidateProjectConfig(flags []atlasargs.Flag, args []string, project atlasProject, projectFlags atlasProjectFlagValues) (mappedArgs, nativeArgs []string, err error) {
	if !atlasFlagValueSet(flags, args, "dialect") {
		args = appendAtlasProjectStringArg(flags, args, "dev-url", project.StringValue(projectconfig.StringDevURL))
	}
	if projectFlags.envName == "" {
		return args, nil, nil
	}
	if !atlasFlagValueSet(flags, args, "schema-file") && !atlasFlagValueSet(flags, args, "url") && !atlasFlagValueSet(flags, args, "root-dir") && project.SchemaSourcesValue().Present {
		args = append(args, "--schema-file=env://src")
	}
	args, err = appendAtlasProjectSchemaArgs(flags, args, project.Config)
	if err != nil {
		return nil, nil, err
	}
	expanded, err := expandValidationSources(args, project, projectFlags)
	return expanded, nil, err
}

func expandValidationSources(args []string, project atlasProject, flags atlasProjectFlagValues) ([]string, error) {
	var out []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return append(out, args[i:]...), nil
		}
		parsed, ok := atlasargs.ParseArg(arg, func(name string) bool { return name == "u" })
		if !ok || (parsed.Name != "schema-file" && parsed.Name != "url" && parsed.Name != "u") {
			out = append(out, arg)
			continue
		}
		raw := parsed.Value
		if !parsed.HasValue {
			if i+1 == len(args) {
				return append(out, arg), nil
			}
			i++
			raw = args[i]
		}
		if !strings.EqualFold(strings.TrimSpace(raw), "env://src") {
			out = append(out, "--schema-file="+raw)
			continue
		}
		sources := project.SchemaSourcesValue()
		if !sources.Present || len(sources.Value) == 0 {
			out = append(out, "--schema-file="+raw)
			continue
		}
		if atlasExternalSchemaConfigured(project.Config) {
			return nil, fmt.Errorf("schema validate requires local schema files in atlas.hcl schema.src")
		}
		urls, err := atlasProjectConfigSchemaURLsFromFlags(flags, sources.Value)
		if err != nil {
			return nil, fmt.Errorf("atlas.hcl schema.src: %w", err)
		}
		for _, source := range urls {
			out = append(out, "--schema-file="+source)
		}
	}
	return out, nil
}
