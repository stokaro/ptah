package schema

import (
	"context"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/goschema"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/testdb"
	"ptah.run/internal/cli/internal/testexternal"
	"ptah.run/internal/cli/internal/testpaths"
	"ptah.run/internal/cli/internal/testprofile"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/urlname"
	"ptah.run/migration/dbtest"
)

const (
	testDirFlag         = "dir"
	testRootDirFlag     = "root-dir"
	testSchemaFileFlag  = "schema-file"
	testSourceDBURLFlag = "source-db-url"
	testSeedDirFlag     = "seed-dir"
	testDBURLFlag       = "db-url"
	testReportFlag      = "report"
	testRunFlag         = "run"
	testSchemaFlag      = "schema"
	testVarFlag         = "var"

	testReportFormatText = "text"
)

// testReportFormats are the report formats the command accepts.
var testReportFormats = []string{"text", "json", "html"}

type testOptions struct {
	shape       planext.StatementShape
	runtime     engine.SchemaRuntime
	dir         testpaths.Input
	rootDir     string
	rootDirSet  bool
	schemaFiles []string
	sourceDBURL string
	seedDir     string
	dbURL       string
	plainHTTP   bool
	report      string
	run         string
	schemas     []string
	vars        []string
	profile     *dbtest.ProfileOptions
	// sqlTypeNames is what the column types of a SQL schema file mean; see
	// [TestCommandConfig.SQLTypeNames].
	sqlTypeNames sqlschema.TypeNames
	// resetDevDatabase is [TestCommandConfig.ResetDevDatabase].
	resetDevDatabase bool
	// sourceTakesEveryKind is [TestCommandConfig.SourceTakesEveryKind].
	sourceTakesEveryKind bool
}

// sourceFlag reports which desired-schema selector this run used, for a
// diagnostic that has to name the flag the operator actually typed.
//
// --root-dir has a default, so it is "used" only when it was set: a run naming
// --schema-file has a root directory too, and reporting that one would send the
// reader to a flag they never wrote.
func (o testOptions) sourceFlag() string {
	switch {
	case len(o.schemaFiles) > 0:
		return "--" + testSchemaFileFlag
	case strings.TrimSpace(o.sourceDBURL) != "":
		return "--" + testSourceDBURLFlag
	default:
		return "--" + testRootDirFlag
	}
}

// validateTestSources refuses more than one desired-schema selector.
//
// It runs before anything is loaded and long before a container is started,
// because the alternative to refusing is picking one, and a run that silently
// ignored the source the operator named would report a green result for a
// schema they did not ask for (stokaro/ptah#2571).
func validateTestSources(opts testOptions) error {
	var named []string
	if opts.rootDirSet {
		named = append(named, "--"+testRootDirFlag)
	}
	if len(opts.schemaFiles) > 0 {
		named = append(named, "--"+testSchemaFileFlag)
	}
	if strings.TrimSpace(opts.sourceDBURL) != "" {
		named = append(named, "--"+testSourceDBURLFlag)
	}
	if len(named) < 2 {
		return nil
	}
	return fmt.Errorf(
		"%s name the desired schema together; pass exactly one",
		joinWithAnd(named))
}

// joinWithAnd renders a list the way a sentence does, so a three-flag conflict
// does not read as "a and b and c".
func joinWithAnd(items []string) string {
	if len(items) < 3 {
		return strings.Join(items, " and ")
	}
	return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
}

// NewSchemaTestCommand returns the "test" command for the schema namespace. It
// applies a desired schema to a throwaway database once and runs declarative
// test cases against it.
func NewSchemaTestCommand() *cobra.Command {
	return NewSchemaTestCommandWith(TestCommandConfig{})
}

// TestCommandConfig is what a command tree decides about `schema test` that
// no flag says.
type TestCommandConfig struct {
	// Shape selects the statement shape used by schema apply on this surface.
	Shape planext.StatementShape
	// SQLTypeNames is what the column types of a SQL schema file mean on an
	// engine whose renderer maps portable type names. The native command
	// leaves the zero value and reads portable names, as every native verb
	// does; the Atlas-compatible tree selects [sqlschema.EngineTypeNames], as
	// it does for `schema apply` (see
	// [ptah.run/internal/schemafile.Options.SQLTypeNames]).
	SQLTypeNames sqlschema.TypeNames
	// ResetDevDatabase claims the database the cases run on as a dev
	// database and empties it when the run ends, whatever its outcome. A
	// database that already holds objects is refused before any case runs,
	// as every Atlas-compatible verb taking --dev-url refuses one, since the
	// reset would drop them. The native command leaves it false: its
	// --db-url names a throwaway database, and what the cases built stays
	// there to be read.
	ResetDevDatabase bool
	// SourceTakesEveryKind reports that the flag the surface forwards to
	// --root-dir is defined for a schema file and a database as well as for a
	// directory of Go annotations, as ptah-compat's -u/--url is. The note that
	// --root-dir named something other than such a directory would then name
	// a flag the operator did not type and send them to one their surface does
	// not have, so it is not written. The native command leaves it false.
	SourceTakesEveryKind bool
	// TestPaths accepts repeated test files or directories on the forwarding target.
	TestPaths testpaths.Mode
}

// NewSchemaTestCommandWith returns the `schema test` command with config's
// policies.
func NewSchemaTestCommandWith(config TestCommandConfig) *cobra.Command {
	opts := testOptions{shape: config.Shape,
		sqlTypeNames: config.SQLTypeNames, resetDevDatabase: config.ResetDevDatabase,
		sourceTakesEveryKind: config.SourceTakesEveryKind,
	}
	cmd := &cobra.Command{
		Use:          "test",
		Short:        "Run declarative schema tests",
		SilenceUsage: true,
		Long: `Run declarative test cases against a throwaway database that holds the desired
schema.

The desired schema is converged through live introspection and planning before
test steps run. One selector names it, and each says what it takes:

  --root-dir      a directory of Go schema annotations.
  --schema-file   a .sql, .yaml, .yml, .hcl, or .dbml file (repeatable).
  --source-db-url a database URL whose live schema is introspected.

Naming two of them is refused before the throwaway database is provisioned.
--root-dir still accepts a file or a database URL, which is what it did before
the other two existed; such a run says so on stderr and names the exact
selector.

--dir holds YAML files and Atlas .test.hcl files, whose test "schema" blocks
run. A YAML file has a top-level cases: list. A case is a named, ordered list of
steps; each step performs exactly one action:

  - exec:   run raw SQL.
  - seed:   apply environment-scoped SQL seed files.
  - apply_schema: recheck the desired schema and repair supported drift.
  - dataset: load the rows a manifest names, sampled, masked, or generated,
             in one transaction (PostgreSQL only).
  - assert: run a query and check one condition, such as row_count, scalar,
            match, result_set or error_contains.
  - log:    write a message to the report.
  - external: run a program, when --allow-config-exec permits it.

A case also takes cleanup steps, skip and parallel.

Seed steps may specify their own dir. When omitted, --seed-dir supplies the
default directory for the run.

--schema restricts the desired schema to the named schemas before it is applied,
so the cases run against that subset only. Repeated and comma-separated values
union. A selection that keeps nothing is refused rather than run, because an
empty desired schema makes every case fail on a missing object instead of
reporting the selection as the cause. A MySQL or MariaDB --source-db-url that
names a database accepts only that database, in the URL's exact spelling, and
a selection naming another is refused before connecting.

A migrate_to step is not valid in a schema test (use "ptah migrations test").

When --db-url is omitted, an ephemeral SQLite database is provisioned in a
temporary directory and removed afterwards. When --db-url is set it must point
at a throwaway database, because tests mutate schema and data.

A database source must share the dialect of the throwaway database the cases run
against, so a non-SQLite source requires an explicit --db-url. Roles and
grants introspected from a database source are dropped before the schema is
applied, because a schema test must not mutate cluster-scoped security state;
the omission is reported on stderr, so stdout carries only the report.

--profile measures the steps marked profile: true on PostgreSQL, MySQL, MariaDB
and SQL Server. Not every engine measures every metric, and a limit on a metric
the engine does not measure fails the case. Every case then runs in a database the run creates on the --db-url server and drops
afterwards, and steps before the first marked step are recorded as data
preparation. The report adds the lock samples, table rewrites and stored sizes
of each marked step; --profile-max-blocking, --profile-fail-on-rewrite,
--profile-max-growth and --profile-require fail a case on them.

The command exits non-zero if any case fails.`,
	}
	var profileFlags *testprofile.Flags
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		// Read here rather than compared against the default: a root
		// directory that happens to equal "./models" was still typed, and a
		// conflict the operator wrote has to be reported as one.
		opts.rootDirSet = cmd.Flags().Changed(testRootDirFlag)
		profile, err := profileFlags.Options(cmd.Flags())
		if err != nil {
			return err
		}
		opts.profile = profile
		return runSchemaTest(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), opts)
	}

	flags := cmd.Flags()
	opts.dir.Register(flags, testDirFlag, config.TestPaths)
	flags.StringVar(&opts.rootDir, testRootDirFlag, "./models",
		"Root directory to scan for Go schema annotations")
	flags.StringArrayVar(&opts.schemaFiles, testSchemaFileFlag, nil,
		"SQL, YAML, HCL, or DBML desired-schema file (repeatable)")
	flags.StringVar(&opts.sourceDBURL, testSourceDBURLFlag, "",
		"Database URL whose live schema is the desired schema; must share the dialect of the throwaway database")
	flags.StringVar(&opts.seedDir, testSeedDirFlag, "", "Default directory for seed steps that omit dir")
	flags.StringVar(&opts.dbURL, testDBURLFlag, "", "Throwaway database URL (optional). An ephemeral SQLite database is used when empty.")
	// Explicit-only. PTAH_DB_URL is the variable `migrations up`, `schema apply`
	// and `db drop-all` take their PRODUCTION target from, and this flag names a
	// database the run MUTATES and treats as disposable. Bound to the
	// environment, an operator with that variable exported for ordinary work ran
	// their test suite against production by omitting a flag -- measured: the
	// suite reported success and its CREATE TABLE landed in the named database.
	// Nothing is lost by requiring the flag: a throwaway target is a decision,
	// not a default.
	_ = cmdflags.DisableEnvBinding(flags, testDBURLFlag)
	flags.StringVar(&opts.report, testReportFlag, testReportFormatText, "Report format: text, json, or html")
	flags.StringVar(&opts.run, testRunFlag, "", "Run only case names matching this Go regular expression")
	flags.StringArrayVar(&opts.schemas, testSchemaFlag, nil, "Restrict the desired schema to these schema names")
	dbcli.RefuseEmptySchemasEnv(flags, testSchemaFlag, "keep every schema of the desired schema")
	flags.StringArrayVar(&opts.vars, testVarFlag, nil,
		"Supply a value for a variable block of an HCL schema file or a .test.hcl document, as name=value (repeatable)")
	// --schema-file reaches the shared loader, which pulls an oci:// reference
	// the way it does for every other verb taking that flag. Registering the
	// opt-out here is what makes a local registry reachable; without it the
	// pull is HTTPS-only and the capability exists in name alone.
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	profileFlags = testprofile.Register(flags)

	cmdutil.ConfigureCommand(cmd)
	return cmd
}

// runSchemaTest writes the rendered report to out and every diagnostic to diag.
// The two must stay separate: --report json and --report html are consumed by
// machines, and a note interleaved with them makes a passing run unparseable
// while still exiting 0.
//
//nolint:gocyclo // Each schema test mode has its own setup and result handling.
func runSchemaTest(ctx context.Context, out, diag io.Writer, opts testOptions) (runErr error) {
	runtime, err := engineruntime.Resolve(ctx)
	if err != nil {
		return err
	}
	opts.runtime = runtime
	if err := validateTestSources(opts); err != nil {
		return err
	}
	if opts.report != "" && !slices.Contains(testReportFormats, opts.report) {
		return fmt.Errorf("unsupported report format %q: want text, json, or html", opts.report)
	}

	// Loaded twice, deliberately. This first read validates the documents
	// before anything is provisioned, which is the property the ordering below
	// exists to protect; it carries the flag's own value so a document naming
	// `self.dev_url` is validated rather than refused. The second read, after
	// the address is actually known, is what makes `self.dev_url` resolve to
	// the database the cases run against -- a container provisioned here has an
	// address the flag never held.
	cases, err := opts.dir.Load(ctx, dbtest.AtlasTestKindSchema,
		dbtest.WithAtlasTestDevURL(opts.dbURL), dbtest.WithAtlasTestVars(opts.vars))
	if err != nil {
		return fmt.Errorf("failed to load test cases: %w", err)
	}
	cases, err = dbtest.FilterCases(cases, opts.run)
	if err != nil {
		return err
	}
	if len(cases) == 0 {
		if opts.run != "" {
			return fmt.Errorf("no test cases match --run %q", opts.run)
		}
		return fmt.Errorf("no test cases found in %s", opts.dir)
	}
	if opts.profile != nil {
		if err := opts.profile.Check(opts.dbURL, cases); err != nil {
			return err
		}
	}

	desired, err := resolveTestDesiredSchema(ctx, diag, opts)
	if err != nil {
		return err
	}

	// The test database is provisioned here, after the cases and the desired
	// schema are known, so a run that was going to be refused for its inputs is
	// refused without starting a container. See the same shape in
	// internal/cli/migrationstest.
	dbURL, releaseDev, err := devdocker.Resolve(ctx, opts.dbURL, devdocker.Options{})
	if err != nil {
		return err
	}
	defer releaseDev()
	if opts.resetDevDatabase && strings.TrimSpace(dbURL) != "" {
		guarded, reset, err := testdb.Claim(ctx, dbURL)
		if err != nil {
			return err
		}
		defer reset(&runErr)
		ctx = guarded
	}

	cases, err = opts.dir.Load(ctx, dbtest.AtlasTestKindSchema,
		dbtest.WithAtlasTestDevURL(dbURL), dbtest.WithAtlasTestVars(opts.vars))
	if err != nil {
		return fmt.Errorf("failed to load test cases: %w", err)
	}
	cases, err = dbtest.FilterCases(cases, opts.run)
	if err != nil {
		return err
	}

	allowExternal, err := testexternal.Allowed(ctx)
	if err != nil {
		return err
	}

	report, err := dbtest.RunSchemaTest(ctx, dbtest.SchemaOptions{Shape: opts.shape,
		IsolateEachCase: opts.resetDevDatabase && testdb.NeedsIsolation(len(cases)),
		Runtime:         opts.runtime,
		Cases:           cases,
		RootDir:         opts.rootDir,
		Desired:         desired,
		SeedDir:         opts.seedDir,
		DBURL:           dbURL,
		Profile:         opts.profile,

		AllowExternalCommands: allowExternal,
	})
	if err != nil {
		return err
	}

	rendered, err := report.Render(opts.report)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprint(out, rendered); err != nil {
		return fmt.Errorf("write schema test report: %w", err)
	}
	for _, warning := range report.Warnings() {
		if _, err := fmt.Fprintf(diag, "warning: %s\n", warning); err != nil {
			return fmt.Errorf("write schema test warning: %w", err)
		}
	}
	if report.Failed() {
		return exitcode.New(1, fmt.Errorf("schema tests failed"))
	}
	return nil
}

// resolveTestDesiredSchema classifies the desired-schema source, resolves it,
// and restricts it to the selected schemas when a selection is present.
//
// A directory keeps the Go-annotation path and is left to the runner
// so its error wording does not change. A .sql or .hcl file goes through the
// shared loader every other schema-consuming verb already uses -- `schema diff
// --to file://schema.sql` and `--to file://schema.hcl` both work. A database URL
// is introspected live through the same resolver `schema apply`, `schema diff`,
// `schema inspect` and `migrate diff` already route their desired state through.
//
// Classification deliberately does not govern the file and directory branches:
// it calls a plain directory a local schema file and would hand it to the
// schema-file loader, which reads a directory of .sql or .hcl files as one
// schema. A directory of Go annotations holds neither, so that
// loader would refuse it; a Go-annotation directory must keep reaching
// goschema.ParseDir.
//
// A schema selection has to be applied here rather than inside the runner,
// because the runner's own parse produces the schema it immediately provisions.
// That is why the directory branch, which would otherwise defer to the runner,
// resolves eagerly as soon as a selection is present; the parse is the same
// [goschema.ParseDir] the runner would have run. Every branch funnels through
// scopeTestDesiredSchema so the selection cannot apply to some sources and be
// silently ignored on others.
func resolveTestDesiredSchema(ctx context.Context, diag io.Writer, opts testOptions) (*schemamodel.Database, error) {
	// Each --schema value is a line of the --schemas grammar, so joining them
	// with a comma reads every value as written.
	selection, err := dbcli.ParseSchemas(strings.Join(opts.schemas, ","))
	if err != nil {
		return nil, err
	}
	if len(opts.schemaFiles) > 0 {
		return resolveTestSchemaFiles(ctx, opts, opts.schemaFiles, strings.Join(opts.schemaFiles, ", "), selection)
	}
	if source := strings.TrimSpace(opts.sourceDBURL); source != "" {
		set, err := atlassource.ClassifySet("--"+testSourceDBURLFlag, []string{source}, atlassource.ProjectEnv{}, nil)
		if err != nil {
			return nil, err
		}
		if set.Kind != atlassource.KindDatabase {
			return nil, fmt.Errorf("--%s %s is not a database URL", testSourceDBURLFlag, dburldisplay.Format(source))
		}
		return resolveTestDesiredDatabase(ctx, diag, opts, set, source, selection)
	}
	env, _ := ctx.Value(testProjectEnvKey{}).(atlassource.ProjectEnv)
	if env.Loaded && strings.HasPrefix(strings.ToLower(opts.rootDir), "env://") {
		set, err := atlassource.ClassifySet("--url", []string{opts.rootDir}, env, nil)
		if err != nil {
			return nil, err
		}
		return resolveProjectTestSchema(ctx, opts, set, selection)
	}
	set, err := atlassource.ClassifySet("--"+testRootDirFlag, []string{opts.rootDir}, atlassource.ProjectEnv{}, nil)
	if err == nil && set.Kind == atlassource.KindDatabase {
		if err := noteRootDirShape(diag, opts, testSourceDBURLFlag); err != nil {
			return nil, err
		}
		return resolveTestDesiredDatabase(ctx, diag, opts, set, opts.rootDir, selection)
	}
	info, statErr := os.Stat(opts.rootDir)
	if statErr != nil || info.IsDir() {
		if len(selection) == 0 {
			// Leave a missing path to the runner, which names it in its own error.
			return nil, nil //nolint:nilerr // the runner reports this source
		}
		parsed, parseErr := goschema.ParseDir(opts.runtime.Annotations(), opts.rootDir)
		if parseErr != nil {
			return nil, fmt.Errorf("parse desired schema from %s: %w", dburldisplay.Format(opts.rootDir), parseErr)
		}
		return scopeTestAuthoredSchema(ctx, opts, parsed, selection)
	}
	if err := noteRootDirShape(diag, opts, testSchemaFileFlag); err != nil {
		return nil, err
	}
	return resolveTestSchemaFiles(ctx, opts, []string{opts.rootDir}, opts.rootDir, selection)
}

// noteRootDirShape reports that --root-dir named something that is not a
// directory of Go annotations, and names the flag that says so.
//
// The source stays accepted: this is the pre-GA transition the neutral
// selectors were added for, and refusing it would break an invocation this
// repository documented as supported. Saying nothing is the other wrong answer,
// because the flag name is what made the run surprising in the first place
// (stokaro/ptah#2571). A surface whose source flag takes every kind of source
// writes no note ([TestCommandConfig.SourceTakesEveryKind]).
func noteRootDirShape(diag io.Writer, opts testOptions, flag string) error {
	if opts.sourceTakesEveryKind {
		return nil
	}
	if _, err := fmt.Fprintf(diag,
		"note: --%s named %s, which is not a directory of Go annotations; --%s selects it exactly\n",
		testRootDirFlag, dburldisplay.Format(opts.rootDir), flag,
	); err != nil {
		return fmt.Errorf("write desired-state note: %w", err)
	}
	return nil
}

// scopeTestAuthoredSchema restricts a desired schema parsed from Go annotations
// or a schema file. An object the source leaves unqualified is created in the
// schema the throwaway database puts unqualified objects in, so it belongs to
// that schema for the selection, as an introspected object does. Without it,
// `CREATE TABLE t` in a schema file matches no selection, and `--schema main`
// on the SQLite default refuses a run whose every table lives in `main`.
func scopeTestAuthoredSchema(
	ctx context.Context, opts testOptions,
	database *schemamodel.Database,
	selection []string,
) (*schemamodel.Database, error) {
	if len(selection) == 0 || database == nil {
		return database, nil
	}
	scope, err := newTestScopeURL(ctx, "--"+testDBURLFlag, opts.dbURL)
	if err != nil {
		return nil, err
	}
	return scopeTestDesiredSchema(ctx, opts.runtime.Selections(), database, selection, scope)
}

// testScopeURL is the URL that decides which schema owns an object the desired
// schema leaves unqualified, the flag it came from, the schemas it allows, and
// the search_path it sets.
type testScopeURL struct {
	flag       string
	owners     []string
	searchPath string
}

// newTestScopeURL names the schemas an object left unqualified can belong to
// on the database rawURL names.
//
// On the PostgreSQL family the search_path the session starts with answers, as
// [schemaselection.SessionSearchPath] reads it from the `search_path`
// parameter or from `options`, with a name written without quotes folded as
// the server folds it. A search_path that lists several schemas answers with
// every one of them, because the server creates an unqualified object in the
// first of them that exists, and only the server knows which exist. Otherwise
// a URL that limits a run to one schema answers alone: `main` on SQLite and the
// database on the MySQL family, the pairing [schemafile.ScopeFromURLs] makes
// for the compatibility verbs. Otherwise the dialect's default schema answers:
// `public`, `dbo`, or none on a MySQL-family URL that names no database. An
// empty URL is the ephemeral SQLite default.
func newTestScopeURL(ctx context.Context, flag, rawURL string) (testScopeURL, error) {
	scope := testScopeURL{flag: flag}
	if strings.TrimSpace(rawURL) == "" {
		scope.owners = []string{identifier.ForDialect(platform.SQLite).DefaultSchema}
		return scope, nil
	}
	path, err := schemaselection.SessionSearchPath(rawURL)
	if err != nil {
		return testScopeURL{}, fmt.Errorf("%s: %w", flag, err)
	}
	if len(path.Schemas) > 0 {
		scope.owners, scope.searchPath = path.Schemas, path.Raw
		return scope, nil
	}
	if limited, ok := schemaselection.URLScope(rawURL); ok {
		scope.owners = []string{limited}
		return scope, nil
	}
	dialect, err := providerurl.Dialect(ctx, rawURL)
	if err != nil {
		return testScopeURL{}, err
	}
	scope.owners = []string{identifier.ForDialect(dialect).DefaultSchema}
	return scope, nil
}

// scopeTestDesiredSchema restricts database to the selected schemas through the
// same allow-list every other schema-scoped verb uses.
//
// scope.owners names the schemas an unqualified object can belong to. Matching
// an unqualified object against `--schema main` (or `public`, or `dbo`)
// requires naming its schema -- the same pairing internal/atlasmigrate/diff.go
// makes for `migrate diff`. Without it every selection over such a source
// would filter those objects out and report the zero-match refusal below,
// turning a supported combination into a refusal.
//
// When several schemas could own an unqualified object and the selection keeps
// a different part of the desired schema for each, the run is refused: picking
// one would provision a subset the server may not have meant, and the cases
// would then report a missing object rather than the selection. Where every
// candidate keeps the same part, because no object is unqualified, the run
// goes ahead.
//
// A selection that keeps no tables out of a schema that had some is refused. The
// alternative is provisioning an empty database and letting every case fail on a
// missing relation, which reports the symptom and hides the cause -- the
// zero-match false green that stokaro/ptah#979 exists to prevent.
func scopeTestDesiredSchema(
	ctx context.Context, selections selectext.Set,
	database *schemamodel.Database,
	selection []string,
	scope testScopeURL,
) (*schemamodel.Database, error) {
	if len(selection) == 0 || database == nil {
		return database, nil
	}
	var scoped *schemamodel.Database
	for i, owner := range scope.owners {
		candidate, err := schemascope.FilterGeneratedWithDefaultSchema(ctx, selections, database, selection, owner)
		if err != nil {
			return nil, err
		}
		if i > 0 && !reflect.DeepEqual(candidate, scoped) {
			return nil, fmt.Errorf(
				"--%s %s: %s sets search_path %q, which lists more than one schema,"+
					" so the selection cannot tell which of them owns an object the desired schema leaves unqualified;"+
					" name one schema in search_path",
				testSchemaFlag, strings.Join(selection, ","), scope.flag, scope.searchPath)
		}
		scoped = candidate
	}
	if len(database.Tables) > 0 && len(scoped.Tables) == 0 {
		return nil, fmt.Errorf(
			"--%s %s selects no tables out of the desired schema",
			testSchemaFlag, strings.Join(selection, ","))
	}
	return scoped, nil
}

// resolveTestDesiredDatabase introspects a database desired-state source. The
// dialect gate runs before any connection is opened, so a mismatched source
// fails on the mismatch rather than on whatever the connection would have done.
//
// The schema selection is applied here rather than by the caller because only
// this branch holds the introspection, and it is checked against a MySQL-family
// source's database before the dialect gate. sourceURL is the source as typed: the
// introspection leaves the objects of the schema it names unqualified, so that
// schema owns them for the selection, as [newTestScopeURL] reads it.
func resolveTestDesiredDatabase(
	ctx context.Context,
	diag io.Writer,
	opts testOptions,
	set atlassource.Set,
	sourceURL string,
	selection []string,
) (*schemamodel.Database, error) {
	// A MySQL-family source naming one database reads that database alone, so a
	// selection naming another would keep the source's tables and run the cases
	// without ever reading the database it also named.
	if err := schemascope.RefuseOutsideURLDatabase(sourceURL, selection); err != nil {
		return nil, err
	}
	devDialect, err := ensureTestDevDialect(ctx, set, opts.dbURL, opts.sourceFlag())
	if err != nil {
		return nil, err
	}
	// The cases query the throwaway database, whose session finds a table of the
	// source by the name the source's session does.
	if !opts.sourceTakesEveryKind {
		// The command has no flag that leaves an object out, since its other
		// sources are files the author can edit.
		ctx = readscope.LeaveOutWith(ctx, func(selectors []string) string {
			return "describe the rest with `ptah schema inspect --exclude '" + strings.Join(selectors, "' --exclude '") +
				"'` and test that file with --" + testSchemaFileFlag
		})
	}
	state, err := set.Resolve(readscope.UnqualifiedCurrent(ctx), atlassource.ResolveOptions{
		Runtime:       opts.runtime,
		DatabaseURL:   opts.dbURL,
		Dialect:       devDialect,
		DialectSource: urlname.Flag("--" + testDBURLFlag),
	})
	if err != nil {
		return nil, err
	}
	if err := dropClusterScopedTestState(diag, state.Schema); err != nil {
		return nil, err
	}
	if len(selection) == 0 {
		return state.Schema, nil
	}
	scope, err := newTestScopeURL(ctx, opts.sourceFlag(), sourceURL)
	if err != nil {
		return nil, err
	}
	return scopeTestDesiredSchema(ctx, opts.runtime.Selections(), state.Schema, selection, scope)
}

// ensureTestDevDialect refuses a database desired-state source whose dialect
// differs from the throwaway database the cases run against, and returns the
// dialect both share.
//
// Without this gate the mismatch is silent rather than loud: a PostgreSQL
// source with no --db-url is applied to the ephemeral SQLite default, every
// object SQLite cannot express is dropped on the way, and the run reports a
// green "1 cases, 1 passed, 0 failed" for semantics it never exercised.
//
// sourceFlag is the selector the operator actually typed, so the refusal names
// the flag they would edit rather than whichever one the resolver happened to
// take the source from.
func ensureTestDevDialect(ctx context.Context, set atlassource.Set, dbURL, sourceFlag string) (string, error) {
	implied := set.ImpliedDialect()
	if strings.TrimSpace(dbURL) == "" {
		if implied == platform.SQLite || implied == "" {
			return implied, nil
		}
		return "", fmt.Errorf(
			"%s database dialect %q requires an explicit --%s throwaway database of the same dialect,"+
				" because the default ephemeral test database is SQLite",
			sourceFlag, implied, testDBURLFlag)
	}
	devDialect, err := providerurl.Dialect(ctx, dbURL)
	if err != nil {
		return "", err
	}
	if implied == "" || devDialect == "" || atlasurl.SchemeDialectMatches(implied, devDialect) {
		return devDialect, nil
	}
	return "", fmt.Errorf("--%s dialect %q does not match %s database dialect %q",
		testDBURLFlag, devDialect, sourceFlag, implied)
}

// dropClusterScopedTestState removes roles and grants from a database-sourced
// desired schema and reports exactly what it removed.
//
// The runner refuses any desired schema carrying roles or grants, because
// applying them mutates cluster-scoped security state that outlives the
// throwaway database. That refusal is right for an authored source and stays
// untouched there. It is wrong for an introspected one: every PostgreSQL
// database ships its own `GRANT USAGE ON SCHEMA public TO PUBLIC` and reports
// the connecting role, so the guard would refuse every live PostgreSQL source
// over security state the author never wrote. Dropping them silently would be
// the opposite defect -- an author who did write grants would get a green test
// that never applied them -- so the omission is reported, never silent.
//
// It is reported on diag, never on the report stream. --report json and
// --report html are consumed by machines, and a note printed alongside them
// leaves a passing run unparseable while still exiting 0.
func dropClusterScopedTestState(diag io.Writer, schema *schemamodel.Database) error {
	roles, grants := len(schema.Roles), len(schema.Grants)+len(schema.RevokedGrants)+len(schema.DeniedGrants)
	if roles == 0 && grants == 0 {
		return nil
	}
	schema.Roles = nil
	schema.Grants = nil
	schema.RevokedGrants = nil
	schema.DeniedGrants = nil
	if _, err := fmt.Fprintf(diag,
		"note: dropped %s and %s introspected from the desired-state database;"+
			" schema tests do not apply cluster-scoped security state\n",
		countedNoun(roles, "role"), countedNoun(grants, "grant"),
	); err != nil {
		return fmt.Errorf("write desired-state note: %w", err)
	}
	return nil
}

// countedNoun renders a count with its singular or plural noun.
func countedNoun(count int, noun string) string {
	if count == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", count, noun)
}

// resolveTestSchemaFiles reads files, named label in an error, as the desired
// schema of the server the cases run on, and restricts it to selection.
//
// A document is read as the dialect of the server it is created on, and a
// URL's scheme names a driver, not that server: a postgres:// URL may reach
// CockroachDB and a mysql:// URL MariaDB, and the documents of each state what
// the other refuses, such as a NOT VISIBLE or an IGNORED index. The files are
// read first as the dialect the scheme names, opening no connection, so a
// selection the URL already decides is refused before one is opened. A URL of
// a running server is then asked for its dialect, and where it differs
// ([atlasschema.LoadedForAnotherDialect]) the files are read again as the
// server's, which also decides a read the scheme's dialect refused. A docker://
// URL names the image the run provisions and no URL selects the ephemeral
// SQLite default, so the scheme names the server there.
func resolveTestSchemaFiles(
	ctx context.Context,
	opts testOptions,
	files []string,
	label string,
	selection []string,
) (*schemamodel.Database, error) {
	scheme, err := ensureTestDevDialect(ctx, atlassource.Set{}, opts.dbURL, "--"+testSchemaFileFlag)
	if err != nil {
		return nil, err
	}
	desired, readErr := loadTestSchemaFiles(ctx, opts, files, scheme)
	if readErr == nil {
		if desired, err = scopeTestAuthoredSchema(ctx, opts, desired, selection); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(opts.dbURL) == "" || devdocker.IsURL(opts.dbURL) {
		return testSchemaFilesRead(desired, label, readErr)
	}
	server, err := testServerDialect(ctx, opts.dbURL)
	if err != nil {
		return nil, err
	}
	if !atlasschema.LoadedForAnotherDialect(scheme, server) {
		return testSchemaFilesRead(desired, label, readErr)
	}
	reloaded, err := loadTestSchemaFiles(ctx, opts, files, server)
	if err != nil {
		return testSchemaFilesRead(nil, label, err)
	}
	return scopeTestAuthoredSchema(ctx, opts, reloaded, selection)
}

// testSchemaFilesRead returns desired, or the error reading the files named
// label gave.
func testSchemaFilesRead(desired *schemamodel.Database, label string, err error) (*schemamodel.Database, error) {
	if err != nil {
		return nil, fmt.Errorf("load desired schema from %s: %w", label, err)
	}
	return desired, nil
}

func testServerDialect(ctx context.Context, dbURL string) (string, error) {
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	if err != nil {
		return "", fmt.Errorf("connect to test database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)
	return conn.Info().Dialect, nil
}

// loadTestSchemaFiles reads files as dialect, with the explicit root a live
// source uses. The URL is context; reading the files opens no connection.
func loadTestSchemaFiles(ctx context.Context, opts testOptions, files []string, dialect string) (*schemamodel.Database, error) {
	return schemaload.LoadContext(ctx, schemaload.Options{
		Owners:      opts.runtime,
		SchemaFiles: files, Vars: opts.vars, PlainHTTP: opts.plainHTTP,
		Dialect: dialect, DatabaseURL: opts.dbURL,
		SQLTypeNames: opts.sqlTypeNames,
	})
}

type testProjectEnvKey struct{}

// WithTestProjectEnv carries an already authorized schema source across the
// command adapter. The test runner resolves it after it selects the dev dialect.
func WithTestProjectEnv(ctx context.Context, env atlassource.ProjectEnv) context.Context {
	return context.WithValue(ctx, testProjectEnvKey{}, env)
}

func resolveProjectTestSchema(ctx context.Context, opts testOptions, set atlassource.Set, selection []string) (*schemamodel.Database, error) {
	dialect, err := ensureTestDevDialect(ctx, set, opts.dbURL, opts.sourceFlag())
	if err != nil {
		return nil, err
	}
	if dialect == "" {
		dialect = platform.SQLite
	}
	state, err := set.Resolve(ctx, atlassource.ResolveOptions{
		Runtime: opts.runtime, DatabaseURL: opts.dbURL, Dialect: dialect, Vars: opts.vars, SQLTypeNames: opts.sqlTypeNames, IgnoreUnknownHCLNames: true,
	})
	if err != nil {
		return nil, err
	}
	return scopeTestAuthoredSchema(ctx, opts, state.Schema, selection)
}
