package atlas

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/testdb"
	"ptah.run/internal/cli/internal/testexternal"
	"ptah.run/internal/dbtestfiles"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/dbtest"
	"ptah.run/migration/migrator"
)

type atlasSchemaPlanTestOptions struct {
	devURL string
	run    string
	paths  []string
}

// newAtlasSchemaPlanTestCommand implements `atlas schema plan test`.
//
// # Evidence
//
// Flag set, per the published Atlas CLI reference: `--dev-url` and `--run`,
// with the test files given positionally. The pinned community binary aborts
// the whole `schema plan` path, so it establishes that CE gates this command
// and nothing about how it behaves.
//
// Behavior: the LOCAL workflow the Atlas documentation describes -- establish a
// starting state, apply a saved plan file, assert what it did. Where public
// documentation does not settle a detail, this implements an explicit Ptah
// behavior and says so rather than implying parity nobody measured
// (stokaro/ptah#1211).
//
// # Why the case reuses everything
//
// The plan is read by the same reader `schema apply --plan` uses and executed
// as the same statements, and the starting state is applied through the same
// convergence path a schema test uses. Recomputing the plan here instead would
// test the planner against itself: a plan file that stopped matching what the
// planner now produces would still pass, which is the one failure a plan test
// exists to catch.
func newAtlasSchemaPlanTestCommand() *cobra.Command {
	opts := atlasSchemaPlanTestOptions{}
	cmd := &cobra.Command{
		Use:   "test [paths]",
		Short: "Run schema plan tests",
		Long: `Atlas ` + "`atlas schema plan test`" + ` command path.

Runs ` + "`test \"plan\"`" + ` cases from Atlas ` + "`.test.hcl`" + ` files against a throwaway
database. Pass files or directories in the order to read them. The default is
the working directory. Each case establishes a starting state, applies a saved plan file,
and asserts what the plan did:

    test "plan" "add_email" {
      schema {
        url = "file://snapshots/v1.sql"
      }

      exec {
        sql = "INSERT INTO users (id, name) VALUES (1, 'Ada')"
      }

      apply {
        url = "file://plans/add_email.plan.hcl"
      }

      exec {
        sql    = "SELECT name FROM users WHERE id = 1"
        output = "Ada"
      }
    }

Steps run in the order they are written, which is what makes the case mean
anything: a plan describes a transition FROM a state, so the schema block has
to establish that state before the plan is applied.

The plan is read and executed exactly as ` + "`schema apply --plan`" + ` reads and
executes it, rather than recomputed. A plan file that stopped matching what the
planner now produces is precisely what this command exists to catch, and
recomputing would hide it.

--dev-url overrides the dev database of the selected project environment.
If neither supplies a database, each case gets a temporary SQLite database.
Use --run to filter cases by name.

` + "`test \"schema\"`" + ` and ` + "`test \"migrate\"`" + ` cases in the same files are ignored
here: they are run by ` + "`schema test`" + ` and ` + "`migrate test`" + `, and a kind
running under the wrong verb would execute work its author did not ask this
command for.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.paths = args
			return runAtlasSchemaPlanTest(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL the tests run against")
	flags.StringVar(&opts.run, "run", "", "Run only the cases whose name matches")
	return cmd
}

func loadProjectTestCases(kind dbtest.AtlasTestKind, paths []string, run, dev string, vars []string) ([]dbtest.Case, error) {
	cases, err := dbtest.LoadCasePaths(paths, kind,
		dbtest.WithAtlasTestDevURL(dev), dbtest.WithAtlasTestVars(vars))
	if err != nil {
		return nil, fmt.Errorf("load %s test cases: %w", kind, err)
	}
	cases, err = dbtest.FilterCases(cases, run)
	if err != nil || len(cases) != 0 {
		return cases, err
	}
	if run != "" {
		return nil, fmt.Errorf("no test cases match --run %q", run)
	}
	return nil, fmt.Errorf(`no test %q cases found in %s`, kind, strings.Join(paths, ", "))
}

func runAtlasSchemaPlanTest(cmd *cobra.Command, opts atlasSchemaPlanTestOptions) error {
	return runProjectTests(cmd, opts, dbtest.AtlasTestKindPlan, "PLAN", "schema plan")
}

func newAtlasScriptTestCommand() *cobra.Command {
	opts := atlasSchemaPlanTestOptions{}
	cmd := &cobra.Command{
		Use: "test [paths]", Short: "Run script tests against a dev database",
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.paths = args
			return runProjectTests(cmd, opts, dbtest.AtlasTestKindScript, "SCRIPT", "script")
		},
	}
	flags := cmd.Flags()
	registerAtlasProjectFlags(flags, &atlasProjectFlagValues{})
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL the tests run against")
	flags.StringVar(&opts.run, "run", "", "Run only the cases whose name matches")
	return cmd
}

func runProjectTests(cmd *cobra.Command, opts atlasSchemaPlanTestOptions, kind dbtest.AtlasTestKind, reportKind, label string) (runErr error) {
	cfg, loaded, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer closeAtlasProject(&cfg, &runErr)
	if loaded {
		opts.devURL = dbcli.EffectiveString(cmd, "dev-url", opts.devURL, cfg.StringValue(projectconfig.StringDevURL))
	}
	flags, _, err := atlasProjectFlagsFromCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	settings := cfg.TestCases[string(kind)]
	if len(opts.paths) == 0 {
		opts.paths, err = projectPaths(flags, settings.Sources)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if len(opts.paths) == 0 {
		opts.paths = []string{"."}
	}
	vars, err := caseVariables(flags, settings)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	allowExternal, err := testexternal.Allowed(cmd.Context())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	cases, err := loadProjectTestCases(kind, opts.paths, opts.run, opts.devURL, vars)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	// The dev database is provisioned after the cases are known, so a run that
	// was going to be refused for its inputs is refused without starting a
	// container -- the same shape internal/cli/schema/test.go uses. It is also what
	// makes `--dev-url docker://postgres/16/dev` work here rather than reaching
	// the connector and being answered `unsupported database dialect: docker`.
	devURL, releaseDev, err := devdocker.Resolve(cmd.Context(), opts.devURL, devdocker.Options{})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer releaseDev()

	// A Docker URL becomes a connection URL. Rebind self.dev_url and
	// keep the same case filter when reading the resolved address.
	if devURL != opts.devURL {
		cases, err = loadProjectTestCases(kind, opts.paths, opts.run, devURL, vars)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}

	runtime, err := builtin.New()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A scheme naming no dialect is refused before a case connects, in the
	// words every other --dev-url uses. The snapshot is not read for the
	// dialect the scheme names; see [atlasPlanTestSchemaResolver].
	if _, err := atlasurl.DialectFromURL(devURL); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	ctx := cmd.Context()
	if strings.TrimSpace(devURL) != "" {
		guarded, reset, err := testdb.Claim(ctx, devURL)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		defer reset(&runErr)
		ctx = guarded
	}
	report, err := dbtest.RunSchemaTest(ctx, dbtest.SchemaOptions{Shape: planext.StatementShapeCatalog,
		IsolateEachCase:       testdb.NeedsIsolation(len(cases)),
		Runtime:               runtime,
		Cases:                 cases,
		DBURL:                 devURL,
		ReportKind:            reportKind,
		ResolveSchema:         atlasPlanTestSchemaResolver(runtime, vars, cmd.ErrOrStderr()),
		ApplyPlan:             atlasPlanTestPlanApplier(runtime),
		AllowExternalCommands: allowExternal,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	rendered, renderErr := report.Render("")
	if renderErr != nil {
		return cmdutil.Fail(cmd, renderErr)
	}
	fmt.Fprint(cmd.OutOrStdout(), rendered)
	if report.Failed() {
		return exitcode.New(1, fmt.Errorf("%s tests failed", label))
	}
	return nil
}

// atlasPlanTestSchemaResolver loads the desired state a `schema` block names.
//
// Paths resolve against the directory holding the test files, which is what
// makes a case portable: the snapshot it names travels with it. The snapshot
// is read as a document of the dialect of the server the case runs on, with
// the runtime's owners and coverage vocabulary, as `schema apply` reads it: a
// ClickHouse table keeps the ORDER BY of its engine, and a header that names
// an owner's kind, such as the `workload_entity` record of a ClickHouse schema
// inspected by a restricted account, is read rather than refused.
//
// The dialect is the connection's, not the one the --dev-url scheme names: a
// postgres:// URL may reach CockroachDB, and a mysql:// URL MariaDB. Read for
// the scheme's dialect, a snapshot inspected from such a server is refused at
// the first clause the other dialect lacks, such as CockroachDB's NOT VISIBLE
// index or MariaDB's IGNORED one.
func atlasPlanTestSchemaResolver(
	runtime *engine.Runtime,
	vars []string,
	warnings io.Writer,
) func(context.Context, *dbschema.DatabaseConnection, string) (*schemamodel.Database, error) {
	return func(ctx context.Context, conn *dbschema.DatabaseConnection, url string) (*schemamodel.Database, error) {
		path, err := atlasPlanTestLocalPath(dbtestfiles.Directory(ctx), url, "schema")
		if err != nil {
			return nil, err
		}
		return schemafile.Load(ctx, path, schemafile.Options{
			Dialect: conn.Info().Dialect, YAML: runtime.YAML(), SQL: runtime.SQL(), CoverageVocabulary: runtime.CoverageVocabulary(),
			HCL: runtime.HCL(), Vars: vars, IgnoreUnknownHCLNames: true, ReportIgnored: warnings,
			SQLTypeNames: sqlschema.EngineTypeNames,
		})
	}
}

// atlasPlanTestPlanApplier reads and executes the plan file an `apply` block
// names.
//
// The plan's recorded from-state is verified against the database the case
// established, which is the "verify plan From against initial state" step of
// the documented workflow. A plan describes a transition FROM a state, so a
// case whose snapshot has drifted away from the one the plan was computed for
// is testing a plan against a state it was never meant for -- and would report
// whatever the statements happened to do there.
//
// Only a plan carrying Ptah's own sha256 fingerprint is verified. An
// Atlas-authored plan's hashes have no local recipe, so there is nothing to
// compare; its statements are still read for the column type changes they
// make, and the case fails while a row holds a value one would round.
//
// The statements are the plan's own, never replanned: a plan file that stopped
// matching what the planner now produces is the failure this verb exists to
// catch.
func atlasPlanTestPlanApplier(
	runtime atlasschema.PlanRuntime,
) func(context.Context, *dbschema.DatabaseConnection, string) error {
	return func(ctx context.Context, conn *dbschema.DatabaseConnection, url string) error {
		path, err := atlasPlanTestLocalPath(dbtestfiles.Directory(ctx), url, "apply")
		if err != nil {
			return err
		}
		plan, _, err := atlasschema.ReadPlanDocument(ctx, runtime, path)
		if err != nil {
			return err
		}
		plan, err = plan.ForPlanSession(ctx, runtime, conn.Info())
		if err != nil {
			return err
		}
		// A plan whose fingerprint cannot be recomputed still runs its own
		// statements, so the type changes they make are read from them, as
		// schema apply reads them.
		if atlasschema.IsNativeFingerprint(plan.FromFingerprint) {
			plan, err = atlasschema.VerifyPlanTarget(ctx, conn, plan, runtime)
		} else {
			plan, err = atlasschema.ReadPlanStatements(ctx, conn, plan, runtime)
		}
		if err != nil {
			return err
		}
		statements := plan.StatementSQL()
		if len(statements) == 0 {
			return fmt.Errorf("plan file %s carries no statement", path)
		}
		txMode, err := atlasPlanTestTxMode(path, plan)
		if err != nil {
			return err
		}
		conn.SchemaWriter().SetDryRun(false)
		return plan.Execute(ctx, conn, txMode)
	}
}

// atlasPlanTestTxMode honors a transaction-mode directive the plan carries, so
// a plan is executed under the mode it was reviewed with. A plan holding a
// CONCURRENTLY statement runs the way it will run in production or not at all.
func atlasPlanTestTxMode(path string, plan atlasschema.PlanFile) (migrator.MigrationTxMode, error) {
	return atlasschema.ResolvePlanTxMode(migrator.MigrationTxModeFile, path, plan.SQL())
}

// atlasPlanTestLocalPath resolves a `file://` URL against the test directory
// and refuses anything else.
//
// A registry URL is refused by name rather than by a parse failure: Ptah has no
// plan registry, and an operator who wrote one is asking for a feature rather
// than making a typo.
func atlasPlanTestLocalPath(dir, url, block string) (string, error) {
	trimmed := strings.TrimSpace(url)
	if strings.Contains(trimmed, "://") && !fileurl.Is(trimmed) {
		return "", fmt.Errorf(
			"%s block url %q: only file:// URLs are supported; Ptah has no plan registry", block, url)
	}
	path, err := schemafile.LocalFilePath(trimmed)
	if err != nil {
		return "", fmt.Errorf("%s block url %q: %w", block, url, err)
	}
	if !isAbsoluteLocalPath(path) {
		return dir + "/" + path, nil
	}
	return path, nil
}

func isAbsoluteLocalPath(path string) bool {
	return strings.HasPrefix(path, "/") ||
		(len(path) > 2 && path[1] == ':' && slices.Contains([]byte{'\\', '/'}, path[2]))
}
