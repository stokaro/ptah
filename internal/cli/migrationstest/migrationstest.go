// Package migrationstest implements the "ptah migrations test" command, which
// runs declarative migration test cases against an ephemeral or throwaway
// database.
package migrationstest

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/testdb"
	"ptah.run/internal/cli/internal/testexternal"
	"ptah.run/internal/cli/internal/testpaths"
	"ptah.run/internal/cli/internal/testprofile"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/migration/dbtest"
	"ptah.run/migration/migrationfile"
)

const (
	dirFlag           = "dir"
	migrationsDirFlag = "migrations-dir"
	rootDirFlag       = "root-dir"
	seedsDirFlag      = "seeds-dir"
	dbURLFlag         = "db-url"
	dirFormatFlag     = "dir-format"
	runFlag           = "run"
)

type options struct {
	vars                 []string
	resetDevDatabase     bool
	configPath, atlasEnv string
	dir                  testpaths.Input
	migrationsDir        string
	rootDir              string
	seedDir              string
	dbURL                string
	dirFormat            string
	report               string
	runPattern           string
	migrationsSchema     string
	profileFlags         *testprofile.Flags
	profile              *dbtest.ProfileOptions
}

// NewMigrationsTestCommand returns the "test" command for the migrations
// namespace.
func NewMigrationsTestCommand() *cobra.Command {
	return NewMigrationsTestCommandWith(false, testpaths.Directory)
}

// NewMigrationsTestCommandWith lets the caller claim an empty dev database
// and restore it after the run. Native callers own their database.
// The paths argument enables the repeatable test document positional.
func NewMigrationsTestCommandWith(resetDevDatabase bool, paths testpaths.Mode) *cobra.Command {
	opts := options{resetDevDatabase: resetDevDatabase}
	cmd := &cobra.Command{
		Use:          "test",
		Short:        "Run declarative migration tests",
		SilenceUsage: true,
		Long: `Run declarative migration test cases against a throwaway database.

--dir holds YAML files and Atlas .test.hcl files, whose test "migrate" blocks
run. A YAML file has a top-level cases: list. A case is a named, ordered list of
steps; each step performs exactly one action:

  - migrate_to: migrate to a target version (a non-negative integer, "latest",
                or "0").
  - apply_schema: apply the desired schema under --root-dir.
  - seed:       apply environment-scoped SQL seed files.
  - exec:       run raw SQL.
  - dataset:    load the rows a manifest names, sampled, masked, or
                generated, in one transaction (PostgreSQL only).
  - assert:     run a query and check one condition, such as row_count,
                scalar, match, result_set or error_contains.
  - log:        write a message to the report.
  - external:   run a program, when --allow-config-exec permits it.

A migrate_to or exec step can carry a workload: statements that run on their own
connections while the step does, with limits on their errors and their longest wait
(PostgreSQL and MySQL only).

A case also takes cleanup steps, skip and parallel.

Seed steps may specify their own dir. When omitted, --seeds-dir supplies the
default directory for the run.

When --db-url is omitted, an ephemeral SQLite database is provisioned in a
temporary directory and removed afterwards. When --db-url is set it must point
at a throwaway database, because tests mutate schema and data.

--profile measures the steps marked profile: true on PostgreSQL, MySQL, MariaDB
and SQL Server. Not every engine measures every metric, and a limit on a metric
the engine does not measure fails the case. Every case then runs in a database the run creates on the --db-url server and drops
afterwards, and steps before the first marked step are recorded as data
preparation. The report adds the lock samples, table rewrites and stored sizes
of each marked step; --profile-max-blocking, --profile-fail-on-rewrite,
--profile-max-growth and --profile-require fail a case on them.

The command exits non-zero if any case fails.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			profile, err := opts.profileFlags.Options(cmd.Flags())
			if err != nil {
				return err
			}
			project, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
			if err != nil {
				return err
			}
			opts.atlasEnv = dbcli.EffectiveString(cmd, "atlas-env", opts.atlasEnv, project.StringValue(projectconfig.StringEnvName))
			opts.dirFormat = dbcli.EffectiveString(cmd, dirFormatFlag, opts.dirFormat, project.StringValue(projectconfig.StringMigrationFormat))
			opts.profile = profile
			return run(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), opts)
		},
	}

	flags := cmd.Flags()
	flags.StringArrayVar(&opts.vars, dbcli.ProjectVarFlagName, nil, "Supply a name=value variable to a .test.hcl document (repeatable)")
	opts.dir.Register(flags, dirFlag, paths)
	flags.StringVar(&opts.migrationsDir, migrationsDirFlag, "./migrations", "Directory containing migration files")
	flags.StringVar(&opts.rootDir, rootDirFlag, "./models", "Root directory to scan for apply_schema Go annotations")
	flags.StringVar(&opts.seedDir, seedsDirFlag, "", "Default directory for seed steps that omit dir")
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Throwaway database URL (optional). An ephemeral SQLite database is used when empty.")
	// Explicit-only. PTAH_DB_URL is the variable `migrations up`, `schema apply`
	// and `db drop-all` take their PRODUCTION target from, and this flag names a
	// database the run MUTATES and treats as disposable. Bound to the
	// environment, an operator with that variable exported for ordinary work ran
	// their test suite against production by omitting a flag -- measured: the
	// suite reported success and its CREATE TABLE landed in the named database.
	// Nothing is lost by requiring the flag: a throwaway target is a decision,
	// not a default.
	_ = cmdflags.DisableEnvBinding(flags, dbURLFlag)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterProjectEnvFlag(flags)
	flags.StringVar(&opts.atlasEnv, "atlas-env", "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatPtah), "Migration directory format: auto, ptah, or atlas")
	outputformat.Register(flags, &opts.report, outputformat.Text, "Output format of the report: text, json, or html")
	flags.StringVar(&opts.runPattern, runFlag, "", "Run only case names matching this Go regular expression")
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.migrationsSchema)
	opts.profileFlags = testprofile.Register(flags)

	cmdutil.ConfigureCommand(cmd)
	return cmd
}

//nolint:gocognit,gocyclo // Each test source has distinct setup and shares the final result and cleanup.
func run(ctx context.Context, out, notice io.Writer, opts options) (runErr error) {
	runtime, err := engineruntime.Resolve(ctx)
	if err != nil {
		return err
	}
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	if opts.report, err = outputformat.TestReport(outputformat.FlagName, opts.report); err != nil {
		return err
	}

	dirFormat, err := migrationfile.ParseDirFormat(opts.dirFormat)
	if err != nil {
		return err
	}

	// The shared integrity gate. `migrations test` belongs to the class for a
	// reason that is easy to miss: a migrate_to step rolls the directory
	// FORWARD and BACK, so this verb executes the down files too. Measured on
	// the same tampered directory that produced the defect, a passing test run
	// left the attacker's table behind in the target database at exit 0.
	//
	// --db-url is documented as a throwaway database, but nothing constrains it
	// to one, and "the operator promised it was disposable" is not a gate. The
	// verb keeps working on directories nobody hashed, which is the common case
	// while migrations are being written; it refuses only a directory that
	// carries a checksum its files no longer match.
	migrationsFS, err := migrationsnapshot.CaptureDirectory(opts.migrationsDir)
	if err != nil {
		return fmt.Errorf("capture migration directory: %w", err)
	}
	if _, err := migrationintegrity.GateWithPolicy(
		ctx, notice, migrationsFS, dirFormat, integrityPolicy, migrationintegrity.Options{},
	); err != nil {
		return err
	}

	// Loaded twice; see the same shape and reason in internal/cli/schema.
	cases, err := opts.dir.Load(ctx, dbtest.AtlasTestKindMigrate, dbtest.WithAtlasTestDevURL(opts.dbURL), dbtest.WithAtlasTestVars(opts.vars))
	if err != nil {
		return fmt.Errorf("failed to load test cases: %w", err)
	}
	cases, err = dbtest.FilterCases(cases, opts.runPattern)
	if err != nil {
		return err
	}
	if len(cases) == 0 {
		if opts.runPattern != "" {
			return fmt.Errorf("no test cases match --run %q", opts.runPattern)
		}
		return fmt.Errorf("no test cases found in %s", opts.dir)
	}

	// A snapshot cannot tell an empty directory from an absent one, and the
	// difference decides whether the run means anything: `migrations test`
	// never creates --migrations-dir, so a path that is not there is a typo,
	// and a migrate_to step over the empty history it would otherwise produce
	// reports PASS having executed no migrations at all. The check is here,
	// after the cases are known, because the flag has a default and a suite of
	// apply_schema cases legitimately never reads the directory.
	if err := requireMigrationsDirForCases(cases, opts.migrationsDir); err != nil {
		return err
	}
	if opts.profile != nil {
		if err := opts.profile.Check(opts.dbURL, cases); err != nil {
			return err
		}
	}

	// The test database is provisioned here, after every refusal this verb can
	// answer from its flags and its cases. A docker:// URL is what the Atlas
	// surface accepts and what an atlas.hcl env commonly carries; a directly
	// connectable URL passes through untouched. The release is deferred before
	// the run so it happens after the last connection is closed.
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

	allowExternal, err := testexternal.Allowed(ctx)
	if err != nil {
		return err
	}

	cases, err = opts.dir.Load(ctx, dbtest.AtlasTestKindMigrate, dbtest.WithAtlasTestDevURL(dbURL), dbtest.WithAtlasTestVars(opts.vars))
	if err != nil {
		return fmt.Errorf("failed to load test cases: %w", err)
	}
	cases, err = dbtest.FilterCases(cases, opts.runPattern)
	if err != nil {
		return err
	}

	report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
		IsolateEachCase: opts.resetDevDatabase && testdb.NeedsIsolation(len(cases)),
		AtlasEnv:        opts.atlasEnv,
		Runtime:         runtime,
		Cases:           cases,
		MigrationsDir:   opts.migrationsDir,
		MigrationsFS:    migrationsFS,
		RootDir:         opts.rootDir,
		SeedDir:         opts.seedDir,
		DBURL:           dbURL,
		DirFormat:       dirFormat,
		RevisionsSchema: opts.migrationsSchema,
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
		return fmt.Errorf("write migration test report: %w", err)
	}
	for _, warning := range report.Warnings() {
		if _, err := fmt.Fprintf(notice, "warning: %s\n", warning); err != nil {
			return fmt.Errorf("write migration test warning: %w", err)
		}
	}
	if report.Failed() {
		return exitcode.New(1, fmt.Errorf("migration tests failed"))
	}
	return nil
}

// requireMigrationsDirForCases refuses a missing --migrations-dir when one of
// the cases about to run reads it.
//
// The predicate is a migrate_to step, which is exactly what dbtest builds a
// migrator for; every other step kind touches the desired schema, raw SQL or
// the seed directory instead. A skipped case runs no step.
func requireMigrationsDirForCases(cases []dbtest.Case, migrationsDir string) error {
	migrates := func(step dbtest.Step) bool { return strings.TrimSpace(step.MigrateTo) != "" }
	needsMigrations := slices.ContainsFunc(cases, func(testCase dbtest.Case) bool {
		return !testCase.Skip && slices.ContainsFunc(slices.Concat(testCase.Steps, testCase.Cleanup), migrates)
	})
	if !needsMigrations {
		return nil
	}
	return migrationsnapshot.RequireExistingDirectory(migrationsDir)
}
