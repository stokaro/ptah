// Package lint implements the migration lint command: a sqlcheck-style linter
// for migration directories with named findings (issue #151).
package lint

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/advisorysource"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/lintartifact"
	"ptah.run/internal/lintdialect"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/internal/ociartifact"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	formatText          = migrationlintreport.FormatText
	formatJSON          = migrationlintreport.FormatJSON
	formatGitHubActions = migrationlintreport.FormatGitHubActions
	formatSARIF         = migrationlintreport.FormatSARIF
	formatGitLab        = migrationlintreport.FormatGitLab

	failOnError = migrationlintreport.FailOnError

	latestFlag    = "latest"
	devURLFlag    = "dev-url"
	gitBaseFlag   = "git-base"
	gitDirFlag    = "git-dir"
	attachFlag    = "attach"
	plainHTTPFlag = "plain-http"
	// advisorySourceFlag selects the advisory data the extension rules read,
	// as `ptah db vulnerabilities` spells the same choice.
	advisorySourceFlag = "advisory-source"
)

var errLintFindings = errors.New("lint findings exceed the failure threshold")

// NewLintCommand returns the migration-linter command.
func NewLintCommand() *cobra.Command {
	var dir string
	var dirFormat string
	var runner string
	var revisionFormat string
	var dialect string
	var serverVersion string
	var format string
	var configPath, lintConfigPath string
	var atlasEnv string
	var envName string
	var devURL string
	var base string
	var gitBase string
	var gitDir string
	var disabled []string
	var failOn string
	var latest uint
	var attach bool
	var plainHTTP bool
	var replay dbcli.ReplayFlags
	var advisorySource string

	cmd := &cobra.Command{
		Use:   "lint",
		Short: "Lint migration files for production-unsafe patterns",
		Long: `Lint inspects every *.sql file in a migrations directory and reports
findings named category/name, sqlcheck-style:

  destructive  deletes rows, values, objects or history for good
  file-form    the migration file or directory has the wrong form
  rollout      breaks code already deployed against the old schema
  locking      holds a lock that blocks reads or writes
  rewrite      rewrites or copies every row of the table

Statement rules run against up migrations; file-form rules cover every file.
Rules can be disabled by name or category via --disable or .ptah-lint.yaml.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := replay.Attach(cmd); err != nil {
				return writeError(cmd.ErrOrStderr(), format, failOn, err.Error())
			}
			return runLint(cmd, runOptions{
				dir:            dir,
				dirFormat:      dirFormat,
				runner:         runner,
				revisionFormat: revisionFormat,
				dialect:        dialect,
				serverVersion:  serverVersion,
				format:         format,
				configPath:     configPath,
				lintConfigPath: lintConfigPath,
				atlasEnv:       atlasEnv,
				devURL:         devURL,
				base:           base,
				gitBase:        gitBase,
				gitDir:         gitDir,
				disabled:       disabled,
				failOn:         failOn,
				latest:         latest,
				attach:         attach,
				plainHTTP:      plainHTTP,
				advisorySource: advisorySource,
				positional:     args,
				replay:         replay,
			})
		},
	}

	cmd.Flags().StringVar(&dir, "migrations-dir", "./migrations", "Local directory, or an oci://, s3://, gs:// or azureblob:// reference containing migration files")
	cmd.Flags().StringVar(&dirFormat, "dir-format", string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	dbcli.RegisterRunnerFlag(cmd.Flags(), &runner)
	cmd.Flags().StringVar(&revisionFormat, dbcli.RevisionTableFormatFlagName, string(migrator.RevisionTableFormatPtah),
		"Revision table format a run records versions in: ptah or atlas. A run over ptah refuses an Atlas file whose version is not a number, such as R__<name>.sql")
	cmd.Flags().StringVar(&dialect, "dialect", "", "Target dialect gating dialect-specific rules: "+lintdialect.Expected+" (empty runs every rule)")
	serverversion.Register(cmd.Flags(), &serverVersion)
	cmd.Flags().StringVar(&format, "format", formatText, "Output format: text, json, github-actions, sarif, gitlab")
	dbcli.RegisterConfigFlag(cmd.Flags(), &configPath)
	cmd.Flags().StringVar(&lintConfigPath, "lint-config", "", "Path to a lint policy file (default: <dir>/"+migrationlint.ConfigFileName+" when present)")
	cmd.Flags().StringVar(&atlasEnv, "atlas-env", "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	dbcli.RegisterEnvFlag(cmd.Flags(), &envName)
	dbcli.RegisterAtlasProjectInternalFlags(cmd.Flags())
	cmd.Flags().StringVar(&devURL, devURLFlag, "", "Dev database URL used to clean and replay migrations and infer the lint dialect")
	cmd.Flags().StringVar(&base, "base", "", "Lint migrations absent from a published local, OCI or object storage directory")
	cmd.Flags().StringVar(&gitBase, gitBaseFlag, "", "Run analysis against the base Git branch")
	cmd.Flags().StringVar(&gitDir, gitDirFlag, ".", "Repository working directory for --git-base")
	cmd.Flags().StringArrayVar(&disabled, "disable", nil, "Disable rules by Ptah rule name or category, for example destructive/drop-table or locking (repeatable)")
	cmd.Flags().StringVar(&failOn, "fail-on", failOnError, "Failure threshold controlling the exit code: error, any or none")
	cmd.Flags().UintVar(&latest, latestFlag, 0, "Lint only the latest N migration versions")
	cmd.Flags().BoolVar(&attach, attachFlag, false, "Attach the canonical JSON lint report to an OCI migration artifact")
	dbcli.RegisterPlainHTTPFlag(cmd.Flags(), &plainHTTP)
	dbcli.RegisterReplayFlags(cmd.Flags(), &replay)
	cmd.Flags().StringVar(&advisorySource, advisorySourceFlag, advisorysource.Repository,
		"Where the reviewed advisory snapshots that the extensions a migration installs on the dev database are matched against come from: "+
			"repository, the files at "+advisorysource.DefaultLocation+", fetched over HTTPS by engine file name only; "+
			"the https URL of a mirror serving the same files; or bundled, for the snapshots built into this binary")

	cmdutil.ConfigureCommand(cmd)
	return cmd
}

type runOptions struct {
	dir            string
	dirFormat      string
	runner         string
	revisionFormat string
	dialect        string
	serverVersion  string
	format         string
	configPath     string
	lintConfigPath string
	atlasEnv       string
	devURL         string
	base           string
	gitBase        string
	gitDir         string
	disabled       []string
	failOn         string
	latest         uint
	attach         bool
	plainHTTP      bool
	advisorySource string
	positional     []string
	replay         dbcli.ReplayFlags
}

func runLint(cmd *cobra.Command, opts runOptions) error {
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	// Resolved with the integrity policy, before any early return, so a
	// malformed declaration fails every lint and not only one that replays.
	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	if err := migrationlintreport.ValidateFormat(opts.format); err != nil {
		return writeError(cmd.ErrOrStderr(), formatText, opts.failOn, err.Error())
	}
	if err := migrationlintreport.ValidateFailOn(opts.failOn); err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, failOnError, err.Error())
	}
	advisoryLocation, err := advisorysource.ParseLocation(opts.advisorySource)
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, "--"+advisorySourceFlag+": "+err.Error())
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return writeCause(cmd.ErrOrStderr(), opts.format, opts.failOn, err)
	}
	// The runtime a provider selection installed, or the bundled one. A
	// selected provider owns its engine's split, rules and annotations here as
	// it owns every other service of that engine. It is resolved before the
	// options are prepared, because preparing them resolves --dialect, and an
	// engine only a provider serves is a dialect only that runtime knows.
	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	if err := migrationlintreport.ValidateBase(opts.base, migrationlintreport.ChangedOptions{
		Base: cmd.Flags().Changed("base"), Latest: cmd.Flags().Changed("latest"),
		GitBase: cmd.Flags().Changed("git-base"), GitDir: cmd.Flags().Changed("git-dir"),
	}); err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	requested := reportOptions(cmd, opts)
	requested.Runtime = runtime
	// The transaction rules judge a file by the tool that applies the
	// directory, which the directory's layout does not say.
	runner, err := dbcli.ResolveRunner(cmd, opts.runner, projectCfg)
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	reportOpts, provenance, err := prepareReportOptions(
		cmd,
		requested,
		projectCfg,
		sourceOptions{
			attach:    opts.attach,
			plainHTTP: opts.plainHTTP,
		},
	)
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	// A policy may name an engine no flag names. It selects that engine's
	// provider as --dialect would, so the policy is read with a runtime that
	// knows its dialect and the run lints with the provider's rules.
	if opts.base != "" {
		source, err := migrationsource.Resolve(cmd.Context(), opts.base, migrationsource.Options{DirFormat: migrationfile.DirFormat(reportOpts.DirFormat), PlainHTTP: opts.plainHTTP})
		if err != nil {
			return writeCause(cmd.ErrOrStderr(), opts.format, opts.failOn, fmt.Errorf("read --base: %w", err))
		}
		reportOpts.Published, err = migrationlintreport.PublishedFiles(source.FileSystem, reportOpts.FS)
		if err != nil {
			return writeCause(cmd.ErrOrStderr(), opts.format, opts.failOn, err)
		}
	}
	reportOpts.Runtime, err = engineruntime.Serving(cmd.Context(), runtime, migrationlintreport.PolicyDialect(reportOpts, projectCfg))
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	devURL := dbcli.EffectiveString(cmd, devURLFlag, opts.devURL, projectCfg.StringValue(projectconfig.StringDevURL))
	if err := opts.replay.RequireDatabase(devURLFlag, devURL); err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	reportOpts.DevServerDisposable = devServerDisposable
	// The extension rules match what the dev database installs against the
	// advisory data the vulnerability scan reads, asked for only when a
	// migration installs an extension. A run that names the source, with the
	// flag or PTAH_ADVISORY_SOURCE, reports an extension the source did not
	// answer for as unassessed; a default run reads the fallback.
	reportOpts.Advisories = advisorysource.New(advisorysource.Config{Location: advisoryLocation, CacheDir: advisorysource.DefaultCacheDir()})
	reportOpts.RequireAdvisorySource = cmd.Flags().Changed(advisorySourceFlag)
	reportOpts.TransactionOwner = runner.TransactionOwner()
	// A run over Ptah's revision table refuses an Atlas version that is not a
	// number, which the directory's layout does not say either.
	revisionFormat, err := migrateflags.ParseRevisionTableFormat(dbcli.EffectiveString(cmd, dbcli.RevisionTableFormatFlagName,
		opts.revisionFormat, projectCfg.StringValue(projectconfig.StringMigrationRevisionFormat)))
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	reportOpts.AtlasRevisionTable = revisionFormat == migrator.RevisionTableFormatAtlas
	// The shared integrity gate. Lint belongs to the class through --dev-url:
	// migrationlintreport.Build replays the directory's migrations on that
	// database to validate execution semantics and read baseline schema state.
	//
	// It also closes an asymmetry the compat page already describes as closed.
	// `ptah-compat migrate lint` refuses a hashed directory that drifted, and
	// the page states plainly that lint "is not a route for inspecting a
	// directory that has already drifted" — but the native verb was exactly
	// that route, because the compat refusal lives in internal/atlasreport and
	// never ran here. Tolerating a MISSING integrity file is the part that is
	// deliberate on both surfaces: linting a directory nobody has hashed is how
	// you inspect one before adopting it, and the gate keeps that.
	if _, err := migrationintegrity.GateWithPolicy(
		cmd.Context(),
		cmd.ErrOrStderr(),
		reportOpts.FS,
		migrationfile.DirFormat(reportOpts.DirFormat),
		integrityPolicy,
		migrationintegrity.Options{},
	); err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	report, err := migrationlintreport.Build(cmd.Context(), reportOpts, projectCfg)
	if err != nil {
		return writeError(cmd.ErrOrStderr(), opts.format, opts.failOn, err.Error())
	}
	if opts.attach {
		if _, err := lintartifact.Publish(
			cmd.Context(),
			provenance.Client,
			provenance.Reference,
			provenance.Descriptor,
			report,
		); err != nil {
			return writeError(
				cmd.ErrOrStderr(),
				opts.format,
				opts.failOn,
				"attach migration lint report: "+err.Error(),
			)
		}
	}

	// The report goes to stdout whatever the outcome, and the notices to
	// stderr. A notice is prose and the report may be JSON, SARIF or a GitLab
	// artifact, so sharing a stream puts a sentence inside a document a
	// consumer decodes. The outcome is the exit code: a caller that redirects
	// stdout to a file gets the report on the run that fails too, which is the
	// run it exists to publish (stokaro/ptah#3500).
	if err := migrationlintreport.Write(cmd.OutOrStdout(), opts.format, report); err != nil {
		return writeError(cmd.ErrOrStderr(), formatText, opts.failOn, err.Error())
	}
	if err := writeServerVersionNotice(cmd.ErrOrStderr(), opts.format, report); err != nil {
		return writeError(cmd.ErrOrStderr(), formatText, opts.failOn, err.Error())
	}
	if err := migrationlintreport.WriteUnmetInputNotice(cmd.ErrOrStderr(), report); err != nil {
		return writeError(cmd.ErrOrStderr(), formatText, opts.failOn, err.Error())
	}
	if err := migrationlintreport.WriteAdvisorySourceNotice(cmd.ErrOrStderr(), report); err != nil {
		return writeError(cmd.ErrOrStderr(), formatText, opts.failOn, err.Error())
	}
	if report.Failed {
		return exitcode.New(1, errLintFindings)
	}
	return nil
}

type sourceOptions struct {
	attach    bool
	plainHTTP bool
}

func prepareReportOptions(
	cmd *cobra.Command,
	opts migrationlintreport.Options,
	projectCfg projectconfig.Config,
	sourceOpts sourceOptions,
) (migrationlintreport.Options, *migrationsource.OCI, error) {
	effectiveDir, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", opts.Dir, projectCfg)
	if err != nil {
		return migrationlintreport.Options{}, nil, err
	}
	trimmedDir := strings.TrimSpace(effectiveDir)
	isOCI := ociartifact.IsArtifactRef(trimmedDir)
	if sourceOpts.attach && !strings.HasPrefix(trimmedDir, ociartifact.Scheme) {
		if isOCI {
			// Object storage keeps no referrers, so a report attached there
			// could not be found from the artifact it describes.
			return migrationlintreport.Options{}, nil, fmt.Errorf(
				"--attach requires an OCI migration source: %s is in object storage, which keeps no referrers", trimmedDir)
		}
		return migrationlintreport.Options{}, nil, errors.New("--attach requires an OCI migration source")
	}
	if !isOCI {
		// Resolved here, against the atlas.hcl that declares it, so the report
		// preparation does not read the project's value again.
		opts.Dir, opts.Changed.Dir = effectiveDir, true
		prepared, err := migrationlintreport.PrepareSourceOptions(cmd.Context(), opts, projectCfg)
		if err != nil {
			return migrationlintreport.Options{}, nil, err
		}
		source, err := migrationsource.Resolve(cmd.Context(), prepared.Dir, migrationsource.Options{
			DirFormat: migrationfile.DirFormat(prepared.DirFormat),
			PlainHTTP: sourceOpts.plainHTTP,
		})
		if err != nil {
			return migrationlintreport.Options{}, nil, err
		}
		prepared.FS = source.FileSystem
		prepared.DirFormat = string(source.DirFormat)
		prepared.Changed.Dir = true
		prepared.Changed.DirFormat = true
		return prepared, nil, nil
	}

	effectiveGitBase := dbcli.EffectiveString(
		cmd,
		gitBaseFlag,
		opts.GitBase,
		projectCfg.StringValue(projectconfig.StringLintGitBase),
	)
	if !cmd.Flags().Changed("base") && strings.TrimSpace(effectiveGitBase) != "" {
		return migrationlintreport.Options{}, nil, errors.New("--git-base is not supported with OCI migration sources")
	}

	effectiveDirFormat := dbcli.EffectiveString(
		cmd,
		"dir-format",
		opts.DirFormat,
		projectCfg.StringValue(projectconfig.StringMigrationFormat),
	)
	source, err := migrationsource.Resolve(cmd.Context(), effectiveDir, migrationsource.Options{
		DirFormat: migrationfile.DirFormat(effectiveDirFormat),
		PlainHTTP: sourceOpts.plainHTTP,
	})
	if err != nil {
		return migrationlintreport.Options{}, nil, err
	}

	opts.Dir = source.Display
	opts.FS = source.FileSystem
	opts.DirFormat = string(source.DirFormat)
	opts.Changed.Dir = true
	opts.Changed.DirFormat = true
	return opts, source.OCI, nil
}

func reportOptions(cmd *cobra.Command, opts runOptions) migrationlintreport.Options {
	return migrationlintreport.Options{
		Dir:           opts.dir,
		DirFormat:     opts.dirFormat,
		Dialect:       opts.dialect,
		ServerVersion: opts.serverVersion,
		ConfigPath:    opts.lintConfigPath,
		AtlasEnv:      opts.atlasEnv,
		DevURL:        opts.devURL,
		GitBase:       opts.gitBase,
		GitDir:        opts.gitDir,
		Disabled:      opts.disabled,
		FailOn:        opts.failOn,
		Latest:        opts.latest,
		Positional:    opts.positional,
		Changed: migrationlintreport.ChangedOptions{
			Dir:           cmd.Flags().Changed("migrations-dir"),
			DirFormat:     cmd.Flags().Changed("dir-format"),
			Dialect:       cmd.Flags().Changed("dialect"),
			ServerVersion: cmd.Flags().Changed(serverversion.FlagName),
			AtlasEnv:      cmd.Flags().Changed("atlas-env"),
			DevURL:        cmd.Flags().Changed(devURLFlag),
			GitBase:       cmd.Flags().Changed(gitBaseFlag),
			GitDir:        cmd.Flags().Changed(gitDirFlag),
			Latest:        cmd.Flags().Changed(latestFlag),
		},
	}
}

// writeServerVersionNotice prints the shared notice for every format whose
// document does not carry it.
//
// JSON is the one that does, and a sentence printed beside a document is a
// sentence a consumer has to strip. The rest render findings and nothing else,
// so a SARIF or GitLab run would otherwise analyze against a preset the
// operator did not name and say nothing about it.
func writeServerVersionNotice(w io.Writer, format string, report migrationlintreport.Report) error {
	if format == migrationlintreport.FormatJSON {
		return nil
	}
	return migrationlintreport.WriteServerVersionNotice(w, report)
}

// ReportSetupFailure reports an error that stopped the command before it ran,
// such as a provider that did not start, the way the command reports its own
// errors: an error report in the requested format on stderr, and exit code 2.
// A format or threshold the command would refuse falls back to its default, as
// the command's own validation does.
func ReportSetupFailure(cmd *cobra.Command, err error) error {
	format, _ := cmd.Flags().GetString("format")
	if migrationlintreport.ValidateFormat(format) != nil {
		format = formatText
	}
	failOn, _ := cmd.Flags().GetString("fail-on")
	if migrationlintreport.ValidateFailOn(failOn) != nil {
		failOn = failOnError
	}
	return writeError(cmd.ErrOrStderr(), format, failOn, err.Error())
}

func writeError(w io.Writer, format, failOn, msg string) error {
	return writeCause(w, format, failOn, errors.New(msg))
}

// writeCause is [writeError] for a refusal whose cause a caller tests, such as
// one wrapping envbinding.ErrEmptyValue: the report carries the message, and
// the returned error wraps err.
func writeCause(w io.Writer, format, failOn string, err error) error {
	_ = migrationlintreport.Write(w, format, migrationlintreport.ErrorReport(failOn, err.Error()))
	return exitcode.New(2, err)
}
