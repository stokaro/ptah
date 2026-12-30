package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/editor"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/dispatchwitness"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/mysqldefiner"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/migrator"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

const (
	applyDBURLFlag           = "db-url"
	applyRootDirFlag         = "root-dir"
	applySchemaFileFlag      = "schema-file"
	applyToFlag              = "to"
	applyDevURLFlag          = "dev-url"
	applyDryRunFlag          = "dry-run"
	applyAutoApproveFlag     = "auto-approve"
	applyEditFlag            = "edit"
	applyTxModeFlag          = "tx-mode"
	applyLockTimeoutFlag     = "lock-timeout"
	applyIncludeFlag         = "include"
	applyExcludeFlag         = "exclude"
	applyProtectedTableFlag  = "protected-table"
	applyPlanFlag            = "plan"
	applyRequireApprovalFlag = "require-approval"
	applyJSONFlag            = "json"
)

type schemaApplyOptions struct {
	checks         projectconfig.Config
	runtime        engine.SchemaRuntime
	dbURL          string
	rootDirs       []string
	schemaFiles    []string
	toURLs         []string
	devURL         string
	dryRun         bool
	autoApprove    bool
	edit           bool
	txMode         string
	lockTimeout    string
	schemas        string
	include        []string
	exclude        []string
	excludeSources atlasfilter.ExcludeSources
	// includeSource names the project list behind include when the env supplied
	// it, and is empty when --include did.
	includeSource   string
	protectedTables []string
	planPath        string
	requireApproval bool
	allowedSigners  string
	approvalSigner  string
	jsonOutput      bool
	plainHTTP       bool
	connectTimeout  string
	configPath      string
	envName         string
	actor           string
	actorOrigin     string
	runReference    string
	// keepLog reports that the run writes the schema apply log: the project
	// did not turn it off, and the run is not a dry run.
	keepLog bool
	// devServerDisposable is what [devdocker.DisposableServerDeclared]
	// resolved for this run.
	devServerDisposable bool
	// replay is what the replay guard is asked for the SQL the run loads,
	// replays and rehearses on the dev database.
	replay dbcli.ReplayFlags
	// rowRoots bounds the row files the desired schema may make this run read.
	rowRoots []string
	// desiredFor loads the desired schema from --root-dir and --schema-file
	// again, bound to another database; see
	// [atlasschema.ApplyRuntimeOptions.DesiredFor].
	desiredFor func(context.Context, string) (*schemamodel.Database, error)
	// schemaList is schemas parsed, before the run connects.
	schemaList []string
}

// schemaApplyLockSession runs one apply with the lock held. The callback is
// handed the pinned session, a context that ends when the lock is lost, and
// the lock. Whether the dialect has a real database lock is settled from
// --db-url before the connection is opened; the lock says whether a dry run's
// preview took one (see [noteUntakenPreviewLock]).
type schemaApplyLockSession func(
	context.Context,
	*dbschema.DatabaseConnection,
	string,
	time.Duration,
	applyLockScope,
	func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
) (runErr, releaseErr error)

// applyLockScope says what an apply may write, which decides how it takes
// its lock.
type applyLockScope int

const (
	// applyWrites is an apply that writes; taking its lock may create the
	// state the lock lives on.
	applyWrites applyLockScope = iota
	// applyPreviews is a dry run, which writes nothing, and takes its lock
	// only where that writes nothing either.
	applyPreviews
)

// lockScope is the scope of the apply these options run.
func (o schemaApplyOptions) lockScope() applyLockScope {
	if o.dryRun {
		return applyPreviews
	}
	return applyWrites
}

func withSchemaApplyLockSession(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	name string,
	timeout time.Duration,
	scope applyLockScope,
	use func(context.Context, *dbschema.DatabaseConnection, *atlasschema.ApplyLock) error,
) (runErr, releaseErr error) {
	session := atlasschema.WithApplyLockSession
	if scope == applyPreviews {
		session = atlasschema.WithApplyPreviewLockSession
	}
	return session(ctx, conn, name, timeout, use)
}

// noteUntakenPreviewLock says on stderr that a dry run holds no lock on a
// dialect that has one. A preview creates nothing, so where the lock lives on
// something no run has created yet, such as the row of Oracle's lock table, it
// takes no lock, and a first run that starts meanwhile is not kept out of the
// plan the dry run reads.
func noteUntakenPreviewLock(cmd *cobra.Command, lock *atlasschema.ApplyLock, dialect string) {
	if lock == nil || lock.Supported() || !atlasschema.ApplyLockSupported(dialect) {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"note: the dry run holds no schema apply lock: no run has taken lock %q on this database yet, "+
			"and a dry run creates nothing to take it on\n", lock.Name())
}

func newSchemaApplyCommand() *cobra.Command {
	opts := schemaApplyOptions{}
	cmd := &cobra.Command{
		Use:   "apply",
		Short: "Apply a desired schema directly to a database",
		Long: `Apply a desired schema directly to the --db-url database, without migration
files: the live schema is compared with the desired schema, the resulting SQL
plan is shown, and after confirmation the plan is executed.

The desired schema comes from native schema files or OCI artifacts
(--schema-file, repeatable), Go annotations (--root-dir, repeatable), or --to
source URLs (a database URL whose live schema becomes the desired schema, or an
Atlas-format migration directory replayed on the required --dev-url dev
database).

Safety semantics: a session advisory lock serializes concurrent applies
against one target (--lock-timeout bounds the wait, and the command refuses a
typed --lock-timeout against a dialect that takes no such lock rather than
applying unlocked with it); when --dev-url is set the exact ordered plan is
rehearsed on the dev database first and a failed rehearsal refuses the apply
with the target unchanged; the plan must be confirmed interactively unless
--auto-approve is set; --dry-run prints the plan without applying, refuses
what a real run refuses ahead of its prompt, the --dev-url rehearsal included,
and takes a lock only where taking it writes nothing, so a target served by an
executable provider is previewed without one. With --edit the
planned SQL opens in $VISUAL or $EDITOR before confirmation, and the edited
SQL is what gets applied. With --plan <path>, a pre-approved plan file saved
by "ptah schema plan" is executed instead of re-planning, after verifying the
database still matches the plan's source fingerprint. A plan for an
executable provider carries the provider's native operations and is applied
only through the same provider. --plan refuses
--protected-table, typed or set in the environment: the fence is read when the
plan is computed, so pass it to "ptah schema plan", which refuses to save a
plan that would change a fenced table. --schemas, or schemas in ptah.yaml,
and --include positively select what both comparison sides see; --exclude
subtracts from the result, together with exclude in ptah.yaml or atlas.hcl,
which the flag adds to and never replaces. An extension --ignore-extension or
ignore_extensions in ptah.yaml names is neither created nor dropped. An
--include selection that matches neither the target nor the desired schema
refuses the apply rather than reporting a synced schema for work that did not
happen.

An apply that sends a statement records itself in the ptah_schema_apply_log
table of the target: a started entry just before the first statement leaves,
and its outcome once the apply returns, each with the plan file's name and
digest, the --actor (unverified, with the caller's --actor-origin beside it),
and the caller's --run-reference. An apply that sent nothing writes nothing,
and a write the database refuses never fails the apply. Set schema_apply.log
to false in ptah.yaml to keep no such table.

--json prints one versioned JSON document on standard output once the run
starts, on success and on failure: the outcome, the statements the run listed,
the plan file's name and digest with --plan, a typed refusal code when the
apply refused before anything reached the database, the position and the
server's code when a statement or the commit failed, and what the writes to
the schema apply log came to, with the run reference they carry. Everything
written for a person, including the confirmation prompt, goes to standard
error. A command line refused before the run starts -- an unknown flag, a flag
value that does not parse, flags that cannot be combined, a positional
argument -- prints no document. --json reads no environment variable and
cannot be combined with --edit.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := runSchemaApply(cmd, opts); err != nil {
				return err
			}
			// The work is finite and it is done, so an interrupt arriving
			// between here and the process exit stopped nothing, and the exit
			// status agrees with the outcome the document reported. See
			// cmdutil.ReportWorkFinished.
			cmdutil.ReportWorkFinished(cmd.Context())
			return nil
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, applyDBURLFlag, "", "Database URL the schema is applied to (required)")
	flags.StringArrayVar(&opts.rootDirs, applyRootDirFlag, nil, "Root directory to scan for Go entities (repeatable; multiple sources merge into one composite schema)")
	flags.StringArrayVar(&opts.schemaFiles, applySchemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable)")
	flags.StringArrayVar(&opts.toURLs, applyToFlag, nil, "Desired schema source URL: a database URL or an Atlas-format migration directory (repeatable)")
	flags.StringVar(&opts.devURL, applyDevURLFlag, "", "Dev database URL the plan is rehearsed on before touching the target; also replays migration-directory --to sources")
	flags.BoolVar(&opts.dryRun, applyDryRunFlag, false, "Show planned changes without applying them")
	flags.BoolVar(&opts.autoApprove, applyAutoApproveFlag, false, "Skip interactive approval")
	flags.BoolVar(&opts.edit, applyEditFlag, false, "Open the planned SQL in $VISUAL or $EDITOR before confirmation")
	flags.StringVar(&opts.txMode, applyTxModeFlag, "", "Transaction mode: all, file, or none (default file)")
	flags.StringVar(&opts.lockTimeout, applyLockTimeoutFlag, "",
		"Timeout for acquiring the schema apply lock, such as 10s (empty waits indefinitely); refused when passed here against a dialect that takes no lock")
	dbcli.RegisterURLScopedSchemasFlag(flags, &opts.schemas)
	flags.StringArrayVar(&opts.include, applyIncludeFlag, nil, "Schema objects to include in the apply (Atlas-style selectors)")
	flags.StringArrayVar(&opts.exclude, applyExcludeFlag, nil, "Schema objects to exclude from the apply (Atlas-style selectors)")
	flags.StringArrayVar(&opts.protectedTables, applyProtectedTableFlag, nil,
		"Declared row set this apply refuses to change, by table or schema.table; repeat to add more. There is no override. "+
			"Refused with --plan: fence the plan with \"ptah schema plan --protected-table\" instead")
	// The values are read by name in nativeDiffPolicy.
	dbcli.RegisterIgnoreExtensionFlag(flags, new([]string))
	dbcli.RefuseEmptyListEnv(flags, applyIncludeFlag, dbcli.OmittedInclude)
	dbcli.RefuseEmptyListEnv(flags, applyExcludeFlag, dbcli.OmittedExclude)
	dbcli.RefuseEmptyListEnv(flags, applyProtectedTableFlag, dbcli.OmittedProtectedTable)
	dbcli.RefuseEmptyListEnv(flags, dbcli.IgnoreExtensionFlagName, dbcli.OmittedIgnoreExtension)
	flags.StringVar(&opts.planPath, applyPlanFlag, "", "Pre-approved plan file saved by `ptah schema plan`; executed after fingerprint verification")
	dbcli.RefuseEmptyValueEnv(flags, applyPlanFlag, "compute a new plan")
	flags.BoolVar(&opts.requireApproval, applyRequireApprovalFlag, false,
		"Refuse to execute a --plan that does not carry a verified approval")
	flags.StringVar(&opts.allowedSigners, approvalAllowedSignersFlag, "",
		"OpenSSH allowed_signers file listing approvers (default: ./.ptah/allowed_signers)")
	flags.StringVar(&opts.approvalSigner, approvalSignerFlag, "",
		"Require the approval to belong to this principal")
	flags.BoolVar(&opts.jsonOutput, applyJSONFlag, false,
		"Print the run's result as one versioned JSON document, on success and on failure")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	dbcli.RegisterReplayFlags(flags, &opts.replay)
	dbcli.RegisterActorFlag(flags, &opts.actor, applyLogName)
	dbcli.RegisterActorOriginFlag(flags, &opts.actorOrigin, applyLogName)
	dbcli.RegisterRunReferenceFlag(flags, &opts.runReference, applyLogName)
	// Approval is the one thing an environment must not be able to grant. Every
	// other flag on every native verb binds to a PTAH_* variable, which is what
	// lets a container be configured entirely through env -- and is exactly why
	// this one does not: a variable set once in a shell profile, a CI job or a
	// ConfigMap would turn every later `schema apply` in that environment into
	// an unattended one. It has to be typed, or passed in a command line
	// somebody wrote (stokaro/ptah#852).
	if err := cmdflags.DisableEnvBinding(flags, applyAutoApproveFlag); err != nil {
		panic(err)
	}
	disableJSONEnvBinding(flags, applyJSONFlag)
	cmd.MarkFlagsMutuallyExclusive(applyToFlag, applyRootDirFlag)
	cmd.MarkFlagsMutuallyExclusive(applyToFlag, applySchemaFileFlag)
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	valuerounding.Register(cmd)
	secretrotation.Register(cmd)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

// nativeDiffPolicy maps the native project diff policy and ignored extensions,
// and the command's --allow-table-rebuild, --recreate-moved-tables,
// --rotate-secret, --skip-check-scan, --allow-value-rounding and
// --ignore-extension, onto the shared schema-apply planning policy.
func nativeDiffPolicy(cmd *cobra.Command, cfg projectconfig.Config) (atlasschema.DiffPolicy, error) {
	rebuild, err := tablerebuild.Requested(cmd)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	rotations, err := secretrotation.Requested(cmd)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	skipCheckScan, err := checkscan.Requested(cmd)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	allowValueRounding, err := valuerounding.Requested(cmd)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	recreateMoved, err := movedtables.Requested(cmd)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	ignored, err := dbcli.EffectiveIgnoredExtensions(cmd, cfg)
	if err != nil {
		return atlasschema.DiffPolicy{}, err
	}
	policy := atlasschema.ProjectDiffPolicy(cfg)
	policy.IgnoredExtensions = ignored
	policy.AllowTableRebuild = rebuild
	policy.RecreateMovedTables = recreateMoved
	policy.SkipCheckScan = skipCheckScan
	policy.AllowValueRounding = allowValueRounding
	policy.ValueRoundingRequest = valuerounding.Request
	policy.RotateSecrets = rotations
	return policy, nil
}

func runSchemaApply(cmd *cobra.Command, opts schemaApplyOptions) error {
	return runSchemaApplyWithLockSession(cmd, opts, withSchemaApplyLockSession)
}

func runSchemaApplyWithLockSession(
	cmd *cobra.Command,
	opts schemaApplyOptions,
	lockSession schemaApplyLockSession,
) error {
	run := &applyRun{human: opts.humanOutput(cmd)}
	document := newResultDocument(cmd, opts.jsonOutput)
	// A panic skips the document write below, so without this a caller
	// parsing standard output finds nothing there, possibly after statements
	// reached the database. The document says what the evidence says so far:
	// unknown once the statements were dispatched, failed before. The panic
	// then continues, so the process still reports an internal error and
	// exits 2.
	defer func() {
		if recovered := recover(); recovered != nil {
			run.evidence.Err = cmdutil.InternalError(recovered)
			run.evidence.ApplyLog = run.log.Report()
			document.writeOnPanic(atlasschema.NewApplyReport(run.evidence))
			panic(recovered)
		}
	}()
	outcome, err := applySchema(cmd, opts, lockSession, run)
	if err == nil && outcome == atlasschema.ApplyOutcomeApplied {
		fmt.Fprintln(run.human, "Schema apply completed successfully.")
	}
	run.evidence.Completed = outcome
	run.evidence.Err = dburldisplay.RedactRecordedError(cmd.Context(), err)
	run.evidence.ApplyLog = run.log.Report()
	if writeErr := document.write(atlasschema.NewApplyReport(run.evidence)); writeErr != nil && err == nil {
		err = writeErr
	}
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return nil
}

// applyLogName is what the flags call the log `schema apply` writes.
const applyLogName = "schema apply log"

// applyRun is where one apply writes for a person, the evidence its --json
// document reports, and the log it keeps in the target.
type applyRun struct {
	human    io.Writer
	evidence atlasschema.ApplyEvidence
	// log is the schema apply log of this run, nil until the target is
	// connected and for a run that keeps none.
	log *migrator.SchemaApplyLog
}

// openLog opens the schema apply log over conn, the connection the outcome is
// written on, when the run keeps one.
func (r *applyRun) openLog(conn *dbschema.DatabaseConnection, opts schemaApplyOptions) {
	if !opts.keepLog {
		return
	}
	r.log = migrator.NewSchemaApplyLog(conn, migrator.SchemaApplyLogOptions{
		Actor:        opts.actor,
		ActorOrigin:  opts.actorOrigin,
		RunReference: opts.runReference,
	})
}

// dispatching returns the context the plan executes under, which records in the
// evidence when the first statement leaves for the database. A rehearsal on the
// dev database runs under another context, so its statements do not count.
//
// It writes the apply log's started entry first, over session, the connection
// the plan executes on. Every path that executes a plan asks for its context
// here, so none of them can send a statement the log has not been told of.
func (r *applyRun) dispatching(ctx context.Context, session *dbschema.DatabaseConnection) context.Context {
	r.log.Start(ctx, session, migrator.SchemaApplyLogPlan{
		Name:       r.evidence.PlanName,
		Digest:     r.evidence.PlanDigest,
		Statements: len(r.evidence.Units),
	})
	return dispatchwitness.With(ctx, func() { r.evidence.Dispatched = true })
}

// finishLog writes the apply log's outcome entry, as the run's document will
// classify the run, for a run whose plan started executing. The lock session
// has returned by now, so the entry goes over the connection the log was
// opened with.
func (r *applyRun) finishLog(ctx context.Context, outcome atlasschema.ApplyOutcome, err error) {
	if r.log == nil {
		return
	}
	evidence := r.evidence
	evidence.Completed, evidence.Err = outcome, err
	r.log.Finish(ctx, applyLogOutcome(atlasschema.NewApplyReport(evidence)))
}

// applyLogOutcome is the outcome entry for a run its document reports as
// report. An outcome other than applied or failed is unknown: once a statement
// has left, nothing else is confirmed.
func applyLogOutcome(report atlasschema.ApplyReport) migrator.SchemaApplyLogOutcome {
	var entry migrator.SchemaApplyLogOutcome
	switch report.Outcome {
	case atlasschema.ApplyOutcomeApplied:
		entry.State = migrator.SchemaApplyLogApplied
	case atlasschema.ApplyOutcomeFailed:
		entry.State = migrator.SchemaApplyLogFailed
	default:
		entry.State = migrator.SchemaApplyLogUnknown
	}
	if report.Error != nil {
		entry.Error = report.Error.Message
	}
	if report.Failure == nil || report.Failure.Statement < 1 || report.Failure.Statement > len(report.Units) {
		return entry
	}
	entry.Position = report.Failure.Statement
	unit := report.Units[entry.Position-1]
	entry.Statement = unit.SQL
	if unit.Native != nil {
		entry.Statement = unit.Native.Text
	}
	return entry
}

// refuseEditWithJSON refuses --edit under --json. The document is for a
// program, and the editor waits for a person on the terminal. Whatever the
// editor writes shares standard output with the document, and a caller with no
// terminal has nobody to finish the edit.
//
// The refusal names the spelling that set --edit, because PTAH_EDIT exported
// in the environment is not on the command line the operator reads.
func refuseEditWithJSON(cmd *cobra.Command, opts schemaApplyOptions) error {
	if !opts.jsonOutput || !opts.edit {
		return nil
	}
	spelling := "--" + applyEditFlag
	if envName, fromEnv := cmdflags.AppliedEnvName(cmd.Flags(), applyEditFlag); fromEnv {
		spelling = envName
	}
	return fmt.Errorf(
		"%s cannot be combined with --%s: the JSON document is read by a program, and --%s waits for a person in an editor",
		spelling, applyJSONFlag, applyEditFlag)
}

// applySchema runs one apply and says how it ended. The outcome is empty when
// the error is not nil.
func applySchema(
	cmd *cobra.Command,
	opts schemaApplyOptions,
	lockSession schemaApplyLockSession,
	run *applyRun,
) (atlasschema.ApplyOutcome, error) {
	if cmd.Flags().Changed(applyPlanFlag) && strings.TrimSpace(opts.planPath) == "" {
		return "", fmt.Errorf("--%s must not be empty", applyPlanFlag)
	}
	// Resolved before the project file is read, so a malformed declaration
	// fails every apply and not only one whose desired state is a migration
	// directory.
	if opts.requireApproval && strings.TrimSpace(opts.planPath) == "" {
		return "", fmt.Errorf("--%s requires --%s", applyRequireApprovalFlag, applyPlanFlag)
	}
	if !opts.requireApproval {
		for _, name := range []string{approvalSignerFlag, approvalAllowedSignersFlag} {
			if cmd.Flags().Changed(name) {
				return "", fmt.Errorf("--%s requires --%s", name, applyRequireApprovalFlag)
			}
		}
	}

	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return "", err
	}
	opts.devServerDisposable = devServerDisposable
	if err := opts.replay.Attach(cmd); err != nil {
		return "", err
	}
	opts.runtime, err = engineruntime.Resolve(cmd.Context())
	if err != nil {
		return "", err
	}
	if err := sqlitevirtual.ValidateExplicitURLToggle(opts.dbURL); err != nil {
		return "", err
	}
	if err := refuseEditWithJSON(cmd, opts); err != nil {
		return "", err
	}
	if err := dbcli.CheckRunAttribution(opts.actor, opts.actorOrigin, opts.runReference); err != nil {
		return "", err
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return "", err
	}
	parent := cmd.Context()
	cmd.SetContext(projectCfg.WithSchemaData(parent))
	defer cmd.SetContext(parent)
	opts.checks = projectCfg
	opts.keepLog = projectCfg.SchemaApply.LogEnabled() && !opts.dryRun
	schemaSourceEnv, err := dbcli.SchemaSourceProjectEnv(cmd, projectCfg)
	if err != nil {
		return "", err
	}
	opts.rowRoots = schemaSourceEnv.RowFileRoots(opts.rootDirs, opts.schemaFiles)
	opts.dbURL = dbcli.EffectiveString(
		cmd,
		applyDBURLFlag,
		opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL),
	)
	opts.devURL = dbcli.EffectiveString(
		cmd,
		applyDevURLFlag,
		opts.devURL,
		projectCfg.StringValue(projectconfig.StringDevURL),
	)
	if err := opts.replay.RequireDatabase(applyDevURLFlag, opts.devURL); err != nil {
		return "", err
	}
	if strings.TrimSpace(opts.dbURL) == "" {
		return "", dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}
	if dialect, dialectErr := atlasurl.DialectFromURL(opts.dbURL); dialectErr == nil {
		if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
			return "", err
		}
	}
	if dialect, decided := schemaApplyLockURLDialect(cmd.Context(), opts.dbURL); decided {
		if err := decideSchemaApplyLockRequest(cmd, opts.dbURL, dialect); err != nil {
			return "", err
		}
	}
	if strings.TrimSpace(opts.planPath) != "" {
		// A plan fixes its scope. The env cannot narrow a saved plan.
		if err := dbcli.RefuseProjectInclude(projectCfg, "ptah schema apply --"+applyPlanFlag); err != nil {
			return "", err
		}
		return applySchemaPlanFile(cmd, opts, lockSession, run, projectCfg)
	}
	// Resolved as `schema compare` resolves it, so a project that names its
	// schemas in ptah.yaml has the comparison it previews applied. A saved plan
	// above uses its own recorded selection, never this project default.
	opts.schemaList, err = dbcli.EffectiveSchemas(cmd, opts.schemas, projectCfg.SchemasValue(), opts.dbURL)
	if err != nil {
		return "", err
	}
	if len(opts.rootDirs) == 0 && len(opts.schemaFiles) == 0 && len(opts.toURLs) == 0 {
		return "", fmt.Errorf(
			"a desired schema source is required: pass --%s and/or --%s, or --%s",
			applyRootDirFlag, applySchemaFileFlag, applyToFlag)
	}
	if err := atlasfilter.ValidateIncludeSelectors(opts.include, opts.runtime.Selections()); err != nil {
		return "", err
	}
	// After the --plan branch above, which runs under the selection the plan
	// file recorded when `schema plan` computed it.
	opts.exclude, opts.excludeSources, err = dbcli.EffectiveExclude(cmd, applyExcludeFlag, opts.exclude, projectCfg, opts.runtime.Selections())
	if err != nil {
		return "", err
	}
	opts.include, opts.includeSource, err = dbcli.EffectiveInclude(cmd, applyIncludeFlag, opts.include, projectCfg, opts.runtime.Selections())
	if err != nil {
		return "", err
	}
	if len(opts.toURLs) > 0 {
		// Classification rejects unsupported schemes and source conflicts, and
		// the dev-database requirement is checked here, before the target
		// database is contacted.
		set, err := atlassource.ClassifySet("--"+applyToFlag, opts.toURLs, atlassource.ProjectEnv{}, dbschema.NativeTargets(cmd.Context()))
		if err != nil {
			return "", err
		}
		if err := set.EnsureDevDatabase(opts.devURL); err != nil {
			return "", err
		}
	}
	txMode, err := migrateflags.ParseMigrationTxMode(opts.txMode)
	if err != nil {
		return "", err
	}
	lockTimeout, err := atlasschema.ParseApplyLockTimeout(opts.lockTimeout)
	if err != nil {
		return "", err
	}
	connectTimeout, err := dbcli.ProjectConnectTimeout(cmd, opts.connectTimeout, projectCfg)
	if err != nil {
		return "", err
	}

	var desired *schemamodel.Database
	loadOptions := schemaload.Options{
		RootDirs:        opts.rootDirs,
		Owners:          opts.runtime,
		SchemaFiles:     opts.schemaFiles,
		ProjectEnv:      schemaSourceEnv,
		EnvSelectorFlag: dbcli.SchemaSourceEnvSelectorFlag(cmd),
		PlainHTTP:       opts.plainHTTP,
	}
	if len(opts.rootDirs) > 0 || len(opts.schemaFiles) > 0 {
		declaredVars, varsErr := dbcli.DeclaredVars(cmd)
		if varsErr != nil {
			return "", varsErr
		}
		loadOptions.Vars = declaredVars
	}
	// What an artifact needs of its reader is decided before the target is
	// opened. A layer this build does not know refuses the whole artifact, and
	// a refusal after connecting has already opened the database with whatever
	// the credentials allow (ADR 0019, stokaro/ptah#3291). Everything else
	// reads against the target's dialect and is loaded below.
	resolved, isArtifact, err := schemaload.ResolveBeforeConnect(cmd.Context(), loadOptions)
	if err != nil {
		return "", err
	}
	if isArtifact {
		desired = resolved.Database
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	defer cancel()
	conn, err := connectTarget(connectCtx, opts.dbURL)
	if err != nil {
		return "", fmt.Errorf("connect to --%s: %w", applyDBURLFlag, errorkind.TargetConnection(err))
	}
	defer dbschema.CloseAndWarn(conn)
	run.openLog(conn, opts)

	if err := decideSchemaApplyLockForConnection(cmd, opts.dbURL, conn); err != nil {
		return "", err
	}

	if desired == nil && (len(opts.rootDirs) > 0 || len(opts.schemaFiles) > 0) {
		loadOptions.Dialect = conn.Info().Dialect
		loadOptions.NameFolding = conn.Info().NameFolding
		loadOptions.DatabaseURL = conn.Info().URL
		desired, err = schemaload.LoadContext(cmd.Context(), loadOptions)
		if err != nil {
			return "", err
		}
		// The sources are bound to the target's address. A rehearsal that
		// plans again on a dev database loads them bound to its address.
		opts.desiredFor = func(ctx context.Context, databaseURL string) (*schemamodel.Database, error) {
			again := loadOptions
			again.DatabaseURL = databaseURL
			return schemaload.LoadContext(ctx, again)
		}
	}

	// Every authoritative target action runs on one pinned session, under a
	// context that ends when the lock is lost. Where the lock lives on that
	// session (PostgreSQL, MySQL, MariaDB, SQL Server), losing the session
	// loses both, and the DDL fails with it. A YDB lock is a semaphore held by
	// a coordination session of its own, and an Oracle lock is a row lock held
	// by a pool session of its own, since the DDL commits and a commit gives a
	// row lock back. Losing either ends the context: the statement running
	// then is canceled, no later one starts, and the apply fails with the loss.
	var outcome atlasschema.ApplyOutcome
	runErr, releaseErr := lockSession(
		cmd.Context(),
		conn,
		"",
		lockTimeout,
		opts.lockScope(),
		func(ctx context.Context, session *dbschema.DatabaseConnection, lock *atlasschema.ApplyLock) error {
			noteUntakenPreviewLock(cmd, lock, session.Info().Dialect)
			var applyErr error
			outcome, applyErr = runSchemaApplyOnLockedSession(ctx, cmd, opts, session, desired, projectCfg, txMode, run)
			return applyErr
		},
	)
	warnSchemaApplyLockRelease(cmd, releaseErr)
	run.finishLog(cmd.Context(), outcome, runErr)
	if runErr != nil {
		return "", runErr
	}
	return outcome, nil
}

func runSchemaApplyOnLockedSession(
	ctx context.Context,
	cmd *cobra.Command,
	opts schemaApplyOptions,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	projectCfg projectconfig.Config,
	txMode migrator.MigrationTxMode,
	run *applyRun,
) (atlasschema.ApplyOutcome, error) {
	policy, err := nativeDiffPolicy(cmd, projectCfg)
	if err != nil {
		return "", err
	}
	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return "", err
	}
	plan, err := atlasschema.PrepareApply(ctx, conn, atlasschema.ApplyRuntimeOptions{
		RecheckTarget:            !opts.dryRun && !opts.autoApprove,
		Runtime:                  opts.runtime,
		ProjectRoots:             opts.rowRoots,
		DevURL:                   opts.devURL,
		Names:                    dbcli.URLNames(cmd, applyDBURLFlag, applyDevURLFlag, opts.devURL),
		DevServerDisposable:      opts.devServerDisposable,
		ToURLs:                   opts.toURLs,
		Desired:                  desired,
		DesiredFor:               opts.desiredFor,
		Exclude:                  opts.exclude,
		ExcludeSources:           opts.excludeSources,
		HistoryTables:            historyTables,
		Schemas:                  opts.schemaList,
		Include:                  opts.include,
		IncludeSource:            opts.includeSource,
		Policy:                   policy,
		ProtectedTables:          opts.protectedTables,
		UnmatchedProtectedTables: func(entries []string) { run.evidence.UnmatchedProtectedTables = entries },
		TxMode:                   txMode,
		DryRun:                   opts.dryRun,
		Diagnostics:              cmd.ErrOrStderr(),
		// The native surface warns before its confirmation prompt about the
		// tables of a schema it reads only because the URL pins no
		// search_path; see [schemascope.UndescribedRemovals].
		WarnUndescribedSchemas: true,
	})
	if err != nil {
		return "", err
	}
	run.evidence.Undecided = plan.Undecided()
	run.evidence.NotPlanned = plan.NotPlanned()
	run.evidence.Annotations = plan.Annotations()
	if !plan.HasChanges() {
		atlasschema.WriteUnitReports(run.human, nil, plan.Annotations())
		printNothingPlanned(run.human, run.evidence.Undecided, len(plan.Annotations()))
		return atlasschema.ApplyOutcomeNoChanges, nil
	}

	if plan.HasNativeUnits() || plan.HasInputReferences() {
		if err := opts.checks.SchemaCheck(nil); err != nil {
			return "", err
		}
		return applyNativeSchemaPlan(ctx, cmd, opts, conn, plan, run)
	}

	sqlText, err := plan.SQL()
	if err != nil {
		return "", err
	}
	statements, err := plan.Statements()
	if err != nil {
		return "", err
	}
	units, err := plan.SQLUnitReports()
	if err != nil {
		return "", err
	}
	if opts.edit {
		edited, err := editSchemaApplySQL(ctx, sqlText)
		if err != nil {
			return "", err
		}
		sqlText = edited
		statements = atlasschema.SplitApplyStatements(sqlText, conn.Info())
		if len(statements) == 0 {
			return "", fmt.Errorf("the edited plan contains no SQL statement. Nothing was applied")
		}
		// An edited statement may do something other than what was planned, so
		// the edited units carry no effects.
		units = atlasschema.SQLApplyUnitReports(statements)
	}
	if err := opts.checks.SchemaCheck(statements); err != nil {
		return "", err
	}
	printSchemaApplyPlan(run.human, sqlText)
	run.evidence.Units = units
	if err := plan.PreflightExecution(sqlText); err != nil {
		return "", err
	}
	if err := plan.PreflightSQLTransaction(statements); err != nil {
		return "", err
	}
	if err := mysqldefiner.Check(ctx, conn, "", statements); err != nil {
		return "", err
	}
	// The dev database rehearses the exact ordered statements that would be
	// applied — including edited SQL — and a failed rehearsal refuses the
	// apply before the target is touched.
	if err := plan.SimulateOnDev(ctx, atlasschema.SimulateOptions{
		DevURL:              opts.devURL,
		Names:               dbcli.URLNames(cmd, applyDBURLFlag, applyDevURLFlag, opts.devURL),
		TargetURL:           opts.dbURL,
		DesiredURLs:         opts.toURLs,
		Statements:          statements,
		DevServerDisposable: opts.devServerDisposable,
	}); err != nil {
		return "", err
	}
	// Every check a real run makes ahead of its prompt sits above this exit, so a
	// dry run refuses what the real run refuses, in the same words and under the
	// same outcome. A statement the writer would refuse, or one that gives an
	// object to a role the server cannot take it, is asked here on a real run
	// too: asked only as the statement is sent, the refusal follows the prompt
	// and the apply log's started entry, and --keep-log records a run that sent
	// nothing. The run asks again as it sends.
	if err := plan.CheckStatements(ctx, statements); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	if opts.dryRun {
		return atlasschema.ApplyOutcomeDryRun, nil
	}

	ok, err := confirmSchemaApply(cmd, opts, run.human, func() (atlasschema.PlanRating, error) {
		return plan.RatingOfSQL(ctx, sqlText)
	})
	if err != nil {
		return "", err
	}
	if !ok {
		return atlasschema.ApplyOutcomeCanceled, nil
	}

	if !opts.autoApprove {
		if err := plan.RecheckTarget(ctx, statements); err != nil {
			return "", err
		}
	}
	if err := plan.ExecuteSQL(run.dispatching(ctx, conn), sqlText); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	return atlasschema.ApplyOutcomeApplied, nil
}

// applySchemaPlanFile runs one apply of a saved plan file and says how it
// ended. The outcome is empty when the error is not nil.
func applySchemaPlanFile(
	cmd *cobra.Command,
	opts schemaApplyOptions,
	lockSession schemaApplyLockSession,
	run *applyRun,
	projectCfg projectconfig.Config,
) (atlasschema.ApplyOutcome, error) {
	if err := validateSchemaApplyPlanOptions(cmd); err != nil {
		return "", err
	}
	txMode, err := migrateflags.ParseMigrationTxMode(opts.txMode)
	if err != nil {
		return "", err
	}
	lockTimeout, err := atlasschema.ParseApplyLockTimeout(opts.lockTimeout)
	if err != nil {
		return "", err
	}
	path, err := schemafile.LocalFilePath(opts.planPath)
	if err != nil {
		return "", fmt.Errorf("--%s %q: %w", applyPlanFlag, opts.planPath, err)
	}
	// The file is read once. The approval is verified over these bytes, the
	// plan is decoded from them, the report's digest names them, and the
	// statements that run are theirs. A second read would let a file replaced
	// after the approval check execute bytes nobody approved.
	contents, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read plan file: %w", err)
	}
	// The approval gate runs before the plan is parsed and long before the
	// database is contacted: a plan nobody approved must not reach a
	// connection, and refusing after a connect would leave the operator
	// wondering what already ran (stokaro/ptah#1857).
	if opts.requireApproval {
		if err := requirePlanApproval(cmd, path, contents, opts.allowedSigners, opts.approvalSigner); err != nil {
			return "", err
		}
	}
	plan, planDigest, err := atlasschema.DecodePlanFile(contents, path)
	if err != nil {
		return "", err
	}
	run.evidence.PlanName = plan.Name
	run.evidence.PlanDigest = planDigest
	// The plan's `-- atlas:txmode` header is part of what was reviewed, so it
	// decides the transaction mode together with --tx-mode, under the rule
	// ptah-compat applies to the same file. It is resolved before the
	// connection, so a refused combination touches no database.
	txMode, err = atlasschema.ResolvePlanTxMode(txMode, path, plan.SQL())
	if err != nil {
		return "", err
	}
	connectTimeout, err := dbcli.ProjectConnectTimeout(cmd, opts.connectTimeout, projectCfg)
	if err != nil {
		return "", err
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	defer cancel()
	conn, err := connectTarget(connectCtx, opts.dbURL)
	if err != nil {
		return "", fmt.Errorf("connect to --%s: %w", applyDBURLFlag, errorkind.TargetConnection(err))
	}
	defer dbschema.CloseAndWarn(conn)
	run.openLog(conn, opts)

	if err := decideSchemaApplyLockForConnection(cmd, opts.dbURL, conn); err != nil {
		return "", err
	}

	// Fingerprint verification and execution share one pinned session, under
	// a context that ends when the lock is lost; see applySchema.
	var outcome atlasschema.ApplyOutcome
	runErr, releaseErr := lockSession(
		cmd.Context(),
		conn,
		"",
		lockTimeout,
		opts.lockScope(),
		func(ctx context.Context, session *dbschema.DatabaseConnection, lock *atlasschema.ApplyLock) error {
			noteUntakenPreviewLock(cmd, lock, session.Info().Dialect)
			var applyErr error
			outcome, applyErr = runSchemaApplyPlanFileOnLockedSession(ctx, cmd, opts, session, plan, txMode, run)
			return applyErr
		},
	)
	warnSchemaApplyLockRelease(cmd, releaseErr)
	run.finishLog(cmd.Context(), outcome, runErr)
	if runErr != nil {
		return "", runErr
	}
	return outcome, nil
}

func runSchemaApplyPlanFileOnLockedSession(
	ctx context.Context,
	cmd *cobra.Command,
	opts schemaApplyOptions,
	conn *dbschema.DatabaseConnection,
	plan atlasschema.PlanFile,
	txMode migrator.MigrationTxMode,
	run *applyRun,
) (atlasschema.ApplyOutcome, error) {
	plan, err := atlasschema.VerifyPlanTarget(ctx, conn, plan, opts.runtime)
	if err != nil {
		return "", err
	}
	// The plan step warned about these; a run that applies the saved file warns
	// again, from what the file recorded, so the apply reads them too.
	omissionnote.Report(ctx, cmd.ErrOrStderr(), plan.Omissions)

	printPlan(run.human, plan)
	run.evidence.Units = plan.UnitReports()
	run.evidence.Annotations = plan.Annotations
	if !plan.HasChanges() {
		// schema plan saves no plan that holds neither a statement nor a
		// note, so a plan with no statement holds notes, and the schema is
		// not synced.
		printNothingPlanned(run.human, schemadiff.Diagnostics{}, len(plan.Annotations))
		return atlasschema.ApplyOutcomeNoChanges, nil
	}
	if plan.HasNative() || plan.HasInputReferences() {
		if err := opts.checks.SchemaCheck(nil); err != nil {
			return "", err
		}
		return runSchemaApplyNativePlanFile(ctx, cmd, opts, conn, plan, txMode, run)
	}
	if err := opts.checks.SchemaCheck(plan.StatementSQL()); err != nil {
		return "", err
	}
	if err := plan.PreflightTransaction(txMode, conn); err != nil {
		return "", err
	}
	info := conn.Info()
	if err := atlasschema.PreflightApplyTransaction(
		info.Dialect, info.Capabilities, txMode, plan.StatementSQL(),
	); err != nil {
		return "", err
	}
	if err := mysqldefiner.Check(ctx, conn, "", plan.StatementSQL()); err != nil {
		return "", err
	}
	// As on a computed plan: the checks of a real run sit above this exit, and
	// the statement checks are asked here on a real run too.
	if err := atlasschema.CheckApplyStatements(ctx, conn, plan.StatementSQL()); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	if opts.dryRun {
		return atlasschema.ApplyOutcomeDryRun, nil
	}
	ok, err := confirmSchemaApply(cmd, opts, run.human, savedPlanRating(ctx, opts, conn, plan))
	if err != nil {
		return "", err
	}
	if !ok {
		return atlasschema.ApplyOutcomeCanceled, nil
	}

	if !opts.autoApprove {
		plan, err = atlasschema.VerifyPlanTarget(ctx, conn, plan, opts.runtime)
		if err != nil {
			return "", err
		}
	}
	conn.SchemaWriter().SetDryRun(false)
	if err := plan.Execute(run.dispatching(ctx, conn), conn, txMode); err != nil {
		return "", fmt.Errorf("apply schema changes: %w", err)
	}
	return atlasschema.ApplyOutcomeApplied, nil
}

// validateSchemaApplyPlanOptions rejects flags that would recompute or
// reshape the pre-approved plan: the plan file already fixes the desired
// schema, the exclude patterns, and the exact SQL that was reviewed.
//
// It also rejects the protected-table fence, which this path cannot decide.
// The computed path refuses a fenced row set only where its own statements
// change it, and a plan file records neither that nor anything it could be
// derived from: managed_rows names the row sets the plan read, and a table the
// plan creates has its rows inserted without a read. A fence accepted here
// would promise a check nothing makes.
//
// Changed is also set for a value a PTAH_* variable supplied, so an exported
// fence is refused as well, and the refusal names the variable rather than a
// flag the command line never carried.
func validateSchemaApplyPlanOptions(cmd *cobra.Command) error {
	const planning = "the plan file fixes the statements to run. Pass this option to `ptah schema plan`"
	conflicts := []struct {
		flag   string
		reason string
	}{
		{tablerebuild.FlagName, planning},
		{movedtables.FlagName, planning},
		{checkscan.FlagName, planning},
		{secretrotation.FlagName, planning},
		{dbcli.ProjectVarFlagName, planning},
		{applyToFlag, "the plan file already fixes the desired schema"},
		{applyRootDirFlag, "the plan file already fixes the desired schema"},
		{applySchemaFileFlag, "the plan file already fixes the desired schema"},
		{applyDevURLFlag, "the plan is already computed; there is nothing to re-plan on a dev database"},
		{applyExcludeFlag, "the plan file records the exclude patterns it was computed with"},
		{dbcli.IgnoreExtensionFlagName, "the plan file already fixes the planned statements; " +
			"pass --ignore-extension to `ptah schema plan`"},
		{applyEditFlag, "a pre-approved plan must execute exactly as reviewed; recompute the plan with `ptah schema plan` instead"},
		{dbcli.SchemasFlagName, "the plan file records the schemas it was computed at; pass --schemas to `ptah schema plan`"},
		{applyIncludeFlag, "the plan file already fixes the planned schema objects"},
		{applyProtectedTableFlag, "the fence is read when the plan is computed, and the plan file does not record " +
			"which declared row sets its statements change; pass it to `ptah schema plan --protected-table`, " +
			"which refuses to save a plan that would change a fenced table, and apply the plan without it"},
		{valuerounding.FlagName, "the plan file records the columns whose stored values it reads again before it runs; " +
			"pass it to `ptah schema plan` to save a plan that rounds them"},
	}
	flags := cmd.Flags()
	for _, conflict := range conflicts {
		if !flags.Changed(conflict.flag) {
			continue
		}
		source := "--" + conflict.flag
		if envName, fromEnv := cmdflags.AppliedEnvName(flags, conflict.flag); fromEnv {
			source = envName
		}
		return fmt.Errorf("ptah schema apply --%s cannot be combined with %s: %s", applyPlanFlag, source, conflict.reason)
	}
	return nil
}

// editSchemaApplySQL round-trips the planned SQL through the operator's
// editor ($VISUAL, then $EDITOR) via a temporary file and returns the edited
// text, which replaces the prepared plan for display, policy validation, and
// execution.
func editSchemaApplySQL(ctx context.Context, sqlText string) (string, error) {
	file, err := os.CreateTemp("", "ptah-schema-apply-*.sql")
	if err != nil {
		return "", fmt.Errorf("create schema apply edit file: %w", err)
	}
	path := file.Name()
	defer os.Remove(path)
	if _, err := file.WriteString(sqlText); err != nil {
		_ = file.Close()
		return "", fmt.Errorf("write schema apply edit file: %w", err)
	}
	if err := file.Close(); err != nil {
		return "", fmt.Errorf("close schema apply edit file: %w", err)
	}
	if err := editor.Open(ctx, "", path); err != nil {
		return "", err
	}
	edited, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read edited schema apply SQL: %w", err)
	}
	return string(edited), nil
}

// printNothingPlanned says that no statement was planned. It says the schema is
// synced only when the comparison withheld nothing and the plan holds no note:
// with an undecided object, the read did not look at something the desired
// schema declares, and "synced" would claim a check that did not run. A note is
// what the planner writes about a difference it plans no statement for, such
// as a change the target cannot make, so the schema did not converge either.
// The lines above it say what and why.
func printNothingPlanned(out io.Writer, undecided schemadiff.Diagnostics, notes int) {
	if notes > 0 {
		fmt.Fprintln(out, "No statements planned, but the plan holds the notes above, so the schema is not synced.")
	}
	if !undecided.Empty() {
		fmt.Fprintf(out, "No changes planned, but %s.\n", undecidednote.Summary(undecided))
		return
	}
	if notes > 0 {
		return
	}
	fmt.Fprintln(out, "Schema is synced, no changes to be made.")
}

// plannedSchemaChanges heads every plan schema apply and schema plan print,
// an SQL plan and a plan through a provider alike. Only a provider's plan
// holds native operations or approved inputs, and it is what a built-in
// engine plans as SQL, so the operator reads one heading either way.
const plannedSchemaChanges = "Planned schema changes:"

func printSchemaApplyPlan(out io.Writer, sqlText string) {
	fmt.Fprintln(out, plannedSchemaChanges)
	fmt.Fprintln(out, strings.TrimSpace(sqlText))
}

// confirmSchemaApply asks for the approval, beside the plan's rating, on the
// stream a person reads the plan on. rate runs only when there is a prompt, so an
// auto-approved run does what it does without one.
func confirmSchemaApply(cmd *cobra.Command, opts schemaApplyOptions, prompt io.Writer, rate func() (atlasschema.PlanRating, error)) (bool, error) {
	if opts.autoApprove {
		fmt.Fprintln(prompt, "Auto-approval enabled; applying schema changes.")
		return true, nil
	}
	atlasschema.WritePlanRating(prompt, rate)
	fmt.Fprint(prompt, "Apply these schema changes? Type 'YES' to confirm: ")
	var confirmation string
	if _, err := fmt.Fscan(cmd.InOrStdin(), &confirmation); err != nil {
		return false, fmt.Errorf("read schema apply confirmation: %w", err)
	}
	if confirmation != "YES" {
		fmt.Fprintln(prompt, "Schema apply canceled.")
		return false, nil
	}
	fmt.Fprintln(prompt)
	return true, nil
}

// savedPlanRating rates a plan file for the prompt that approves it.
func savedPlanRating(
	ctx context.Context,
	opts schemaApplyOptions,
	conn *dbschema.DatabaseConnection,
	plan atlasschema.PlanFile,
) func() (atlasschema.PlanRating, error) {
	return func() (atlasschema.PlanRating, error) {
		assessments, ok := opts.runtime.(safety.Runtime)
		if !ok {
			return atlasschema.PlanRating{}, errors.New("the engine runtime cannot judge a plan's statements")
		}
		return plan.Rating(ctx, assessments, conn.Info().Dialect)
	}
}

// warnSchemaApplyLockRelease reports cleanup separately from the operation.
// The session wrapper has already discarded the physical connection, so a
// failed release cannot leave it in the pool with a lock still attached.
func warnSchemaApplyLockRelease(cmd *cobra.Command, err error) {
	if err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: failed to release schema apply lock: %v\n", err)
	}
}

// decideSchemaApplyLockRequest answers a lock timeout aimed at a target whose
// dialect has no session advisory lock. A typed --lock-timeout is refused; a
// value that reached the flag from PTAH_LOCK_TIMEOUT gets a note on stderr and
// the apply goes on unlocked. A dialect that locks takes either spelling, and
// so does a target an executable provider serves with a lock service; see
// [decideSchemaApplyLockForConnection].
//
// A bound on a wait the target never makes is an instruction with nowhere to
// go, and taking it silently is what stokaro/ptah#3411 reports.
//
// The caller decides twice, because the dialect a URL names is not always the
// one it reaches. From --db-url the answer lands before the connection, which
// is what lets a sqlite:// refusal arrive without creating the file. From the
// connected dialect it lands after, which is the only place a PostgreSQL-wire
// server can be told apart from PostgreSQL; see
// [decideSchemaApplyLockForConnection].
//
// Only the command line refuses, because PTAH_LOCK_TIMEOUT is not this
// command's variable. `ptah migrations up` and `ptah migrations down` register
// a --lock-timeout of their own, which the same binding fills, and there it
// bounds each migration's statement lock rather than a wait for a session
// advisory lock. An operator who exports the variable for a versioned workflow
// has said nothing about this apply, and "remove PTAH_LOCK_TIMEOUT" would tell
// them to break the configuration it does belong to. A typed --lock-timeout is
// addressed to this command and to nothing else, which is the reading
// [cmdflags.SetOnCommandLine] exists for.
//
// Presence decides, not the value: `--lock-timeout ""` asks for an unbounded
// wait, which is equally a wait this target never makes, so reading the string
// would take that spelling in silence.
func decideSchemaApplyLockRequest(cmd *cobra.Command, dbURL, dialect string) error {
	// A docker:// URL names a dev engine Ptah would start, not a target that
	// exists. DialectFromURL reads the engine out of it, ConnectToDatabase has
	// no arm for the scheme, and an operator who passed one to --db-url has to
	// read that refusal rather than one about a lock on a database they never
	// named.
	if atlasurl.IsDockerURL(dbURL) {
		return nil
	}
	flags := cmd.Flags()
	if envName, fromEnv := cmdflags.AppliedEnvName(flags, applyLockTimeoutFlag); fromEnv {
		noteSchemaApplyLockIgnored(cmd, envName, dialect)
		return nil
	}
	if !cmdflags.SetOnCommandLine(flags, applyLockTimeoutFlag) {
		return nil
	}
	return atlasschema.EnsureApplyLockSupported("--"+applyLockTimeoutFlag, dialect)
}

// decideSchemaApplyLockForConnection repeats the decision against the target
// the connection reached, which is the authoritative one.
//
// A session an executable provider opened answers with its own lock service,
// never with a dialect name: the provider takes the lock, as YDB's does on a
// coordination node, so --lock-timeout bounds a real wait there, and
// PTAH_LOCK_TIMEOUT earns no note. A provider session without a lock service
// is refused by the acquisition itself, on every run, so it is not decided
// here either.
//
// A PostgreSQL-wire URL does not name its product. [dbschema.ConnectToDatabase]
// reads the server's own banner and answers cockroachdb or yugabytedb for a
// server that names itself, so `postgres://` reaches a target that may have no
// session advisory lock. Deciding from the URL alone applies unlocked under an
// explicit --lock-timeout, against CockroachDB.
//
// A SQL connection is decided only where the server disagrees with what the
// URL decided, so the note an environment-set timeout earns is written once
// rather than per decision. A URL that was not decided before the connection
// opened -- one whose dialect did not resolve, or one a provider serves that
// reached a SQL connection anyway -- is decided here.
func decideSchemaApplyLockForConnection(
	cmd *cobra.Command,
	dbURL string,
	conn *dbschema.DatabaseConnection,
) error {
	if service, err := conn.SessionLocker(); err != nil || service != nil {
		return nil
	}
	connected := conn.Info().Dialect
	if urlDialect, decided := schemaApplyLockURLDialect(cmd.Context(), dbURL); decided && urlDialect == connected {
		return nil
	}
	return decideSchemaApplyLockRequest(cmd, dbURL, connected)
}

// schemaApplyLockURLDialect returns the dialect the lock decision before the
// connection reads from dbURL, and whether that decision is made there at all.
//
// It is not made for a URL an executable provider serves under ctx. Whether
// such a target locks is its session's answer, which only exists once the
// connection is open, and a provider may serve a scheme that also names a
// built-in dialect. The URL's dialect is no evidence about the provider's
// lock in either direction, so reading it would refuse a timeout the provider
// honors.
func schemaApplyLockURLDialect(ctx context.Context, dbURL string) (string, bool) {
	if _, provided := providerurl.Provided(ctx, dbURL); provided {
		return "", false
	}
	dialect, err := atlasurl.DialectFromURL(dbURL)
	return dialect, err == nil
}

// noteSchemaApplyLockIgnored reports an environment-set lock timeout that this
// target drops. The variable is shared with the versioned commands, so the note
// says which spelling refuses instead of leaving the operator to find out by
// typing it.
func noteSchemaApplyLockIgnored(cmd *cobra.Command, envName, dialect string) {
	if atlasschema.ApplyLockSupported(dialect) {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"note: %s is ignored here: dialect %q has no schema apply lock, so this apply runs unlocked. "+
			"The variable also sets --%s on \"ptah migrations up\", so only a typed --%s refuses\n",
		envName, dialect, applyLockTimeoutFlag, applyLockTimeoutFlag)
}
