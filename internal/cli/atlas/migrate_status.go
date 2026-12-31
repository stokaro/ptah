package atlas

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/migrationwrite"
)

type atlasMigrateStatusOptions struct {
	url             string
	dir             string
	dirFormat       string
	atlasEnv        string
	revisionsSchema string
	format          string
	// noRepeatableRecord is set under the strict policy, whose reference keeps
	// no record of repeatable migrations; see
	// [atlasmigrate.StatusOptions.NoRepeatableRecord].
	noRepeatableRecord bool
}

func newAtlasMigrateStatusCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	opts := atlasMigrateStatusOptions{
		dir:                "file://migrations",
		dirFormat:          atlasDirFormatDefault,
		noRepeatableRecord: policy.IsStrictCE(),
	}
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show migration status",
		Long: `Report Atlas migration status for a live database and migration directory.

Native Ptah equivalent: ptah migrations status with Atlas revision-table
metadata.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAtlasMigrateStatus(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&opts.url, "url", "u", "", "Database URL")
	flags.StringVar(&opts.dir, "dir", opts.dir, "Migration directory URL")
	flags.StringVar(&opts.dirFormat, "dir-format", opts.dirFormat, "Migration directory format")
	flags.StringVar(&opts.revisionsSchema, "revisions-schema", "", "Schema for the revision table")
	dbcli.RefuseEmptyHistoryEnv(flags, "revisions-schema", dbcli.OmittedRevisionsSchema)
	registerAtlasFormat(cmd, &opts.format, "Atlas Go template output format")
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("name the migration directory with --dir"))
	return cmd
}

//nolint:gocognit,gocyclo // Status modes share revision reads and branch only for the selected output.
func runAtlasMigrateStatus(
	cmd *cobra.Command,
	opts atlasMigrateStatusOptions,
) (runErr error) {
	migrationsEngine, err := migrationsEngineFromEnv()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	repeatables, err := resolveAtlasRepeatableMigrations()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatOutput := cmd.Flags().Changed("format")
	project, loaded, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer closeAtlasProject(&project, &runErr)
	projectCfg := project.Config
	// The verb has no --exec-order, so the project file alone sets the order an
	// apply of this directory runs under.
	execOrder, err := migrateflags.ParseExecOrder(projectCfg.StringValue(projectconfig.StringMigrationExecOrder).Value)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if loaded {
		opts.url = dbcli.EffectiveString(
			cmd,
			"url",
			opts.url,
			projectCfg.StringValue(projectconfig.StringDatabaseURL),
		)
		opts.dir = dbcli.EffectiveString(
			cmd,
			"dir",
			opts.dir,
			projectCfg.StringValue(projectconfig.StringMigrationDir),
		)
		opts.dirFormat = dbcli.EffectiveString(
			cmd,
			"dir-format",
			opts.dirFormat,
			projectCfg.StringValue(projectconfig.StringMigrationFormat),
		)
		opts.atlasEnv = dbcli.EffectiveString(
			cmd,
			dbcli.EnvFlagName,
			opts.atlasEnv,
			projectCfg.StringValue(projectconfig.StringEnvName),
		)
		opts.revisionsSchema = dbcli.EffectiveString(
			cmd,
			"revisions-schema",
			opts.revisionsSchema,
			projectCfg.StringValue(projectconfig.StringMigrationRevisionsSchema),
		)
		formatValue := projectCfg.StringValue(projectconfig.StringFormatMigrateStatus)
		opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
		formatOutput = formatOutput || formatValue.Present
	}
	// The scheme refusal runs before everything this command body validates,
	// and the position is measured rather than chosen. On the pinned community
	// binary `migrate status --dir mig` beats a missing --url, an
	// unknown --dir-format and a malformed --format template with
	// `missing scheme for dir url. Did you mean "file://mig"?`; the control
	// `--dir file://mig --dir-format nosuchfmt` prints `unknown dir format
	// "nosuchfmt"`, so the dir-format diagnostic is reachable and only the
	// scheme outranks it.
	dirFromProject, err := migrationDirFromProject(cmd, loaded, projectCfg, opts.dir)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateAtlasMigrateStatusOptions(opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The flag value is validated here, before --format and before --dir is
	// parsed, because that is where it was validated when only the Atlas layout
	// was accepted: moving the whole resolution below --dir would change which
	// diagnostic an invocation carrying two bad values prints. The query
	// spelling cannot be resolved yet — it lives in --dir — so this pass sees
	// the configured value alone and the two are combined below.
	if _, err := resolveAtlasVerbDirFormat(cmd.ErrOrStderr(), "status", opts.dirFormat, nil); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The variable changes which helpers a --format template may call, so a
	// malformed value fails this run whether or not it renders a template.
	if _, err := atlasreport.ResolveTemplateExtensions(); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if formatOutput {
		if err := validateAtlasMigrateStatusFormat(opts.format); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if err := atlasreport.ValidateMigrateStatusTemplate(opts.format); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}

	var localDir atlasargs.LocalDir
	if dirFromProject {
		localDir, err = project.resolveProjectMigrationDir(opts.dir)
	} else {
		// The scheme was already required above, where the measured ordering
		// puts it.
		localDir, err = project.resolveMigrationDirFlag(cmd.Context(), opts.dir)
	}
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	format, err := resolveAtlasVerbDirFormat(cmd.ErrOrStderr(), "status", opts.dirFormat, localDir.Query)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	source, err := project.captureLocal(localDir)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	captured, err := captureAtlasDirSource(source.FileSystem, format)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	// Integrity gate (#974). Reporting status on a directory whose atlas.sum is
	// missing or stale is the most misleading failure of the set: a removed
	// migration reports "Database is up to date". Measured against the pinned
	// community binary v1.3.0, `migrate status` refuses such a directory exactly
	// as `migrate validate` and `migrate apply` do.
	//
	// Placement is measured, not stylistic. The refusal precedes the database
	// connection (it is emitted even when --url is unreachable) and it covers a
	// directory resolved from atlas.hcl as well as one named by --dir, which is
	// why it sits here rather than beside the flag parsing.
	//
	// Both branches are reachable: a foreign layout is gated over
	// the file set atlas.sum covers for THAT layout, before it is converted.
	//
	// Returned bare on purpose — cmdutil.Fail would prepend `error: ` and move
	// the message off the stream the community binary writes it to.
	if err := verifyAtlasApplyChecksum(cmd, captured.gateFS(), format); err != nil {
		return err
	}
	dir := source.Display
	migrationFS, identity, err := captured.identifiedMigrationFS(dir)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	if err := atlasDatabaseURLDiagnostic(contextOrBackground(cmd), opts.url); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	tokens, err := captured.versionTokens()
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	linearity, err := flywayLinearityOperands(captured.gateFS(), format)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate status --dir: %w", err))
	}
	sourceVersions := linearity.sourceVersions
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToServer(connectCtx, opts.url)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("error connecting to database: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)

	// Strict mode keeps no record of repeatable migrations, so it reads no R__
	// file as one.
	readsRepeatables := atlasReadsRepeatables(repeatables, format) && !opts.noRepeatableRecord
	result, err := atlasmigrate.Status(cmd.Context(), conn, atlasmigrate.StatusOptions{
		MigrationsEngine: migrationsEngine,
		Dir:              dir,
		FS:               migrationFS,
		AtlasEnv:         opts.atlasEnv,
		// The schema as given, so the migrator places Atlas's table and
		// refuses a history it would read past, as apply and down do.
		RevisionsSchema:    opts.revisionsSchema,
		RevisionVersions:   sourceVersions,
		RevisionTypes:      linearity.revisionTypes,
		RepeatableVersions: linearity.repeatableVersions,
		Identity:           identity,
		Repeatables:        readsRepeatables,
		NoRepeatableRecord: opts.noRepeatableRecord,
		StringLinearity:    true,
	})
	if err != nil {
		return cmdutil.Fail(cmd, remapAtlasExactIdentityError(atlasRepeatablesHint(err), sourceVersions))
	}
	// A history an apply of this directory refuses is not up to date, so the
	// status names the refusal instead of a state.
	if err := checkFlywayBaselineHistory(linearity.baseline, execOrder, atlasmigrate.ApplyPlan{
		Status:    result.Status,
		Revisions: result.AppliedRevisions,
	}); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if result.HistoryError != nil {
		return cmdutil.Fail(cmd, remapAtlasExactIdentityError(result.HistoryError, sourceVersions))
	}
	reportOpts := atlasreport.MigrateStatusOptions{
		Driver:           conn.Info().Dialect,
		URL:              opts.url,
		Dir:              atlasStatusDirURL(opts.dir, opts.dirFormat),
		FS:               migrationFS,
		Status:           result.Status,
		AppliedRevisions: result.AppliedRevisions,
		RevisionVersions: tokens.revisionVersions(),
		Repeatables:      readsRepeatables,
		StringOrder:      migrationwrite.ReadsNativeAtlasDir(format),
	}
	if formatOutput {
		if err := atlasreport.WriteMigrateStatusFormat(cmd.OutOrStdout(), opts.format, reportOpts); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return nil
	}
	if err := writeAtlasMigrateStatusDefault(cmd, reportOpts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return nil
}

// validateAtlasMigrateStatusOptions deliberately does not require --url.
//
// The pinned community binary v1.3.0 has no required-flag check on this verb:
// an absent --url is opened as the empty string, and the client layer answers
// `sql/sqlclient: missing driver`. Measured, that refusal also loses to the
// directory checksum gate -- `migrate status --dir <unhashed>` with no --url
// prints `checksum file not found` -- which is the order this body already
// runs in once the URL is left to the open. The gate in front of
// dbschema.ConnectToDatabase above is what answers instead; see
// internal/cli/atlas/compat_url_diagnostic.go.
func validateAtlasMigrateStatusOptions(opts atlasMigrateStatusOptions) error {
	if opts.dir == "" {
		return fmt.Errorf("migrations directory is required")
	}
	return nil
}

func validateAtlasMigrateStatusFormat(format string) error {
	if strings.TrimSpace(format) == "" {
		return fmt.Errorf("--format must not be empty")
	}
	return nil
}

// writeAtlasMigrateStatusDefault writes the mirrored Atlas status report
// (stokaro/ptah#1102).
//
// This verb is the one a deploy pipeline parses with a machine rather than
// reads, so its field names, sentinel strings and value encodings are the
// interface, not a wording preference — separate from the deliberate prose
// divergence settled on `migrate lint` in #1062/#1078. A block of Ptah's own
// here (`=== MIGRATION STATUS ===`, `Current Version: 0`, `Status: Database is
// up to date`) shares no line with the community binary, so
// `grep -q 'Migration Status: OK'` as a deploy gate never fired, `-- Current
// Version:` matched nothing, and `Next Version:` had no counterpart at all —
// while both binaries exited 0, so nothing caught it.
//
// Native `ptah migrations status` deliberately keeps its own block, including
// its own counts and its `Dirty Migration:` line: the two surfaces are allowed
// to differ and only the compat one is a contract. `--format` is not a
// substitute either, because a caller has to already know it is not talking to
// the binary being mirrored in order to pass one.
//
// The rendering lives in internal/atlasreport beside the `--format` model so
// the two paths agree on Current, Next, the file counts and the failure by
// construction rather than by two implementations staying in step.
func writeAtlasMigrateStatusDefault(cmd *cobra.Command, opts atlasreport.MigrateStatusOptions) error {
	return atlasreport.WriteMigrateStatusText(cmd.OutOrStdout(), opts)
}

// atlasStatusDirURL is the directory URL a status report carries in .Env.Dir:
// the URL as given, with the layout of --dir-format or migration.format added
// when the URL names none. The pinned community binary v1.4.0 writes the same,
// with the query keys in order, and adds nothing for an empty --dir-format.
func atlasStatusDirURL(raw, dirFormat string) string {
	value := raw
	if !strings.Contains(value, "://") {
		value = "file://" + value
	}
	base, rawQuery, _ := strings.Cut(value, "?")
	query, err := url.ParseQuery(rawQuery)
	if err != nil || dirFormat == "" || query.Has(atlasmigrate.DirFormatQueryKey) {
		return value
	}
	query.Set(atlasmigrate.DirFormatQueryKey, dirFormat)
	return base + "?" + query.Encode()
}
