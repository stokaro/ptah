package atlas

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"
	"unicode"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/safety"
)

type atlasSchemaPlanOptions struct {
	atlasSchemaPlanTransitionFlags
	// verb is the Atlas command the operator invoked. `schema plan new`
	// delegates to the same run function, and a diagnostic naming the wrong
	// command is a diagnostic the operator cannot act on.
	verb       string
	name       string
	nameFormat string
	output     string
	save       bool
	dryRun     bool
	edit       bool
	// directives are the --directive values, normalized and refused at parse
	// time; see [atlasschema.PlanDirectives]. Only the parent verb registers
	// the flag, so this is empty on every sub-verb.
	directives []atlasschema.PlanDirective
}

type atlasSchemaPlanOutputMode uint8

const (
	atlasSchemaPlanDefaultOutput atlasSchemaPlanOutputMode = iota
	atlasSchemaPlanExplicitOutput
)

func newAtlasSchemaPlanCommand() *cobra.Command {
	opts := atlasSchemaPlanOptions{verb: atlasSchemaPlanVerb}
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Plan a declarative migration for a schema transition",
		Long: `Atlas OSS ` + "`atlas schema plan`" + ` command path.

Atlas gates schema plan behind the Atlas Pro registry approval flow. Ptah
implements the open local replacement: the plan is computed from the --from
target database to the local --to schema files and saved as a local plan
file. The default format is the Atlas ` + "`.plan.hcl`" + ` shape (one plan block with
from/to fingerprints and the migration SQL), so the saved file is readable by
Atlas's own plan reader; an --output path ending in .json writes Ptah's
native fingerprinted JSON plan (format version 1) instead. With --include,
Ptah selects objects on both sides and uses JSON by default. An explicit
output path must end in .json to keep that selection. The from/to
values in a ` + "`.plan.hcl`" + ` are Ptah's sha256 fingerprints — the official Atlas
binary parses the file but verifies its own hashes, which have no local
recipe.
` + "`atlas schema apply --plan file://<path>`" + ` executes the saved plan after
verifying it against the live database, so a reviewed plan is exactly what
runs. Pass --save or --output <path> to write the plan file; without either,
the plan document prints to stdout (--dry-run does the same explicitly).
--auto-approve is accepted for Atlas CLI compatibility: a locally saved plan
file is approved by operator review, so there is no prompt to skip.
--skip-lint is accepted as an explicit no-op: this command runs no lint step,
so there is nothing to skip.
--edit opens the planned SQL in $VISUAL, then $EDITOR, and saves the plan
rebuilt from the edited text; severity and the destructive marker are
re-derived from what you wrote, and an edit that leaves no statement is
refused. Statement text round-trips verbatim, comments included, so quitting
the editor without changing anything yields the same plan document as no
--edit at all. The recorded to-fingerprint still describes the schema the plan
was computed against, which edited SQL may no longer reach — ` + "`schema apply`" + `
replays an Atlas-format plan on a dev database and requires it to converge on
--to, but a native .json plan carries no such check.
--name-format computes the plan name from a Go template over .FromHash and
.ToHash, which expose this plan's own digest bytes in Atlas's untagged Base64
representation; it cannot be combined with --name. Standard Base64 can contain
/, so a rendered path separator requires an explicit --output. When --env is set, the
selected atlas.hcl env can provide url
(the --from target), schema.src, dev, exclude, schema.mode, and supported
diff policy values. Registry-bound planning (--push, --pending, --repo) and
--lock-timeout remain unimplemented.
--format renders the plan through a Go template instead of printing the plan
document, and selects the output rather than adding to it: a plan asked to be
saved is still saved. The payload is Ptah's own -- Atlas publishes help text
for this flag and no shape a template could be written against -- and it is
documented under Reference / Atlas compatibility.
--directive writes a migration directive into the plan file, in the leading
comment block its readers honor. Two keys are accepted, and both do something:
` + "`atlas:txmode none`" + ` and ` + "`atlas:txmode file`" + ` select how
` + "`schema apply --plan`" + ` executes the plan, and ` + "`atlas:nolint`" + `
silences a rule in ` + "`schema plan lint`" + `. Anything else is refused
rather than recorded, so a directive in a plan file is one something acts on.

Standard Base64 contains "/", so about one schema in six gives a twelve-character
window that is not a legal file name. .FromHashSafe and .ToHashSafe carry the
same digest bytes in the URL-safe alphabet and are always usable:

    --name-format 'plan_{{ slice .ToHashSafe 0 12 }}'


Three local sub-verbs are implemented: ` + "`new`" + ` creates a plan file for the
transition, ` + "`validate`" + ` checks an existing plan file against it, and
` + "`lint`" + ` checks it and then reports what the migration lint rules find in
its SQL. The registry sub-verbs (approve, list, pull, push, rm) and the
` + "`test`" + ` sub-verb remain unimplemented.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAtlasSchemaPlan(cmd, opts)
		},
	}
	flags := cmd.Flags()
	registerAtlasSchemaPlanTransitionFlags(flags, &opts.atlasSchemaPlanTransitionFlags)
	flags.StringVar(&opts.name, "name", "", "Plan name recorded in the plan file")
	flags.StringVar(&opts.nameFormat, "name-format", "", "Go template used to compute the plan name (standard Base64 may render '/', which requires --output)")
	flags.StringVarP(&opts.output, "output", "o", "", "Plan file output path (default <name>"+atlasschema.PlanFileSuffixHCL+"; a .json path writes the native JSON plan format)")
	flags.BoolVar(&opts.save, "save", false, "Save the plan to a local plan file")
	flags.BoolVar(&opts.dryRun, "dry-run", false, "Print the plan file document without saving it")
	flags.BoolVar(&opts.edit, "edit", false, "Edit the plan in the terminal editor")
	// Accepted as an explicit no-op: `schema plan` runs no lint step, so there
	// is nothing for --skip-lint to skip. Refusing it would break a Pro
	// pipeline that passes it, and honoring it cannot loosen a check that does
	// not exist. Pinned by TestSchemaPlanSkipLintIsANoOp — if this verb ever
	// starts linting what it plans, that test goes red and this comment stops
	// being true. `schema plan lint` is a separate verb over a saved plan file
	// and does not put a lint step here for --skip-lint to reach.
	flags.Bool("skip-lint", false, "Skip linting the migration plan")
	// The remaining hosted plan flags are declared for CLI-surface parity
	// and rejected loudly in validateAtlasSchemaPlanOptions: their behavior is
	// either bound to a remote registry or not implemented yet. The rest of
	// the rejected set is registered by registerAtlasSchemaPlanTransitionFlags,
	// which the local sub-verbs share; --push, --pending and --directive are
	// registered here because the Atlas help capture shows them only on the
	// parent verb.
	flags.Bool("push", false, "Push the plan to a remote registry")
	flags.Bool("pending", false, "Push the plan in a pending state")
	flags.StringArrayP("directive", "d", nil, "Directives for the migration plan")
	cmd.MarkFlagsMutuallyExclusive("save", "dry-run")
	cmd.MarkFlagsMutuallyExclusive("output", "dry-run")
	// Both spell the same field. Atlas registers both and its precedence is
	// unmeasured (Atlas publishes help text only), so refusing the
	// combination is preferred over silently picking a winner and writing a
	// differently named plan file than the operator asked for.
	cmd.MarkFlagsMutuallyExclusive("name", "name-format")
	// A plan name written positionally is a common enough slip to be worth
	// answering precisely: this command reads the name from --name and reads
	// nothing positional, so a positional is refused rather than accepted and
	// dropped, and the refusal names the flag the value belongs on.
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("pass the plan name via --name"))
	cmd.AddCommand(newAtlasSchemaPlanNewCommand())
	cmd.AddCommand(newAtlasSchemaPlanValidateCommand())
	cmd.AddCommand(newAtlasSchemaPlanLintCommand())
	// The remaining sub-verbs stay unsupported-boundary stubs, and one of them
	// is a stub for a different reason than the rest: approve, list, pull, push
	// and rm take --url and arbitrate plan state in a remote registry, which the
	// local plan-file workflow replaces. `test` is not among them: it consumes
	// `.test.hcl` case files, and those are parsed (stokaro/ptah#1211).
	addAtlasUnsupportedCommands(cmd, []atlasUnsupportedVerb{
		{use: "approve", short: "Approve a plan in a remote registry"},
		{use: "list", short: "List plans in a remote registry"},
		{use: "pull", short: "Pull a plan from a remote registry"},
		{use: "push", short: "Push a plan to a remote registry"},
		{use: "rm", short: "Remove a plan from a remote registry"},
	})
	// `test` left this list in stokaro/ptah#1211: it takes no --url and is
	// entirely local, so nothing about it depended on a registry.
	cmd.AddCommand(newAtlasSchemaPlanTestCommand())
	return cmd
}

func runAtlasSchemaPlan(cmd *cobra.Command, opts atlasSchemaPlanOptions) error {
	// Before the first early return, so a malformed value fails every plan.
	requests, err := resolveAtlasPlanningRequests()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	transition, policy, err := resolveAtlasSchemaPlanTransitionConfig(
		cmd, opts.verb, opts.atlasSchemaPlanTransitionFlags)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	policy = requests.applyTo(policy)
	opts.atlasSchemaPlanTransitionFlags = transition
	if err := validateAtlasSchemaPlanOptions(cmd, opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.directives, err = resolveAtlasSchemaPlanDirectives(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	// A MySQL or MariaDB URL that names no database is the whole server, as
	// `schema apply` reads it, so the plan is the one apply would compute.
	conn, err := dbschema.ConnectToServer(connectCtx, opts.fromURLs[0])
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --from: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)

	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	runtime, err := atlasRuntime(cmd.Context(), opts.fromURLs, "")
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	plan, err := atlasschema.PreparePlanFile(cmd.Context(), conn, atlasschema.PlanFileOptions{
		Runtime:       runtime,
		ProjectRoots:  atlasRowFileRoots(cmd),
		Name:          opts.name,
		DevURL:        opts.devURL,
		ToURLs:        opts.toURLs,
		ToSources:     opts.toSources,
		Include:       opts.include,
		IncludeSource: opts.includeSource,
		Exclude:       opts.exclude,
		Policy:        policy,

		// Atlas-compatible surface; see internal/cli/atlas/schema_apply.go.
		IgnoreUnknownHCLNames: true,
		SQLTypeNames:          sqlschema.EngineTypeNames,
		ExcludeSources:        opts.excludeSources,
		Vars:                  schemaVars,
		Diagnostics:           cmd.ErrOrStderr(),
		// The bound of the --from connection above; the Atlas CLI has no
		// --connect-timeout.
		ConnectTimeout: dbcli.DefaultConnectTimeout,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if plan.HasInputReferences() && opts.edit {
		return cmdutil.Fail(cmd, fmt.Errorf("approved execution inputs cannot be edited as SQL; edit the desired schema and plan again"))
	}
	if plan.HasNative() && opts.edit {
		return cmdutil.Fail(cmd, fmt.Errorf("a native operation cannot be edited as SQL; edit the desired schema and plan again"))
	}

	plan, err = plan.WithDirectiveHeader(cmd.Context(), runtime, opts.directives)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if !plan.HasChanges() {
		// With --format the operator asked for a document to parse, and a
		// synced schema is one of its answers. Printing the sentence here
		// instead would hand a JSON consumer a line of English on the one
		// outcome it is most likely to hit.
		if opts.format != "" {
			return writeAtlasSchemaPlanFormat(cmd, opts.format, plan)
		}
		if len(plan.Annotations) == 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "Schema is synced, no changes to be made.")
			return nil
		}
		// Notes and no statement: a difference the target cannot apply, such
		// as a generated column whose expression it cannot change. There is
		// nothing to save or push, and the Atlas .plan.hcl format has no field
		// for the notes, so print them as schema apply does and save nothing.
		atlasschema.WriteUnitReports(cmd.ErrOrStderr(), nil, plan.Annotations)
		fmt.Fprintln(cmd.OutOrStdout(), nothingPlannedMessage(len(plan.Annotations))+".")
		return nil
	}
	// Everything that can refuse the plan without looking at its statements
	// runs before the editor. An edit is operator work, and throwing it away
	// over a format or naming problem that was decidable beforehand loses it
	// for nothing: the editor's buffer is a temporary file this command
	// deletes. Nothing below depends on the statement text — the name template
	// reads only the fingerprints as they were planned.
	outputPath := strings.TrimSpace(opts.output)
	outputMode := atlasSchemaPlanOutputModeFor(outputPath)
	format := atlasSchemaPlanFormat(outputPath)
	if outputPath == "" && len(plan.Include) > 0 {
		// Only JSON can keep the selection for the target check.
		format = atlasschema.PlanFormatJSON
	}
	if err := atlasschema.CheckPlanFormatSupported(plan, format); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	nameSource := "--name"
	switch {
	case opts.nameFormat != "":
		nameSource = "--name-format"
		plan.Name, err = renderAtlasSchemaPlanName(opts.nameFormat, plan, outputMode)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	// The Atlas plan format names plans with a UTC timestamp; keep the
	// deterministic fingerprint-derived default for the native JSON format.
	case format == atlasschema.PlanFormatHCL && strings.TrimSpace(opts.name) == "":
		plan.Name = atlasschema.TimestampPlanName(time.Now())
	}
	if opts.edit {
		planned := plan
		plan, err = editAtlasSchemaPlan(cmd.Context(), runtime, plan)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		// The edit is operator work, and this read matters only to an edit that
		// adds or removes the name of a role, so a read that fails after a long
		// edit costs a warning rather than the edit.
		rescoped, err := atlasschema.RescopeEditedPlan(cmd.Context(), conn, planned, plan, runtime)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(),
				"warning: the database could not be read again after the edit: %v; "+
					"apply refuses the plan as stale if the edit added or removed the name of a role with memberships\n", err)
		} else {
			plan = rescoped
		}
	}
	document, err := atlasschema.MarshalPlanFileAs(plan, format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// --format replaces what this command prints, and only that: a plan asked
	// to be saved is still saved, so a CI job can render a document to parse
	// and keep the artifact in the same run.
	if opts.format != "" {
		if err := writeAtlasSchemaPlanFormat(cmd, opts.format, plan); err != nil {
			return err
		}
	}
	// Without a save destination the plan document prints to stdout, like
	// Atlas printing the computed plan; --dry-run does the same explicitly.
	if opts.dryRun || (!opts.save && outputPath == "") {
		if opts.format != "" {
			return nil
		}
		if _, err := cmd.OutOrStdout().Write(document); err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("write plan preview: %w", err))
		}
		return nil
	}

	if opts.format == "" {
		if plan.HasNative() || plan.HasInputReferences() {
			printAtlasSchemaApplyUnits(cmd.OutOrStdout(), plan.UnitReports(), plan.Annotations)
		} else {
			printAtlasSchemaApplyPlan(cmd.OutOrStdout(), plan.NamedSQL())
		}
	}
	path := outputPath
	if path == "" {
		path = plan.Name + atlasschema.PlanFileSuffixFor(format)
	}
	if err := writeAtlasPlanDocument(path, document, outputMode); err != nil {
		if outputMode == atlasSchemaPlanDefaultOutput && errors.Is(err, fs.ErrExist) {
			return cmdutil.Fail(cmd, fmt.Errorf(
				"plan file %s already exists; pass %s or --output to choose a distinct plan file", path, nameSource))
		}
		return cmdutil.Fail(cmd, fmt.Errorf("write plan file: %w", err))
	}
	if opts.format == "" {
		fmt.Fprintf(cmd.OutOrStdout(), "Plan saved to file://%s\n", path)
	}
	return nil
}

// writeAtlasSchemaPlanFormat renders the plan and writes it to stdout.
func writeAtlasSchemaPlanFormat(cmd *cobra.Command, format string, plan atlasschema.PlanFile) error {
	rendered, err := renderAtlasSchemaPlanFormat(format, plan)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	fmt.Fprint(cmd.OutOrStdout(), rendered)
	return nil
}

// editAtlasSchemaPlan opens the planned SQL in the operator's editor and
// returns the plan rebuilt from the edited text. Severity and the destructive
// marker are re-derived so the saved plan describes the SQL it actually
// carries; the fingerprints are not, for the reasons documented on
// [atlasschema.PlanFile.WithStatementsFromSQL], and [atlasschema.RescopeEditedPlan]
// is the one step after this that may move the source fingerprint.
//
// An edit that leaves no executable statement is refused rather than saved:
// an empty plan file would apply cleanly and change nothing, which reads as
// success. Statement text, including comments, round-trips through the editor.
func editAtlasSchemaPlan(ctx context.Context, runtime safety.Runtime, plan atlasschema.PlanFile) (atlasschema.PlanFile, error) {
	edited, err := editAtlasSQL(ctx, "schema plan", plan.NamedSQL())
	if err != nil {
		return atlasschema.PlanFile{}, err
	}
	plan, err = plan.WithStatementsFromSQL(ctx, runtime, edited)
	if err != nil {
		return atlasschema.PlanFile{}, err
	}
	if !plan.HasChanges() && len(plan.Annotations) == 0 {
		return atlasschema.PlanFile{}, fmt.Errorf(
			"the edited plan contains no SQL statement; nothing was saved")
	}
	return plan, nil
}

// renderAtlasSchemaPlanName computes the plan name from the --name-format Go
// template. The template sees the plan's own fingerprints under the field
// names Atlas documents.
func renderAtlasSchemaPlanName(
	nameFormat string,
	plan atlasschema.PlanFile,
	outputMode atlasSchemaPlanOutputMode,
) (string, error) {
	data, err := atlasreport.NewSchemaPlanName(plan.FromFingerprint, plan.ToFingerprint)
	if err != nil {
		return "", err
	}
	name, err := atlasreport.RenderSchemaPlanName(nameFormat, data)
	if err != nil {
		return "", err
	}
	if err := validateAtlasSchemaPlanName("--name-format", name, outputMode); err != nil {
		return "", err
	}
	return name, nil
}

// atlasPlanNameIllegalWindowsChars are the characters Windows forbids in a file
// name and POSIX does not. They are refused on every platform so a plan file
// written on Linux stays readable on Windows, which goreleaser builds for.
// In particular, `:` is NTFS's alternate-data-stream separator: accepting it
// could create an empty visible file with the plan hidden in a named stream.
const atlasPlanNameIllegalWindowsChars = `:*?"<>|`

// validateAtlasSchemaPlanName rejects plan names that cannot safely become a
// plan file name or a plan block label. source names the flag the name came
// from, so the same rules can back --name and --name-format with a message
// that points at the right flag.
//
// Control characters are refused because a template emitting a stray newline
// would otherwise produce both an unusable file name and a plan block label the
// HCL writer has to reject later, with a message pointing at the writer rather
// than at the template. `.` and `..` are refused because they name a directory
// rather than a plan.
func validateAtlasSchemaPlanName(source, name string, outputMode atlasSchemaPlanOutputMode) error {
	switch {
	case name == "":
		return fmt.Errorf("%s: the plan name is empty", source)
	case name == "." || name == "..":
		return fmt.Errorf("%s: the plan name %q is a directory reference, not a name", source, name)
	case outputMode == atlasSchemaPlanDefaultOutput && strings.ContainsAny(name, `/\`):
		return fmt.Errorf(
			"%s: the plan name %q contains a path separator. .FromHash and .ToHash are "+
				"Base64 and can hold \"/\"; use .FromHashSafe or .ToHashSafe for the same bytes "+
				"in a form that is always a legal file name, or --output to choose the path",
			source, name)
	case strings.ContainsAny(name, atlasPlanNameIllegalWindowsChars):
		return fmt.Errorf(
			"%s: the plan name %q contains one of %s, which cannot appear in a file name on Windows",
			source, name, atlasPlanNameIllegalWindowsChars)
	case strings.ContainsFunc(name, unicode.IsControl):
		return fmt.Errorf("%s: the plan name %q contains a control character", source, name)
	}
	return nil
}

// atlasSchemaPlanFormat selects the plan-file encoding from the output path:
// the Atlas-compatible tree defaults to the Atlas `.plan.hcl` format, and an
// explicit .json output path keeps the native JSON plan format reachable.
func atlasSchemaPlanFormat(outputPath string) atlasschema.PlanFormat {
	if strings.HasSuffix(strings.ToLower(outputPath), ".json") {
		return atlasschema.PlanFormatJSON
	}
	return atlasschema.PlanFormatHCL
}

func atlasSchemaPlanOutputModeFor(outputPath string) atlasSchemaPlanOutputMode {
	if outputPath != "" {
		return atlasSchemaPlanExplicitOutput
	}
	return atlasSchemaPlanDefaultOutput
}

func validateAtlasSchemaPlanOptions(cmd *cobra.Command, opts atlasSchemaPlanOptions) error {
	if err := validateAtlasSchemaPlanTransition(
		cmd, opts.verb, opts.atlasSchemaPlanTransitionFlags); err != nil {
		return err
	}
	// An empty --name means "use the default name", so only a supplied one is
	// checked. Everything else that makes a name unusable applies to both
	// flags, so they share one validator.
	if opts.name != "" {
		if err := validateAtlasSchemaPlanName(
			"--name",
			opts.name,
			atlasSchemaPlanOutputModeFor(strings.TrimSpace(opts.output)),
		); err != nil {
			return err
		}
	}
	// Parse the name template before any database work, so a malformed
	// template fails with no connection opened and nothing written.
	if cmd.Flags().Changed("name-format") {
		if opts.nameFormat == "" {
			return fmt.Errorf("--name-format must not be empty")
		}
		if err := atlasreport.ValidateSchemaPlanNameTemplate(opts.nameFormat); err != nil {
			return err
		}
	}
	// Same rule for the output template, and the same reason. An empty value
	// is refused rather than treated as absent, matching `schema apply`: the
	// operator asked for a rendering and named none.
	if cmd.Flags().Changed("format") {
		if strings.TrimSpace(opts.format) == "" {
			return fmt.Errorf("--format must not be empty")
		}
		if err := atlasreport.ValidateSchemaPlanTemplate(opts.format); err != nil {
			return err
		}
	}
	return nil
}

// ensureAtlasPlanDatabaseURL requires the plan source to be a database URL:
// the plan's whole value is binding its statements to the fingerprint of the
// live database it will later be applied to. A scheme an executable provider
// serves under the command's session names a database too.
//
// Atlas documents `--from file://schema.hcl` on `schema plan validate`
// (https://atlasgo.io/cli-reference, retrieved 2026-08-02), so this is a
// divergence, not parity: a fingerprint over a file has nothing to be stale
// against.
func ensureAtlasPlanDatabaseURL(ctx context.Context, verb, raw string) error {
	trimmed := strings.TrimSpace(raw)
	source, err := atlassource.Classify(trimmed, dbschema.NativeSources(ctx))
	if err != nil || source.Kind != atlassource.KindDatabase {
		return fmt.Errorf("%s requires --from to be the target database URL the plan will be applied to "+
			"(got %q); local desired-state schema files belong in --to", verb, dburldisplay.Format(raw))
	}
	return nil
}

// rejectUnimplementedAtlasSchemaPlanFlags refuses the transition flags that
// `schema plan` and its local sub-verbs declare for CLI-surface parity but do
// not implement. verb names the invoked command so a sub-verb's diagnostic
// points at the command the operator actually ran.
//
// Flags absent from a sub-verb's Atlas flag set are simply not registered
// there; pflag reports an unregistered flag as unchanged, so the same table
// serves every verb without claiming a flag exists where Atlas has none.
func rejectUnimplementedAtlasSchemaPlanFlags(
	cmd *cobra.Command,
	verb string,
	transition atlasSchemaPlanTransitionFlags,
) error {
	rejections := []struct {
		flag   string
		reason string
	}{
		{"push", "plan push requires a hosted registry; Ptah's local plan workflow saves plan files with --save or --output instead"},
		{"pending", "pending plans require a hosted approval state; a locally saved plan file is approved by operator review"},
		{"repo", "schema repositories require a hosted registry; Ptah plans are local files"},
		{"lock-timeout", "Ptah does not implement database lock waiting yet"},
	}
	if !atlasPlanWriters[verb] {
		// `validate` and `lint` register --format because Atlas registers it
		// there, and they report on a plan rather than producing one. Their
		// payloads are a separate question from this one, and the refusal says
		// which -- an answer rather than a "not yet" (stokaro/ptah#1700).
		rejections = append(rejections, struct {
			flag   string
			reason string
		}{"format", "--format renders a plan document, and this verb reports on a plan instead of producing one; " +
			"its payload would be the verdict, which is not settled. Use `" + atlasSchemaPlanVerb + " --format` to render the plan itself"})
	}
	for _, rejection := range rejections {
		if cmd.Flags().Changed(rejection.flag) {
			return fmt.Errorf("%s accepts --%s, but %s", verb, rejection.flag, rejection.reason)
		}
	}
	if len(transition.schemas) > 0 {
		return fmt.Errorf("%s accepts --schema, but Ptah only supports local schema files for this command yet", verb)
	}
	if len(transition.include) > 0 && !atlasPlanWriters[verb] {
		return fmt.Errorf("%s accepts --include, but Ptah only supports local schema files for this command yet", verb)
	}
	return nil
}

// atlasPlanWriters is the set of plan verbs whose
// --format renders something.
//
// It is the two that produce a plan document. `validate` and `lint` consume
// one and report a verdict on it, which is a different payload with a
// different shape, and shipping a plan-shaped document from a verb that
// reports a verdict would be worse than refusing the flag.
var atlasPlanWriters = map[string]bool{
	atlasSchemaPlanVerb:    true,
	atlasSchemaPlanNewVerb: true,
}

// resolveAtlasSchemaPlanDirectives reads and normalizes --directive.
//
// The flag is registered on the parent verb alone, matching Atlas, so an
// unregistered lookup on a sub-verb is not an error: it means the operator had
// no way to pass one.
func resolveAtlasSchemaPlanDirectives(cmd *cobra.Command) ([]atlasschema.PlanDirective, error) {
	raw, err := cmd.Flags().GetStringArray("directive")
	if err != nil {
		return nil, nil
	}
	return atlasschema.PlanDirectives(raw)
}

// renderAtlasSchemaPlanFormat renders the plan through the operator's
// --format template.
func renderAtlasSchemaPlanFormat(format string, plan atlasschema.PlanFile) (string, error) {
	if plan.HasInputReferences() {
		return "", fmt.Errorf("the Atlas SQL report format cannot represent approved execution inputs")
	}
	if plan.HasNative() {
		return "", fmt.Errorf("the Atlas SQL report format cannot represent native operations")
	}
	changes := make([]atlasreport.SchemaPlanChange, 0, len(plan.Statements))
	for _, statement := range plan.Statements {
		changes = append(changes, atlasreport.SchemaPlanChange{
			Cmd:          statement.SQL,
			Severity:     string(statement.Severity),
			Reason:       statement.Reason,
			Access:       string(statement.Access),
			AccessReason: statement.AccessReason,
		})
	}
	var out strings.Builder
	err := atlasreport.WriteSchemaPlan(&out, format, atlasreport.NewSchemaPlan(atlasreport.SchemaPlanOptions{
		Name:          plan.Name,
		Dialect:       plan.Dialect,
		From:          plan.FromFingerprint,
		To:            plan.ToFingerprint,
		Include:       plan.Include,
		Exclude:       plan.Exclude,
		Destructive:   plan.Destructive,
		Statements:    changes,
		MigrationBody: plan.NamedSQL(),
	}))
	return out.String(), err
}
