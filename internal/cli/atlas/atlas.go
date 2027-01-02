// Package atlas exposes Atlas-compatible command paths.
package atlas

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/buildinfo"
	"ptah.run/internal/cli/banner"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/cmdadapter"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/ignoredvars"
	"ptah.run/internal/cli/internal/licensetext"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/testpaths"
	"ptah.run/internal/cli/internal/testprofile"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/cli/migratecheckpoint"
	"ptah.run/internal/cli/migrateedit"
	"ptah.run/internal/cli/migratels"
	"ptah.run/internal/cli/migraterebase"
	"ptah.run/internal/cli/migraterm"
	"ptah.run/internal/cli/migrateshow"
	"ptah.run/internal/cli/migrationstest"
	"ptah.run/internal/cli/schema"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/cmdforward"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/migrator"
)

type atlasVerb struct {
	use        string
	displayUse string
	short      string
	native     string
	factory    func() *cobra.Command
	prefixArgs []string
	// quietNarration lowers the native log threshold so the target's own
	// lifecycle narration stays off this surface's stderr. It is applied by
	// quietingLogLevelArgs rather than through prefixArgs, because it must not
	// apply under a machine-readable log format.
	quietNarration     bool
	positionals        []atlasPositionalArg
	positionalOptional bool
	nativeOnlyFlags    []string
	// nativeOnlyInvocation, when set, makes the refusal of a nativeOnlyFlags
	// entry name the native command that takes it, spelled with the flags it
	// returns for the refused one. It is for a flag that selects a capability
	// only the native surface offers rather than a spelling the Atlas surface
	// already has.
	nativeOnlyInvocation func(flag string) string
	flags                []atlasargs.Flag
	nativeProjectConfig  bool
	// projectConfig overrides how loaded atlas.hcl values map onto the verb's
	// Atlas flags. When nil, the generic applyAtlasProjectConfigToArgs is used.
	projectConfig atlasProjectArgsApplier
	// projectContext hands values of the loaded atlas.hcl to the native command
	// that its flags cannot carry. It reads the arguments before projectConfig
	// adds to them. Nil hands over nothing.
	projectContext func(ctx context.Context, flags []atlasargs.Flag, args []string, cfg projectconfig.Config) context.Context
	// requireDirScheme marks a verb that refuses a --dir naming no scheme, the
	// way the mirrored surface does. It is opt-in per verb rather than the rule
	// for every forwarded verb because turning it on where it was off is a
	// behavior change for existing callers, and each verb's own measurement is
	// what says whether the mirrored one refuses.
	requireDirScheme bool
	// finishNativeArgs completes the native arguments once every Atlas value,
	// variable and positional is mapped: a default the Atlas contract implies
	// when nothing named the value, or a refusal of a combination the
	// contract does not allow, returned as the command's error unchanged. Nil
	// forwards them as mapped.
	finishNativeArgs func(native []string) ([]string, error)
	// writesDir marks a verb that can CREATE the migration directory it was
	// pointed at. New uses this marker for its command-line scheme gate; diff
	// owns the same gate separately, as do the read-only hash, validate, status
	// and lint adapters. A directory named by atlas.hcl remains separate work in
	// stokaro/ptah#1186.
	writesDir bool
	// eachInstance marks a verb whose native command runs once per instance of
	// the selected env and reads each instance's database and dev database out
	// of the config it is handed, so the adapter hands over every instance
	// rather than one; see [resolveAtlasVerbInstances].
	eachInstance bool
	// refuseProjectSettings, on a verb marked eachInstance, refuses settings
	// of the selected env that the verb's Atlas contract gives an effect and
	// the native command does not carry out. It reads the configs as loaded,
	// before any is merged with ptah.yaml, and given reports whether a flag of
	// the verb is set, on the command line or through its PTAH_* variable.
	refuseProjectSettings func(configs []*projectconfig.Config, given func(flag string) bool) error
}

type atlasPositionalArg struct {
	name       string
	nativeName string
	// mapValue rewrites the positional value before it is appended as the
	// native flag pair.
	mapValue func(string) (string, error)
	// repeatable marks a positional Atlas documents as repeatable, whose native
	// flag accumulates every occurrence, so each value is forwarded as its own
	// flag pair. Several values for a native flag that holds one are refused:
	// forwarding them would silently keep the last and drop the rest.
	repeatable bool
	// mapAll, when set, maps every value given for the positional, none
	// included, to native arguments in place of the rules above, and its
	// refusal is the command's error unchanged, for an argument the Atlas
	// contract refuses in words of its own.
	mapAll func(values []string) ([]string, error)
}

const (
	atlasDirFormatDefault = "atlas"
	// atlasDefaultMigrationDirURL is the migration directory every verb that
	// documents a `--dir` default falls back to. The pinned community binary
	// prints `(default "file://migrations")` on `migrate apply`,
	// `migrate new`, `migrate diff`, `migrate status`, `migrate set`,
	// `migrate lint`, `migrate hash` and `migrate validate`; Ptah honored it
	// on some and not others (stokaro/ptah#1241 items 2 and 3), so the value
	// lives here once instead of being retyped per verb.
	atlasDefaultMigrationDirURL = "file://migrations"
	atlasErrorExitCode          = 1
	// atlasErrorPrefix is the diagnostic prefix of the whole compat surface.
	// It is declared once on the root command (see NewCompatCommand) and
	// resolved from the command tree at print time, so every diagnostic below
	// the root carries it whether it is printed here or by shared cmdutil
	// machinery.
	atlasErrorPrefix = "Error"
	// atlasStrictCompatAnnotation carries the immutable process policy through
	// shared compatibility helpers without re-reading the environment.
	atlasStrictCompatAnnotation = "ptah.atlas.strict-compat"
)

func failAtlasCommand(cmd *cobra.Command, err error) error {
	if _, writeErr := fmt.Fprintf(cmd.ErrOrStderr(), "%s: %s\n", cmdutil.ErrorPrefix(cmd), err); writeErr != nil {
		return exitcode.New(
			atlasErrorExitCode,
			fmt.Errorf("%w: write Atlas diagnostic: %w", err, writeErr),
		)
	}
	return exitcode.New(atlasErrorExitCode, err)
}

var unsupportedAtlasDirFormats = []string{
	"dbmate",
	"flyway",
	"golang-migrate",
	"goose",
	"liquibase",
}

// NewCompatCommand returns an Atlas-compatible root command.
func NewCompatCommand(use string) *cobra.Command {
	return NewCompatCommandWithPolicy(use, atlascompatpolicy.Full())
}

// NewCompatCommandWithPolicy returns an Atlas-compatible root command under
// policy. The ptah-compat process resolves the policy once before calling this
// constructor; tests and embedded callers choose it explicitly so command-tree
// reuse never depends on mutable process environment.
func NewCompatCommandWithPolicy(use string, policy atlascompatpolicy.Policy) *cobra.Command {
	use = strings.TrimSpace(use)
	if use == "" {
		use = "ptah-compat"
	}
	cmd := newAtlasCommand(use+" [command]", "Atlas-compatible Ptah command tree", `Atlas-compatible Ptah command tree.

This executable exposes Atlas-style commands at process root for scripts that
expect commands such as migrate apply or schema inspect. Commands that have an
existing Ptah equivalent forward to that native command.`, policy)
	if !policy.IsStrictCE() {
		cmdflags.InstallEnvBinding("PTAH", cmd)
		ignoredvars.Install(cmd, ignoredvars.SeedsDir)
		// The banner is an extension this surface has and the pinned community
		// binary does not, so it is outside the strict CE profile entirely --
		// the profile the conformance measurement runs under, where anything
		// Ptah adds reads as a divergence Ptah introduced. Outside it, the
		// writer gate is what keeps it off a captured stream: a run whose
		// stdout is a pipe prints exactly what it printed before, which is the
		// contract stokaro/ptah#967 established for this binary's streams.
		//
		// It names the binary the way the rest of this tree does, by the name
		// it was invoked as, so a drop-in installed as atlas says atlas.
		groupHelp := cmd.RunE
		name := bannerName(use, policy)
		cmd.RunE = func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			banner.PrintIf(out, name != "" && banner.Wanted(out), name, buildinfo.Resolve().Version)
			return groupHelp(cmd, args)
		}
	}
	cmdutil.SetErrorCodePolicy(cmd, atlasErrorExitCode)
	// The prefix is a property of the surface, exactly like the exit code
	// above: declaring it on the root is what makes every diagnostic below it
	// -- including the ones cobra routes through cmdutil's shared printers --
	// answer with the same prefix, instead of it depending on which file
	// happened to override a printer.
	cmdutil.SetErrorPrefixPolicy(cmd, atlasErrorPrefix)
	// The strict profile refuses PTAH_LOG_LEVEL, so an aggregated warning
	// there must not tell the reader to set it.
	if policy.IsStrictCE() {
		cmdutil.SetDiagnosticsListing(cmd, rundiag.ListedOutsideStrictCompat)
	}
	installAtlasProviderSession(cmd, policy)
	// Last, so its pre-run wraps every other one and runs first.
	installAtlasStrictConnectGate(cmd, policy)
	// On both profiles, and after every flag above exists: a bad value and a
	// boolean help line are measured against the pinned binary either way.
	cmdflags.InstallStdlibValues(cmd)
	return cmd
}

// bannerName is the name this profile's entry screen carries, and empty when
// it carries no banner at all.
//
// A named decision rather than a condition around the wiring, because the two
// answers are not distinguishable from the command's captured output: the
// writer gate suppresses the banner for every buffer and pipe, so a test
// asserting on one would pass whether this profile were checked or not. That
// is the vacuous control this repository has paid for before, and the function
// is what makes the strict profile's answer something a test can ask for.
//
// The strict profile carries none because it is where the conformance
// measurement runs, and anything Ptah adds there reads as a divergence Ptah
// introduced rather than one it found -- the same reasoning that keeps the
// `script` command outside it.
func bannerName(use string, policy atlascompatpolicy.Policy) string {
	if policy.IsStrictCE() {
		return ""
	}
	return use
}

// ValidateStrictCompatFlagEnvironment refuses environment twins that the full
// compatibility tree binds but the strict CE tree intentionally omits. It is
// called by the ptah-compat process before help, version, argument handling, or
// command work. Unknown PTAH-prefixed values are left alone so atlas.hcl may
// read ordinary user inputs through getenv.
func ValidateStrictCompatFlagEnvironment(policy atlascompatpolicy.Policy) error {
	if !policy.IsStrictCE() {
		return nil
	}
	root := NewCompatCommand("atlas")
	visited := make(map[*pflag.Flag]bool)
	var validationErr error
	var visit func(*cobra.Command)
	visit = func(cmd *cobra.Command) {
		for _, flags := range []*pflag.FlagSet{cmd.Flags(), cmd.PersistentFlags()} {
			flags.VisitAll(func(flag *pflag.Flag) {
				if validationErr != nil || visited[flag] {
					return
				}
				visited[flag] = true
				bindings := cmdflags.ForwardedEnvBindings(flag)
				if name, bound := cmdflags.EnvBindingName("PTAH", flag); bound {
					bindings = append(bindings, name)
				}
				for _, name := range slices.Compact(bindings) {
					value, present := os.LookupEnv(name)
					if !present {
						continue
					}
					validationErr = policy.ValidateFlagEnvironment(name, value, flag.Value.Type())
					if validationErr != nil {
						return
					}
				}
			})
		}
		for _, child := range cmd.Commands() {
			visit(child)
		}
	}
	visit(root)
	return validationErr
}

func newAtlasCommand(use, short, long string, policy atlascompatpolicy.Policy) *cobra.Command {
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Long:  long,
		RunE:  runAtlasGroupHelp,
	}
	if policy.IsStrictCE() {
		cmd.Annotations = map[string]string{atlasStrictCompatAnnotation: "true"}
	}
	// Atlas runs a program its project file names, a data "external" or a
	// data "external_schema" among them, without asking, and so does a
	// .test.hcl external step; ptah-compat keeps those semantics. The strict
	// profile refuses data "external_schema" itself while it reads the project
	// file, as the community binary does. This is the only persistent pre-run
	// in the tree, so it is the one every compat command reaches.
	cmd.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		ctx := execpolicy.With(cmd.Context(), execpolicy.Policy{Mode: execpolicy.RunAsAtlas})
		ctx = atlashcl.WithPrintWriter(ctx, cmd.OutOrStdout())
		cmd.SetContext(dbcli.WithExcludeAdvice(cmd, clisurface.With(ctx, clisurface.Compat)))
		if !policy.IsStrictCE() {
			return nil
		}
		if err := validateAtlasStrictCompatURLFlags(cmd, policy); err != nil {
			return failAtlasCommand(cmd, err)
		}
		return nil
	}
	cmdutil.ConfigureCommandArgs(cmd, atlasRootArgs)
	// The root reads its own flags, in atlasRootArgs, so that it can name an
	// unknown command before it looks at any flag. Without this, cobra parses
	// the root's flags first and answers `unknown flag: --url` for `security
	// scan --url ...`, a line that never names the verb the community binary
	// reports. Subcommands are found before any flag is parsed and keep their
	// own parsing; the root takes no flag but --help.
	cmd.DisableFlagParsing = true
	cmd.ValidArgsFunction = completeAtlasRootFlags
	schemaCommand := newAtlasSchemaCommand(policy)
	migrateCommand := newAtlasMigrateCommand(policy)
	projectCommands := []*cobra.Command{schemaCommand, migrateCommand}
	cmd.AddCommand(newAtlasVersionCommand())
	cmd.AddCommand(newAtlasLicenseCommand())
	cmd.AddCommand(schemaCommand)
	cmd.AddCommand(migrateCommand)
	// `script` is registered outside the strict CE profile only. The pinned
	// community binary does not register it at all, and the strict profile is
	// where the conformance measurement runs -- so registering it there would
	// report a divergence Ptah introduced rather than one it found. Outside it,
	// an Atlas Pro user's scripts keep working under ptah-compat
	// (stokaro/ptah#1017, under the principle in stokaro/ptah#951).
	if !policy.IsStrictCE() {
		scriptCommand := newAtlasScriptCommand(policy)
		cmd.AddCommand(scriptCommand)
		toolCommand := newAtlasToolCommand()
		cmd.AddCommand(toolCommand)
		projectCommands = append(projectCommands, scriptCommand, toolCommand)
	}
	// `security` is outside the strict CE profile for the same reason, and
	// inside the full one it is hidden behind PTAH_ATLAS_SECURITY_SCAN: unset,
	// it answers every spelling exactly as the community binary does.
	var securityCommand *cobra.Command
	if !policy.IsStrictCE() {
		securityCommand = newAtlasSecurityCommand()
		cmd.AddCommand(securityCommand)
	}
	installAtlasCompletionCommand(cmd)
	installAtlasUsageTree(cmd)
	var gated []atlasGatedCommand
	if securityCommand != nil {
		gateAtlasSecurityHelp(securityCommand)
		gated = append(gated, atlasGatedCommand{command: securityCommand, variable: atlasSecurityScan})
	}
	if drift, _, err := migrateCommand.Find([]string{"drift"}); err == nil && drift != migrateCommand {
		gateAtlasMigrateDriftHelp(drift)
		gated = append(gated, atlasGatedCommand{command: drift, variable: atlasMigrateDrift})
	}
	for _, group := range projectCommands {
		installAtlasProjectFlagResetTree(group)
	}
	installAtlasProjectFlagResetRoot(cmd, projectCommands...)
	gateAtlasRequests(cmd, gated...)
	return cmd
}

func atlasCompatibilityPolicy(cmd *cobra.Command) atlascompatpolicy.Policy {
	if cmd != nil && cmd.Root().Annotations[atlasStrictCompatAnnotation] == "true" {
		return atlascompatpolicy.StrictCE()
	}
	return atlascompatpolicy.Full()
}

// validateAtlasStrictCompatURLFlags refuses a URL flag value strict mode does
// not accept, before any command reads the flag or connects.
func validateAtlasStrictCompatURLFlags(cmd *cobra.Command, policy atlascompatpolicy.Policy) error {
	for _, name := range []string{"url", "dev-url", "from", "to"} {
		flag := cmd.Flags().Lookup(name)
		if flag == nil || !flag.Changed {
			continue
		}
		values, err := atlasFlagStringValues(cmd, name, flag.Value.Type())
		if err != nil {
			return fmt.Errorf("read --%s for strict compatibility: %w", name, err)
		}
		for _, value := range values {
			if err := policy.ValidateURL(value); err != nil {
				return err
			}
			if err := policy.ValidateSearchPath("--"+name, value); err != nil {
				return err
			}
		}
	}
	return nil
}

func atlasFlagStringValues(cmd *cobra.Command, name, valueType string) ([]string, error) {
	switch valueType {
	case "stringArray":
		return cmd.Flags().GetStringArray(name)
	case "stringSlice":
		return cmd.Flags().GetStringSlice(name)
	default:
		value, err := cmd.Flags().GetString(name)
		return []string{value}, err
	}
}

func newAtlasSchemaCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schema [command]",
		Short: "Atlas schema commands",
		RunE:  runAtlasGroupHelp,
	}
	// Atlas CE treats an extra token on a command group as a request for that
	// group's help, so the group intentionally accepts positional arguments.
	cmdutil.ConfigureCommandArgs(cmd, nil)
	registerAtlasProjectFlags(cmd.PersistentFlags(), &atlasProjectFlagValues{})
	cmd.AddCommand(newAtlasSchemaCleanCommand(policy))
	cmd.AddCommand(newAtlasSchemaInspectCommand(policy))
	cmd.AddCommand(newAtlasSchemaApplyCommand(policy))
	cmd.AddCommand(newAtlasSchemaDiffCommand(policy))
	cmd.AddCommand(newAtlasSchemaFmtCommand())
	if policy.IsStrictCE() {
		addAtlasCommunityGatedCommands(cmd, "schema", []string{"plan", "push", "stats", "test", "validate"})
	} else {
		cmd.AddCommand(newAtlasSchemaPlanCommand())
		cmd.AddCommand(newAtlasAdapterCommand("schema", atlasSchemaTestVerb()))
		cmd.AddCommand(newAtlasAdapterCommand("schema", atlasSchemaValidateVerb()))
		cmd.AddCommand(newAtlasAdapterCommand("schema", atlasSchemaLintVerb()))
		cmd.AddCommand(newAtlasSchemaStatsCommand())
		cmd.AddCommand(newAtlasSchemaPushCommand())
	}
	return cmd
}

func newAtlasMigrateCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "migrate [command]",
		Short: "Atlas migrate commands",
		RunE:  runAtlasGroupHelp,
	}
	// Atlas CE treats an extra token on a command group as a request for that
	// group's help, so the group intentionally accepts positional arguments.
	cmdutil.ConfigureCommandArgs(cmd, nil)
	registerAtlasProjectFlags(cmd.PersistentFlags(), &atlasProjectFlagValues{})
	cmd.AddCommand(newAtlasMigrateApplyCommand(policy))
	cmd.AddCommand(newAtlasMigrateLintCommand(policy))
	cmd.AddCommand(newAtlasMigrateStatusCommand(policy))
	cmd.AddCommand(newAtlasMigrateSetCommand())
	cmd.AddCommand(newAtlasMigrateHashCommand(policy))
	cmd.AddCommand(newAtlasMigrateValidateCommand(policy))
	cmd.AddCommand(newAtlasMigrateNewCommand())
	cmd.AddCommand(newAtlasMigrateDiffCommand(policy))
	cmd.AddCommand(newAtlasMigrateImportCommand(policy))
	if policy.IsStrictCE() {
		addAtlasCommunityGatedCommands(cmd, "migrate", []string{
			"checkpoint", "down", "edit", "push", "rebase", "rm", "test",
		})
	} else {
		cmd.AddCommand(newAtlasMigrateDownCommand(policy))
		cmd.AddCommand(newAtlasMigrateDriftCommand())
		for _, verb := range atlasMigrateForwardVerbs() {
			cmd.AddCommand(newAtlasAdapterCommand("migrate", verb))
		}
		cmd.AddCommand(newAtlasMigratePushCommand())
	}
	return cmd
}

// atlasMigrateForwardVerbs returns the `migrate` verbs that are plain
// table-driven forwards, in registration order. It is a named function rather
// than a literal inside newAtlasMigrateCommand so that a test can enumerate
// every forwarded verb — see TestAtlasVerbsCarryLogLevelExactlyWhereTargetTakesIt,
// which measures each one instead of only the verb an issue happened to name.
func atlasMigrateForwardVerbs() []atlasVerb {
	return []atlasVerb{
		{
			use:                "checkpoint",
			displayUse:         "checkpoint [flags] [tag]",
			short:              "Squash migration history into a cumulative-schema checkpoint",
			native:             "migrations checkpoint",
			factory:            atlasEnvOffTarget(migratecheckpoint.NewMigrateCheckpointCommand, "atlas-env", "env", "config"),
			positionals:        []atlasPositionalArg{{name: "tag", nativeName: "tag"}},
			positionalOptional: true,
			finishNativeArgs:   atlasCheckpointNativeArgs,
			// This surface trusts replayed SQL through PTAH_TRUST_REPLAY_SQL
			// alone, and names the dev database's revision table engine
			// through PTAH_MIGRATIONS_ENGINE alone, which the target still
			// reads through the native binding: the community binary has
			// neither flag.
			nativeOnlyFlags: []string{
				"atlas-env", dbcli.TrustReplaySQLFlagName, dbcli.RetainClickHouseProfileFlagName, dbcli.MigrationsEngineFlagName,
			},
			flags: []atlasargs.Flag{
				atlasAdapterOnlyFlag(atlasargs.NativeLocalDir("dir", "", "Migration directory", "migrations-dir")),
				atlasAdapterOnlyFlag(atlasargs.NativeString(
					"dev-url", "", "URL of the dev database the directory is replayed into", "shadow-db")),
				// Checkpoint writes both conventions: `atlas` emits the single
				// up-only file whose first line is `-- atlas:checkpoint` plus
				// atlas.sum, `ptah` emits the reversible `.checkpoint.` pair
				// plus ptah.sum. The migration reader honors the directive, so
				// an Atlas checkpoint Ptah writes bootstraps and skips
				// identically under Atlas and under Ptah. Every other Atlas
				// directory format is still rejected loudly (see
				// docs/site/src/content/docs/reference/atlas-commands.md).
				atlasCheckpointDirFormatFlag(),
				// Atlas's published CLI reference registers these five on
				// `migrate checkpoint`; the pinned community binary registers
				// none of its own flags on this verb (every spelling answers
				// `unknown flag`), so the reference is the oracle here.
				//
				// --lock-name is deliberately absent: the named-lock family is
				// one feature across five verbs and lands as its own change.
				atlasCheckpointSchemaFlag(),
				atlasargs.String("qualifier", "", "Qualify tables with a custom qualifier when working on a single schema"),
				atlasAdapterOnlyFlag(atlasargs.NativeString(
					"lock-timeout",
					"",
					"How long to wait for the dev database's migration lock during the replay",
					"migration-lock-timeout",
				)),
				atlasargs.Bool("edit", "", "Edit the generated checkpoint file(s)"),
			},
		},
		atlasMigrateEditVerb(),
		atlasMigrateLsVerb(),
		atlasMigrateRebaseVerb(),
		atlasMigrateRmVerb(),
		atlasMigrateShowVerb(),
		atlasMigrateTestVerb(),
	}
}

// atlasRootArgs decides what the root does with the arguments no subcommand
// claimed, in the order the community binary decides it: an unknown command
// first, whatever flags come before or after it, --help included; then a flag
// the root does not take; then help. It receives the arguments unparsed,
// because the root disables cobra's flag parsing.
func atlasRootArgs(cmd *cobra.Command, args []string) error {
	if verb, ok := firstRootOperand(args); ok {
		return unknownAtlasRootCommand(cmd, verb)
	}
	if err := cmd.Flags().Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return err
		}
		return cmd.FlagErrorFunc()(cmd, err)
	}
	if help, err := cmd.Flags().GetBool("help"); err == nil && help {
		return pflag.ErrHelp
	}
	return nil
}

// firstRootOperand returns the first argument the root reads as a command name.
//
// It reads every flag as one that takes a value, so `--url x security` names
// `security` and `--help security` names nothing. Each rule here is measured on
// the pinned community binary: `atlas --help security` prints help at exit 0
// while `atlas security --help` refuses the command at exit 1. A flag that is
// the last or the second-to-last argument ends the scan without taking the
// argument after it, so `--nosuch version` names no command and reports the
// flag. `--` ends the scan too, so `atlas -- security` prints help.
func firstRootOperand(args []string) (string, bool) {
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch {
		case arg == "--":
			return "", false
		case strings.HasPrefix(arg, "-") && !strings.Contains(arg, "=") &&
			(strings.HasPrefix(arg, "--") || len(arg) == 2):
			if len(args) <= 1 {
				return "", false
			}
			args = args[1:]
		case arg != "" && !strings.HasPrefix(arg, "-"):
			return arg, true
		}
	}
	return "", false
}

// completeAtlasRootFlags offers the root's own flags for a word that starts
// with a dash. Cobra leaves flag-name completion to a command that parses its
// own flags, so without this `ptah-compat -<TAB>` offers nothing where the
// community binary offers --help and -h. Subcommand names are completed by
// cobra before this runs.
func completeAtlasRootFlags(cmd *cobra.Command, _ []string, toComplete string) ([]cobra.Completion, cobra.ShellCompDirective) {
	if !strings.HasPrefix(toComplete, "-") {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	cmd.InitDefaultHelpFlag()
	var completions []cobra.Completion
	cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
		if flag.Hidden {
			return
		}
		names := []string{"--" + flag.Name}
		if flag.Shorthand != "" {
			names = append(names, "-"+flag.Shorthand)
		}
		for _, name := range names {
			if strings.HasPrefix(name, toComplete) {
				completions = append(completions, cobra.CompletionWithDesc(name, flag.Usage))
			}
		}
	})
	return completions, cobra.ShellCompDirectiveNoFileComp
}

// unknownAtlasRootCommand prints the community binary's diagnostic for a
// command it does not register, with the suggestions and the native pointer,
// and returns the error at the compatibility exit code.
func unknownAtlasRootCommand(cmd *cobra.Command, verb string) error {
	unknownErr := dburldisplay.RedactRecordedError(cmd.Context(), fmt.Errorf("unknown command %q for %q", verb, "atlas"))
	var diagnostic strings.Builder
	fmt.Fprintf(&diagnostic, "%s: %s\n", cmdutil.ErrorPrefix(cmd), unknownErr)

	suggestions := cmd.SuggestionsFor(verb)
	if len(suggestions) > 0 {
		diagnostic.WriteString("\nDid you mean this?\n")
		for _, suggestion := range suggestions {
			fmt.Fprintf(&diagnostic, "\t%s\n", suggestion)
		}
		diagnostic.WriteString("\n")
	}
	diagnostic.WriteString("Run 'atlas --help' for usage.\n")
	diagnostic.WriteString(nativeEquivalentFor(verb))

	if _, err := fmt.Fprint(cmd.ErrOrStderr(), diagnostic.String()); err != nil {
		return exitcode.New(atlasErrorExitCode, fmt.Errorf("%w: write diagnostic: %w", unknownErr, err))
	}
	return exitcode.New(atlasErrorExitCode, unknownErr)
}

// nativeEquivalentFor names what Ptah has locally for a verb the community
// binary does not register, or the empty string for anything else.
//
// The pointer is appended to the unknown-command diagnostic rather than
// implemented as a command group, and that is the whole design. `ptah-compat
// cloud` answers `unknown command "cloud" for "atlas"` at exit 1 today, byte
// for byte with the community binary; registering a `cloud` group would end
// that for the sake of a message. Appending keeps the first two lines, keeps
// the exit code, and keeps an arbitrary unknown command answering exactly as it
// does now -- which the two unknown-command tests already pin, and which are
// the control that this pointer is scoped rather than general
// (stokaro/ptah#1018).
//
// Only verbs with something real to point at are listed. A pointer that named a
// Ptah command which does not do the job would be worse than the silence it
// replaces: it sends a user to a second failure and spends their trust on the
// way.
func nativeEquivalentFor(verb string) string {
	pointers := map[string]string{
		// `cloud` is a client for a hosted registry, so most of it has no local
		// counterpart and this says so instead of inventing one.
		//
		// What Ptah does have is a registry surface of its own -- OCI, an open
		// protocol anyone can host, rather than one vendor's service -- plus the
		// two graph exports and the deployment history, which are database facts
		// rather than registry ones.
		"cloud": "\n" +
			"Ptah has no hosted registry, so most of this group has no local equivalent.\n" +
			"What it does have, locally and with no account:\n" +
			"\tptah schema push         publish a schema to an OCI registry\n" +
			"\tptah schema pull         fetch one back\n" +
			"\tptah schema lineage      the lineage graph\n" +
			"\tptah schema security     the security findings\n" +
			"\tptah migrations status   what is applied where\n" +
			"\tptah migrations ls       the migration history\n",
	}
	return pointers[verb]
}

func installAtlasCompletionCommand(cmd *cobra.Command) {
	cmd.InitDefaultCompletionCmd()
	for _, child := range cmd.Commands() {
		if child.Name() != "completion" {
			continue
		}
		child.Use = "completion [command]"
		child.RunE = runAtlasGroupHelp
		cmdutil.ConfigureCommandArgs(child, nil)
		for _, shell := range child.Commands() {
			shell.Args = atlasCompletionShellArgs
		}
		return
	}
}

func runAtlasGroupHelp(cmd *cobra.Command, _ []string) error {
	if err := renderAtlasHelp(cmd); err != nil {
		return exitcode.New(atlasErrorExitCode, err)
	}
	return nil
}

func atlasCompletionShellArgs(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		return nil
	}

	unknownErr := dburldisplay.RedactRecordedError(cmd.Context(), fmt.Errorf("unknown command %q for %q", args[0], "atlas completion "+cmd.Name()))
	if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "%s: %s\n", cmdutil.ErrorPrefix(cmd), unknownErr); err != nil {
		return exitcode.New(atlasErrorExitCode, fmt.Errorf("%w: write diagnostic: %w", unknownErr, err))
	}
	return exitcode.New(atlasErrorExitCode, unknownErr)
}

type atlasUnsupportedVerb struct {
	use   string
	short string
}

func addAtlasUnsupportedCommands(parent *cobra.Command, verbs []atlasUnsupportedVerb) {
	for _, verb := range verbs {
		parent.AddCommand(newAtlasUnsupportedCommand(verb))
	}
}

func addAtlasCommunityGatedCommands(parent *cobra.Command, group string, verbs []string) {
	for _, verb := range verbs {
		parent.AddCommand(newAtlasStrictCompatGatedCommand(group, verb))
	}
}

func newAtlasStrictCompatGatedCommand(group, verb string) *cobra.Command {
	path := "ptah-compat " + group + " " + verb
	body := atlasStrictCompatGateBody(path)
	cmd := &cobra.Command{
		Use:    verb,
		Hidden: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return failAtlasStrictCompatGate(cmd, path)
		},
	}
	cmd.SetHelpFunc(func(cmd *cobra.Command, _ []string) {
		_, _ = fmt.Fprint(cmd.OutOrStdout(), body)
	})
	cmd.Annotations = map[string]string{atlasPreserveHelpAnnotation: "true"}
	cmdutil.ConfigureCommandArgs(cmd, nil)
	return cmd
}

func atlasStrictCompatGateBody(path string) string {
	return fmt.Sprintf(`'%s' is unavailable while PTAH_ATLAS_STRICT_COMPAT is enabled.

Unset PTAH_ATLAS_STRICT_COMPAT to use Ptah's full compatibility surface.
`, path) + "\n"
}

func failAtlasStrictCompatGate(cmd *cobra.Command, path string) error {
	body := atlasStrictCompatGateBody(path)
	unsupportedErr := errors.New(strings.TrimSpace(strings.SplitN(body, "\n", 2)[0]))
	if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "Abort: %s", body); err != nil {
		return exitcode.New(atlasErrorExitCode,
			fmt.Errorf("%w: write strict-compatibility diagnostic: %w", unsupportedErr, err))
	}
	return exitcode.New(atlasErrorExitCode, unsupportedErr)
}

func newAtlasUnsupportedCommand(verb atlasUnsupportedVerb) *cobra.Command {
	cmd := &cobra.Command{
		Use:   verb.use,
		Short: verb.short,
		Long:  "This compatibility command is not implemented by Ptah.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			err := fmt.Errorf("%s is not implemented by Ptah", cmd.CommandPath())
			if _, writeErr := fmt.Fprintf(cmd.ErrOrStderr(), "%s: %s\n", cmdutil.ErrorPrefix(cmd), err); writeErr != nil {
				return exitcode.New(1, fmt.Errorf("%w: write diagnostic: %w", err, writeErr))
			}
			return exitcode.New(1, err)
		},
	}
	cmd.SetHelpFunc(func(cmd *cobra.Command, _ []string) {
		fmt.Fprintf(cmd.OutOrStdout(), "%s is not implemented by Ptah.\n", cmd.CommandPath())
	})
	cmd.Annotations = map[string]string{atlasPreserveHelpAnnotation: "true"}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func atlasMigrateDownVerb() atlasVerb {
	return atlasVerb{
		use:        "down",
		displayUse: "down [flags] [amount]",
		short:      "Roll back migrations",
		native:     "migrations down",
		factory:    atlasMigrateDownTarget,
		// The amount argument counts back from the last applied migration,
		// `migrate down 2` reverting up to two, and with neither an amount nor
		// a version or tag the documented default reverts the last applied
		// file: https://atlasgo.io/versioned/down. The native rollback counts
		// with --limit, and [atlasMigrateDownStop] forwards a limit of 1 where
		// nothing names where to stop.
		positionals: []atlasPositionalArg{{
			name:       "amount",
			nativeName: atlasMigrateDownLimitFlag,
			mapAll:     atlasMigrateDownAmount,
		}},
		positionalOptional: true,
		finishNativeArgs:   atlasMigrateDownStop,
		// An Atlas-surface verb defaults to the Atlas revision-table layout, like
		// `migrate set` above: without this prefix the native --revision-format
		// default of "ptah" silently no-ops against the atlas_schema_revisions
		// rows `atlas migrate apply` writes. --confirm suppresses the native
		// safety prompt because Atlas migrate down executes non-interactively.
		//
		// --log-level warn is what keeps this verb as quiet as the rest of the
		// binary. The Atlas-compatible surface is quiet by construction
		// (cmd/ptah-compat/main.go installs cliobs.QuietDefaultLogger), but that
		// only lowers what the *default* logger accepts. This is the one
		// forwarded verb whose native target starts its own observability
		// runtime (cliobs.Start), and that runtime installs a fresh logger over
		// the quiet default at the native --log-level default of "info" — so the
		// migrator's lifecycle log and the dialect writers' "[DRY RUN] Would ..."
		// narration land on the compat command's stderr (stokaro/ptah#969).
		// warn, not error: it reproduces the #968 threshold exactly, so a
		// Warn-level diagnostic that exists on no other channel (a migration
		// lock that would not release, a skipped out-of-order migration, a
		// connection that would not close) still reaches the user.
		//
		// --dir-format atlas reads the directory the way `migrate apply` and
		// `migrate hash` on this surface read it. Left to the native default,
		// a directory whose files end in .up.sql is read as a Ptah directory,
		// and the rollback compares each applied row's atlas.sum hash with the
		// hex digest of the file: `checksum mismatch` on every directory
		// `ptah migrations generate` writes.
		//
		// User args are appended after the prefix, so an explicit native
		// `--revision-format ptah` or `--log-level info` pass-through still
		// overrides the default (pflag keeps the last value).
		//
		// The level is NOT in this list, because it cannot be unconditional.
		// Under `--log-format json` the emitter turns the whole report into
		// Info-level records, so lowering the threshold deletes the command's
		// output rather than its narration -- measured, 2687 bytes became 0 on
		// a rollback that still ran. quietingLogLevelArgs applies it only where
		// the report reaches the writer directly.
		prefixArgs:     []string{"--revision-format", "atlas", "--dir-format", atlasDirFormatDefault, "--confirm"},
		quietNarration: true,
		// The community binary has none of these flags. The lock name in
		// particular would be read and then ignored, since a forwarded run
		// takes the default lock. --limit is the native count the amount
		// argument forwards to: typed beside it, one of the two would be
		// dropped, and the --format path refuses it as unknown. This surface
		// trusts replayed SQL through PTAH_TRUST_REPLAY_SQL alone, which the
		// target still reads through the native binding.
		nativeOnlyFlags: []string{
			"confirm", "dir-format", "migration-lock-name", atlasMigrateDownLimitFlag, dbcli.TrustReplaySQLFlagName,
			dbcli.RetainClickHouseProfileFlagName,
			valuerounding.FlagName,
		},
		nativeProjectConfig: true,
		flags: atlasTargetEnvDisabled(atlasMigrateDownUnboundFlags, []atlasargs.Flag{
			atlasargs.NativeString("url", "u", "Database URL", "db-url"),
			atlasargs.NativeLocalDir("dir", "", "Migration directory", "migrations-dir"),
			// Atlas uses --dev-url for dynamic down planning; Ptah replays and
			// verifies the pre-planned rollback on the same throwaway database
			// before touching the target (native --shadow-db).
			atlasargs.NativeString("dev-url", "", "Dev database URL the rollback plan is verified on before applying it", "shadow-db"),
			// PTAH_TO_VERSION names the version on this surface. The native
			// name's variable, PTAH_TARGET, is unbound on the target, so the
			// forwarded run and the --format run stop at the same version.
			atlasDownStopFlag("to-version", "Target version to roll back to", "target"),
			// --to-tag resolves against the tags `ptah migrations tag` records
			// in the database, not against a hosted registry. The waiver this
			// replaces said migration tags require one; they do not, and the
			// tag namespace added for stokaro/ptah#1621 is where these resolve.
			atlasDownStopFlag("to-tag", "Target migration tag to roll back to", "to-tag"),
			atlasargs.NativeBool("dry-run", "", "Show rollback plan without applying it", "dry-run"),
			// --format is implemented by newAtlasMigrateDownCommand, which
			// intercepts it before the arg mapper runs. The Unsupported marker
			// here is defense-in-depth: if a --format value ever reaches the
			// mapper it still fails loudly instead of leaking to the native
			// command as an unknown flag.
			atlasargs.UnsupportedString("format", "", "Atlas Go template output format"),
			atlasRevisionsSchemaFlag("Schema for the revision table"),
			atlasargs.NativeString("lock-timeout", "", "Timeout for acquiring migration locks", "migration-lock-timeout"),
			// --skip-checks bypasses the pre-migration checks the down bodies
			// being rolled back carry.
			//
			// A down body's checks run before its statements and abort the
			// rollback (stokaro/ptah#1715), so there is a real thing to
			// bypass: refusing the flag leaves an operator with a blocking
			// check no flag can get past.
			atlasargs.NativeBool("skip-checks", "", "Skip the pre-migration checks in the down migrations being rolled back", "skip-checks"),
			// --plan derives the rollback from the schema difference instead of
			// running the down bodies, which is what makes a migration with no
			// down body revertible.
			//
			// The waiver this replaces called dynamic down planning
			// hosted-only. It is not: the target version's schema is built on
			// --dev-url and compared against the live database, both locally
			// (stokaro/ptah#1621).
			atlasargs.NativeBool("plan", "", "Derive the rollback from the schema difference instead of running the down migrations", "plan"),
		}),
	}
}

// atlasMigrateTestVerb forwards `atlas migrate test` to the native
// `ptah migrations test` runner. Atlas's Pro-only migration testing verb maps
// onto Ptah's open testing engine: --dir is the migration directory
// (Atlas-format by default, like the other migrate verbs), --dev-url selects
// the throwaway database the cases run against (an ephemeral SQLite database
// when omitted), and the optional paths name YAML or .test.hcl files and
// directories of test cases. The default is ./tests.
func atlasMigrateTestVerb() atlasVerb {
	return atlasVerb{
		use:                "test",
		displayUse:         "test [flags] [paths]",
		short:              "Run declarative migration tests against a dev database",
		native:             "migrations test",
		factory:            atlasEnvOffTarget(atlasTestCaseDirOffTarget(func() *cobra.Command { return migrationstest.NewMigrationsTestCommandWith(true, testpaths.Paths) }), "atlas-env", "env", "config", atlasVarFlagName),
		projectConfig:      applyAtlasMigrateTestProjectConfig,
		positionals:        []atlasPositionalArg{{name: "paths", nativeName: "dir", repeatable: true}},
		positionalOptional: true,
		// The compatibility surface enables profiling through PTAH_ATLAS_TEST_PROFILE.
		nativeOnlyFlags: append(testprofile.Names(), "atlas-env"),
		nativeOnlyInvocation: func(name string) string {
			if name == "atlas-env" {
				return "--atlas-env"
			}
			return testprofile.Invocation(name)
		},
		flags: []atlasargs.Flag{
			atlasMigrationsDirFlag(),
			atlasMigrateDirFormatFlag("dir-format"),
			atlasTestDevURLFlag(),
			atlasargs.String("run", "", "Run only test cases matching a Go regular expression"),
			atlasTestReportFlag(),
			atlasTestSeedDirFlag(),
			// Atlas's published CLI reference registers --revisions-schema on
			// `migrate test` ("name of the schema the revisions table resides
			// in"), the same spelling it carries on apply, status and set. It
			// maps onto the native --migrations-schema, which places the
			// revision table a migrate_to step writes.
			atlasRevisionsSchemaFlag("Schema the revision table written by a migrate_to step resides in"),
		},
	}
}

// atlasTestCaseDirOffTarget returns factory with the environment binding
// disabled on the native --dir, which names the test-case directory there. On
// this surface PTAH_DIR names the migration directory, and the test-case
// directory is the positional argument.
func atlasTestCaseDirOffTarget(factory func() *cobra.Command) func() *cobra.Command {
	return atlasEnvOffTarget(factory, "dir")
}

// atlasTestDevURLFlag registers the --dev-url that `migrate test` and
// `schema test` run their cases against.
//
// A docker:// value is passed through to the native verb, which provisions it.
// Refusing the scheme here, at flag-parse time, is honest only while nothing
// downstream can provision one; with the native runners wired to
// internal/devdocker it is a deleted capability instead (stokaro/ptah#844,
// AGENTS.md compatibility rule (c)).
//
// What is decidable from the URL text alone -- an image no engine table names,
// a form the pinned community binary rejects -- is still refused, by the
// provisioner, in that binary's own words. A directly connectable URL travels
// untouched, so a dialect Ptah does not support still reports itself at the
// connector.
func atlasTestDevURLFlag() atlasargs.Flag {
	// The native runners bind no variable to --db-url, so PTAH_DB_URL is not a
	// second spelling of this flag: an env's dev stands beside it.
	return atlasAdapterOnlyFlag(
		atlasargs.NativeString("dev-url", "", "Dev database URL the test cases run against", "db-url"))
}

// atlasTestReportFlag registers the report format both test verbs forward to
// the --format flag of their native runner. [outputformat.TestReport] is the
// one place that decides which formats exist, and it refuses another one here,
// where the refusal can name the flag of this surface.
func atlasTestReportFlag() atlasargs.Flag {
	const name = "report"
	flag := atlasargs.NativeString(name, "", "Report format: text, json, or html", outputformat.FlagName)
	flag.MapValue = func(value string) (string, error) { return outputformat.TestReport(name, value) }
	return flag
}

// atlasTestSeedDirFlag registers the run-level seed directory both test verbs
// forward to their native runner. Without it a case set whose seed step omits
// an inline dir could not run at all under the Atlas-shaped surface: the run
// was refused as invalid before any database was touched.
func atlasTestSeedDirFlag() atlasargs.Flag {
	flag := atlasargs.String("seeds-dir", "", "Default directory for seed steps that omit dir")
	flag.MapValue = atlasTestSeedDirValue
	return flag
}

// atlasTestSeedDirValue maps one seed directory.
//
// This surface spells directories as file:// URLs, so one written that way
// resolves to its local path instead of reaching the native runner as a
// directory name that cannot exist. Any other scheme is refused in the words of
// the flag that has it: a seed directory is not the migration directory whose
// wording the shared local-directory mapper would otherwise borrow.
func atlasTestSeedDirValue(value string) (string, error) {
	if strings.Contains(value, "://") && !fileurl.Is(value) {
		return "", errors.New("a seed directory is a local path or a file:// URL")
	}
	dir, err := atlasargs.ParseLocalDir(value)
	if err != nil {
		return "", err
	}
	if len(dir.Query) > 0 {
		return "", errors.New("seed directory URL query parameters are not supported")
	}
	return dir.Path, nil
}

// atlasMigrationsDirFlag maps the Atlas --dir migration-directory URL (default
// file://migrations) onto the native --migrations-dir local path.
func atlasMigrationsDirFlag() atlasargs.Flag {
	flag := atlasargs.NativeStringDefault(
		"dir",
		"",
		"Migration directory",
		"migrations-dir",
		"file://migrations",
	)
	flag.MapValue = atlasargs.LocalDirValue
	return atlasAdapterOnlyFlag(flag)
}

// atlasMigrateEditVerb forwards `atlas migrate edit` to the native
// `ptah migrations edit` command. The {name | version} positional maps to the
// native --version value (a migration file name contributes its leading version
// digits), --dir maps to the native migration directory (Atlas-format by
// default via --dir-format), and the editor resolves from $VISUAL, then
// $EDITOR, like the native command. After the editor exits, the native command
// rewrites the directory checksum so validation keeps passing.
func atlasMigrateEditVerb() atlasVerb {
	return atlasVerb{
		use:        "edit",
		displayUse: "edit [flags] {name | version}",
		short:      "Edit a migration file and update the directory checksum",
		native:     "migrations edit",
		factory:    migrateedit.NewMigrateEditCommand,
		positionals: []atlasPositionalArg{{
			name:       "version",
			nativeName: "version",
			mapValue:   atlasMigrateVersionValue,
		}},
		prefixArgs:          atlasMigrateMaintPrefixArgs(),
		nativeOnlyFlags:     append(atlasMigrateMaintNativeOnlyFlags(), "down-file", "editor", "up-file"),
		flags:               atlasMigrateMaintFlags(),
		nativeProjectConfig: true,
		projectConfig:       applyAtlasMigrateMaintProjectConfig,
	}
}

// atlasMigrateRebaseVerb forwards `atlas migrate rebase` to the native
// `ptah migrations rebase` command, which re-timestamps the selected migration
// to the end of history and rewrites the directory checksum. The repeatable
// {name | version} positional maps to the native --version, one flag pair per
// value, so the migrations move in the order given and the checksum is written
// once. Version ranges are refused.
func atlasMigrateRebaseVerb() atlasVerb {
	return atlasVerb{
		use:        "rebase",
		displayUse: "rebase [flags] {name | version}...",
		short:      "Move migrations to the end of history and update the directory checksum",
		native:     "migrations rebase",
		factory:    migraterebase.NewMigrateRebaseCommand,
		positionals: []atlasPositionalArg{{
			name:       "version",
			nativeName: "version",
			mapValue:   atlasMigrateVersionValue,
			repeatable: true,
		}},
		prefixArgs:          atlasMigrateMaintPrefixArgs(),
		nativeOnlyFlags:     atlasMigrateMaintNativeOnlyFlags(),
		flags:               atlasMigrateMaintFlags(),
		nativeProjectConfig: true,
		projectConfig:       applyAtlasMigrateMaintProjectConfig,
	}
}

// atlasMigrateRmVerb forwards `atlas migrate rm` to the native
// `ptah migrations rm` command, which deletes the selected migration's files
// and rewrites the directory checksum.
func atlasMigrateRmVerb() atlasVerb {
	return atlasVerb{
		use:        "rm",
		displayUse: "rm [flags] {name | version}",
		short:      "Remove a migration file and update the directory checksum",
		native:     "migrations rm",
		factory:    migraterm.NewMigrateRmCommand,
		positionals: []atlasPositionalArg{{
			name:       "version",
			nativeName: "version",
			mapValue:   atlasMigrateVersionValue,
		}},
		prefixArgs:          atlasMigrateMaintPrefixArgs(),
		nativeOnlyFlags:     atlasMigrateMaintNativeOnlyFlags(),
		flags:               atlasMigrateMaintFlags(),
		nativeProjectConfig: true,
		projectConfig:       applyAtlasMigrateMaintProjectConfig,
	}
}

// atlasMigrateLsVerb forwards `atlas migrate ls` to the native
// `ptah migrations ls` command, which lists a migration directory without
// contacting a database. --dir maps to the native migration directory, and -l
// and -s map onto the native --latest and --short.
func atlasMigrateLsVerb() atlasVerb {
	return atlasVerb{
		use:              "ls",
		displayUse:       "ls [flags]",
		short:            "List the migration files in the directory",
		native:           "migrations ls",
		factory:          migratels.NewMigrateLsCommand,
		prefixArgs:       atlasMigrateReadPrefixArgs(),
		nativeOnlyFlags:  atlasMigrateReadNativeOnlyFlags(),
		requireDirScheme: true,
		flags: []atlasargs.Flag{
			atlasMigrationsDirFlag(),
			atlasargs.Bool("latest", "l", "Print only the latest migration file"),
			atlasargs.Bool("short", "s", "Print only the migration version, omitting the description and the .sql suffix"),
		},
	}
}

// atlasMigrateShowVerb forwards `atlas migrate show` to the native
// `ptah migrations show` command, which prints a stored migration's SQL. The
// repeatable {name | version} positional maps to the native --version, one flag
// pair per value, so naming several migrations in one run prints all of them
// instead of refusing.
func atlasMigrateShowVerb() atlasVerb {
	return atlasVerb{
		use:        "show",
		displayUse: "show [flags] {name | version}...",
		short:      "Print the contents of one or more migration files",
		native:     "migrations show",
		factory:    migrateshow.NewMigrateShowCommand,
		positionals: []atlasPositionalArg{{
			name:       "version",
			nativeName: "version",
			mapValue:   atlasMigrateVersionValue,
			repeatable: true,
		}},
		prefixArgs:       atlasMigrateReadPrefixArgs(),
		nativeOnlyFlags:  append(atlasMigrateReadNativeOnlyFlags(), "direction", "version"),
		requireDirScheme: true,
		flags:            []atlasargs.Flag{atlasMigrationsDirFlag()},
	}
}

// atlasMigrateReadPrefixArgs are the native decisions the read-only directory
// verbs make on their caller's behalf, because this surface offers no flag for
// either.
//
// --dir-format is pinned to the Atlas layout for the reason every other verb on
// this surface pins it: a directory reached through the Atlas spelling is an
// Atlas directory, and the verbs being mirrored register no --dir-format of
// their own, so accepting one here would be a flag they reject.
//
// --verify-sum is pinned on because the surface being mirrored refuses a
// migration directory whose integrity file is missing or stale before it lists
// or prints anything. The native default is the opposite -- these are read-only
// verbs, outside the always-on integrity class -- so without this the compat
// spelling would accept a directory the mirrored surface refuses, which is the
// one direction the compatibility policy does not allow.
func atlasMigrateReadPrefixArgs() []string {
	return []string{"--dir-format", atlasDirFormatDefault, "--verify-sum"}
}

// atlasMigrateReadNativeOnlyFlags lists the native read flags the Atlas-shaped
// ls and show verbs do not accept; use the native `ptah migrations ls|show`
// commands for them.
func atlasMigrateReadNativeOnlyFlags() []string {
	return []string{
		"dir-format",
		"migrations-dir",
		dbcli.PlainHTTPFlagName,
		"verify-sum",
	}
}

func atlasMigrateMaintFlags() []atlasargs.Flag {
	return []atlasargs.Flag{
		atlasMigrationsDirFlag(),
		atlasMigrateDirFormatFlag("dir-format"),
	}
}

func applyAtlasMigrateMaintProjectConfig(
	flags []atlasargs.Flag,
	args []string,
	project atlasProject,
	projectFlags atlasProjectFlagValues,
) (mappedArgs, nativeArgs []string, err error) {
	mappedArgs, nativeArgs, err = applyAtlasProjectConfigToArgs(flags, args, project, projectFlags)
	if err != nil {
		return nil, nil, err
	}
	if project.Config.DatabaseURL != "" {
		// A selected environment pins the database whose history the guard reads.
		nativeArgs = append(nativeArgs, "--db-url", project.Config.DatabaseURL,
			"--migrations-schema", project.Config.Migration.RevisionsSchema,
			"--migrations-table", revisiontable.Atlas)
	}
	return mappedArgs, nativeArgs, nil
}

// atlasMigrateMaintPrefixArgs are the native flags every forwarded edit,
// rebase and rm starts with. Their guard refuses a version the database has
// applied, and it reads the applied history in the revision table `migrate
// apply` writes: Atlas's atlas_schema_revisions, where Atlas keeps it. Left to
// the native default, the guard reads Ptah's schema_migrations, which a
// history applied through this surface never wrote, finds nothing applied and
// removes, moves or rewrites the file of an applied migration.
func atlasMigrateMaintPrefixArgs() []string {
	return []string{"--" + dbcli.RevisionTableFormatFlagName, string(migrator.RevisionTableFormatAtlas)}
}

// atlasMigrateMaintNativeOnlyFlags lists the native maintenance flags the
// Atlas-shaped edit/rebase/rm verbs do not accept; use the native
// `ptah migrations edit|rebase|rm` commands for them.
func atlasMigrateMaintNativeOnlyFlags() []string {
	return []string{
		"atlas-env",
		"connect-timeout",
		"db-url",
		"force",
		"migrations-dir",
		"migrations-schema",
		"migrations-table",
		dbcli.RevisionTableFormatFlagName,
		"version",
	}
}

// atlasMigrateVersionValue maps an Atlas {name | version} positional onto the
// native --version value: a bare version passes through, and a migration file
// name (for example 20060102150405_name.sql) contributes its exact version.
func atlasMigrateVersionValue(value string) (string, error) {
	version := strings.TrimSpace(value)
	if strings.Contains(version, "...") {
		return "", fmt.Errorf("Atlas accepts version ranges, but Ptah does not implement range selection yet")
	}
	token, _, _ := strings.Cut(strings.TrimSuffix(version, ".sql"), "_")
	if token == "" {
		return "", fmt.Errorf("cannot determine a migration version from %q", value)
	}
	return token, nil
}

// atlasSchemaTestVerb forwards `atlas schema test` to the native
// `ptah schema test` runner. The desired schema URL (-u/--url) maps to the
// native desired-schema root, --dev-url selects the throwaway database
// (ephemeral SQLite when omitted), and the optional paths select YAML or .test.hcl files
// and directories of test cases.
//
// -s/--schema restricts the desired schema before the cases run. Atlas registers
// it as a repeatable `strings` flag (atlasgo.io/cli-reference); the arg mapper
// rewrites every occurrence, and the native flag is a string array, so repeated
// values accumulate instead of the last one winning.
// atlasSchemaTestNativeCommand builds the native `schema test` this verb
// forwards to, with --var made explicit-only on the target.
//
// PTAH_VAR belongs to this surface. refreshAtlasProjectFlagEnvironment lifts it
// into the adapter's own --var before the verb runs, and what the native
// command receives afterwards is whatever the adapter decided from it: the
// run's values, the values of the data block that scoped the desired schema, or
// none at all. The forwarded target has the same env binding installed, so
// leaving it in place turns that last answer back into the first -- with no
// explicit --var to mark the flag as set, the target reads PTAH_VAR itself, and
// a scope declaring no vars silently inherits the run-wide value it exists to
// refuse. The test then passes against a schema nobody asked for.
//
// The opt-out loses nothing, because a run the adapter did not scope has
// already had the variable's value forwarded explicitly. It is scoped to this
// verb because this is the only one that decides a native flag's whole value
// and can decide it to be empty; a verb that grows the same shape needs the
// same opt-out, and for the same reason.
//
// The native --schema-file and --source-db-url name the desired schema too, and
// this surface spells neither: -u does. Left bound, PTAH_SCHEMA_FILE and
// PTAH_SOURCE_DB_URL replaced or contradicted the env's schema
// (stokaro/ptah#8412).
func atlasSchemaTestNativeCommand() *cobra.Command {
	// A SQL schema file means SQL Server's own types here, as it does for
	// `schema apply` on this surface: the community binary runs the file on
	// the dev database.
	//
	// The --dev-url database is a dev database here, so the run claims it and
	// empties it again, as every verb of this surface that takes --dev-url
	// does.
	cmd := schema.NewSchemaTestCommandWith(schema.TestCommandConfig{
		Shape: planext.StatementShapeCatalog, SQLTypeNames: sqlschema.EngineTypeNames, ResetDevDatabase: true, TestPaths: testpaths.Paths,
	})
	for _, name := range []string{atlasVarFlagName, "schema-file", "source-db-url"} {
		if err := cmdflags.DisableEnvBinding(cmd.Flags(), name); err != nil {
			panic(err)
		}
	}
	run := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if err := selectAtlasSchemaTestSource(cmd.Flags()); err != nil {
			return err
		}
		return run(cmd, args)
	}
	return cmd
}

// selectAtlasSchemaTestSource moves the value of -u/--url, which arrives in the
// native --root-dir, to the native flag that takes its kind. This surface has
// one flag for a directory of Go annotations, a schema file and a database, and
// the native command has one flag for each. It runs on the parsed flags, so the
// last of several -u values is the one that is moved.
func selectAtlasSchemaTestSource(flags *pflag.FlagSet) error {
	const rootDir = "root-dir"
	source := flags.Lookup(rootDir)
	if source == nil || !source.Changed {
		return nil
	}
	name, value := schema.TestSourceFlag(source.Value.String()), source.Value.String()
	if name == rootDir {
		return nil
	}
	if err := source.Value.Set(source.DefValue); err != nil {
		return err
	}
	source.Changed = false
	return flags.Set(name, value)
}

func atlasSchemaTestVerb() atlasVerb {
	return atlasVerb{
		use:                "test",
		displayUse:         "test [flags] [paths]",
		short:              "Run declarative schema tests against a dev database",
		native:             "schema test",
		factory:            atlasTestCaseDirOffTarget(atlasSchemaTestNativeCommand),
		positionals:        []atlasPositionalArg{{name: "paths", nativeName: "dir", repeatable: true}},
		positionalOptional: true,
		// The compatibility surface enables profiling through PTAH_ATLAS_TEST_PROFILE.
		nativeOnlyFlags:      testprofile.Names(),
		nativeOnlyInvocation: testprofile.Invocation,
		projectConfig:        applyAtlasSchemaTestProjectConfig,
		projectContext:       withAtlasSchemaTestVars,
		flags: []atlasargs.Flag{
			atlasSchemaTestSourceFlag(),
			atlasTestDevURLFlag(),
			atlasargs.String("run", "", "Run only test cases matching a Go regular expression"),
			atlasForwardedSchemaFlag(atlasargs.String(atlasSchemaFlagName, atlasSchemaFlagShorthand, "Restrict the desired schema to these schema names")),
			atlasTestReportFlag(),
			atlasTestSeedDirFlag(),
		},
	}
}

// atlasSchemaTestSourceFlag registers `schema test`'s -u/--url desired-state
// source.
//
// The flag was typed as a migration directory, so every database URL was
// refused with "only local file:// migration directories are supported" -- a
// message naming a concept the flag does not have, on a flag that has accepted
// .sql and .hcl schema files since they were added. Database URLs now pass
// through to the resolver the sibling desired-state verbs already use, and the
// kinds that genuinely cannot be a desired state keep a loud refusal worded for
// what the flag actually is.
func atlasSchemaTestSourceFlag() atlasargs.Flag {
	flag := atlasargs.NativeString(
		"url",
		"u",
		"Desired schema source URL: a local file:// directory of Go schema annotations,"+
			" a schema file (.hcl, .yaml, .yml, .sql, or .dbml), or a database URL",
		"root-dir",
	)
	flag.MapValue = atlasSchemaTestSourceValue
	// PTAH_ROOT_DIR is the native verb's variable; left bound, it replaced the
	// desired schema the env names.
	return atlasAdapterOnlyFlag(flag)
}

// atlasSchemaTestSourceValue maps one desired-state source URL.
//
// Plain paths and file:// URLs keep the pre-existing local handling verbatim,
// including its query-parameter and path-decoding errors, so a Go-annotation
// directory reaches the native scan exactly as before.
func atlasSchemaTestSourceValue(value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if !strings.Contains(trimmed, "://") || fileurl.Is(trimmed) {
		return atlasargs.LocalDirValue(value)
	}
	source, err := atlassource.Classify(trimmed, nil)
	if err != nil {
		return "", err
	}
	if source.Kind == atlassource.KindDatabase {
		return trimmed, nil
	}
	return "", fmt.Errorf(
		"atlas schema test does not support %s desired-state sources;"+
			" pass a directory of Go schema annotations, a schema file (.hcl, .yaml, .yml, .sql, or .dbml), or a database URL",
		source.Kind,
	)
}

// atlasCheckpointDirFormatFlag registers checkpoint's --dir-format. Both
// writable conventions pass through: `atlas` writes the single-file
// `-- atlas:checkpoint` convention plus atlas.sum, `ptah` writes the reversible
// two-file pair plus ptah.sum. Every other Atlas directory format keeps the
// shared "not implemented" rejection.
//
// The default is `atlas`, matching the default Atlas registers on
// this verb and every other compat migrate verb — an unflagged Atlas pipeline
// runs against an Atlas-format directory and must get an Atlas checkpoint back.
// The native `ptah migrations checkpoint` default stays `ptah`.
func atlasCheckpointDirFormatFlag() atlasargs.Flag {
	flag := atlasargs.NativeStringDefault(
		"dir-format",
		"",
		"Migration directory format",
		"dir-format",
		atlasDirFormatDefault,
	)
	flag.MapValue = atlasCheckpointDirFormatValue
	return flag
}

// atlasCheckpointNativeArgs sends the positional argument where the selected
// convention keeps a name. An Atlas checkpoint stores it as the tag of its
// directive. Ptah's pair stores no tag, so there it is the description in the
// file name.
func atlasCheckpointNativeArgs(native []string) ([]string, error) {
	if format, given := atlasNativeArgValue(native, "dir-format"); !given || format == atlasDirFormatDefault {
		return native, nil
	}
	mapped := slices.Clone(native)
	if index := slices.Index(mapped, "--tag"); index >= 0 {
		mapped[index] = "--description"
	}
	return mapped, nil
}

func atlasCheckpointDirFormatValue(value string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(value))
	switch normalized {
	case "ptah":
		return "ptah", nil
	case "", atlasDirFormatDefault:
		return atlasDirFormatDefault, nil
	default:
		if slices.Contains(unsupportedAtlasDirFormats, normalized) {
			return "", fmt.Errorf("Atlas accepts --dir-format=%s, but Ptah does not implement that directory format yet", normalized)
		}
		return "", fmt.Errorf("unknown Atlas migration directory format %q: expected atlas, golang-migrate, goose, flyway, liquibase, or dbmate", value)
	}
}

func atlasMigrateDirFormatFlag(nativeName string) atlasargs.Flag {
	flag := atlasargs.NativeStringDefault(
		"dir-format",
		"",
		"Migration directory format",
		nativeName,
		atlasDirFormatDefault,
	)
	flag.MapValue = atlasMigrateDirFormatValue
	return flag
}

// atlasMigrateDirFormatValue maps the Atlas --dir-format value onto the native
// directory format.
//
// An EMPTY value selects the native Atlas layout rather than being refused.
// Measured against the pinned community binary v1.3.0, `--dir-format ""` exits 0
// and reads the directory as Atlas on every verb that registers the flag —
// hash, validate, lint, new, status and set were each checked, not just the one
// stokaro/ptah#990 named — and `migrate checkpoint` already agreed with that
// through atlasCheckpointDirFormatValue. Refusing it here was the odd one out.
//
// This is the flag spelling. The query spelling of the same choice, `?format=`
// with an empty value, already resolves to the Atlas layout in
// atlasmigrate.ResolveApplyDirFormat, so the two spellings now agree.
func atlasMigrateDirFormatValue(value string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(value))
	if normalized == "" || normalized == atlasDirFormatDefault {
		return atlasDirFormatDefault, nil
	}
	if slices.Contains(unsupportedAtlasDirFormats, normalized) {
		return "", fmt.Errorf("Atlas accepts --dir-format=%s, but Ptah does not implement that directory format yet", normalized)
	}
	return "", fmt.Errorf("unknown Atlas migration directory format %q: expected atlas, golang-migrate, goose, flyway, liquibase, or dbmate", value)
}

// newAtlasVersionCommand exposes `version` as a subcommand and deliberately no
// --version/-v flag. That asymmetry with the native ptah binary -- which
// answers to all three spellings (stokaro/ptah#1064) -- is the point: this
// surface mirrors a command set that carries neither flag, and the mirrored
// command set is what scripts pointed at this binary are written against.
//
// Measured on this tree, same argv, against the command set being mirrored:
//
//	--version -> "Error: unknown flag: --version\n", exit 1
//	-v        -> "Error: unknown shorthand flag: 'v' in -v\n", exit 1
//
// and neither surface's --help lists a --version row; both list only the
// `version` command. Adding the flag here would make this binary exit 0 where
// the surface it mirrors exits 1, which is a compatibility regression, not a
// fix. TestCompatCommand_RootRejectsVersionFlag pins that on the root command,
// which is where the regression would appear: setting cobra's Version field
// anywhere on this tree is all it takes to auto-register --version and -v.
func newAtlasVersionCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print Ptah version information",
		RunE: func(cmd *cobra.Command, _ []string) error {
			buildinfo.Write(cmd.OutOrStdout(), buildinfo.Resolve())
			return nil
		},
	}
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func newAtlasLicenseCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "license",
		Short: "Print license information",
		RunE: func(cmd *cobra.Command, _ []string) error {
			licensetext.Write(cmd.OutOrStdout())
			return nil
		},
	}
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func newAtlasAdapterCommand(group string, verb atlasVerb) *cobra.Command {
	verb.flags = atlasRepeatedFlagsForTarget(group, verb)
	mapper := atlasArgMapper(group, verb)
	if verb.factory != nil {
		cmd := cmdadapter.NewForwardCommandWithArgsMapper(
			atlasAdapterUse(verb),
			verb.short,
			verb.native,
			atlasPrefixOffTarget(atlasNativeHistoryOffTarget(atlasMarkedEnvOffTarget(
				atlasNativeEnvTarget(verb.factory, verb.flags), verb.flags)), verb.prefixArgs),
			mapper,
			verb.prefixArgs...,
		)
		// The forward command reads its own arguments, and pflag splits a group
		// of shorthands such as -ls before it reads a flag. Split here, the help
		// check and every reader after it see the flags pflag would see. cobra
		// declares -h on every command, and pflag reads it in a group as any
		// boolean: -lh and -hl ask for this command's help rather than reaching
		// the native one.
		groupFlags := append(slices.Clone(verb.flags), atlasargs.Bool("help", "h", "help for "+verb.use))
		forward := cmd.RunE
		cmd.RunE = func(cmd *cobra.Command, args []string) error {
			return forward(cmd, atlasargs.ExpandShorthands(groupFlags, args))
		}
		registerAtlasFlags(cmd, verb.flags)
		cmdforward.Refuse(cmd, verb.nativeOnlyFlags...)
		return cmd
	}
	cmd := &cobra.Command{
		Use:   atlasAdapterUse(verb),
		Short: verb.short,
		Long:  atlasCommandLong(group, verb),
		RunE: func(_ *cobra.Command, _ []string) error {
			if verb.native == "" {
				return fmt.Errorf("atlas %s %s is not implemented yet", group, verb.use)
			}
			return fmt.Errorf("atlas %s %s execution is not implemented yet; use `ptah %s`", group, verb.use, verb.native)
		},
	}
	registerAtlasFlags(cmd, verb.flags)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

// atlasNativeEnvTarget returns factory with the environment binding disabled on
// the native flag of every flag marked [atlasargs.Flag.NativeEnv]. The adapter
// reads that variable, maps it and forwards the result, and a forwarded value
// marks the native flag as set. When the adapter forwards nothing, a target
// left to read the variable itself would take it unmapped, so the binding is
// disabled and the value is read once, by the adapter.
func atlasNativeEnvTarget(factory func() *cobra.Command, flags []atlasargs.Flag) func() *cobra.Command {
	var names []string
	for _, flag := range flags {
		if flag.NativeEnv && flag.NativeName != "" {
			names = append(names, flag.NativeName)
		}
	}
	if len(names) == 0 {
		return factory
	}
	return func() *cobra.Command {
		target := factory()
		for _, name := range names {
			if err := cmdflags.DisableEnvBinding(target.Flags(), name); err != nil {
				panic(err)
			}
		}
		return target
	}
}

// atlasAdapterOnlyFlag marks flag as the only source of the native flag it
// forwards to: the forwarded target reads no PTAH_* variable of the native name.
// The adapter's own PTAH_* variable, atlas.hcl and the command line decide it.
//
// It is for the flags that say which database or directory a run works on. A
// variable left bound on the target replaced what atlas.hcl named:
// PTAH_DB_URL the env's url on `migrate down`, PTAH_SHADOW_DB its dev database
// on `migrate down` and `migrate checkpoint`, and PTAH_MIGRATIONS_DIR its
// directory on most `migrate` verbs, while `migrate apply` and `migrate status`
// read none of them (stokaro/ptah#8412).
func atlasAdapterOnlyFlag(flag atlasargs.Flag) atlasargs.Flag {
	flag.TargetEnvDisabled = true
	return flag
}

// atlasMarkedEnvOffTarget returns factory with the environment binding disabled
// on the native flag of every flag marked [atlasargs.Flag.TargetEnvDisabled].
func atlasMarkedEnvOffTarget(factory func() *cobra.Command, flags []atlasargs.Flag) func() *cobra.Command {
	var names []string
	for _, flag := range flags {
		if flag.TargetEnvDisabled {
			names = append(names, cmp.Or(flag.NativeName, flag.Name))
		}
	}
	return atlasEnvOffTarget(factory, names...)
}

// atlasEnvOffTarget returns factory with the environment binding disabled on
// each of the named flags of the target.
func atlasEnvOffTarget(factory func() *cobra.Command, names ...string) func() *cobra.Command {
	return func() *cobra.Command {
		target := factory()
		for _, name := range names {
			if err := cmdflags.DisableEnvBinding(target.Flags(), name); err != nil {
				panic(err)
			}
		}
		return target
	}
}

// atlasStrictNativeAliases are the native database and directory flags whose
// PTAH_* variables strict mode refuses although no forwarded run reads them: a
// job that exported one for the native commands learns that this surface does
// not take it.
var atlasStrictNativeAliases = []string{"db-url", "shadow-db", "migrations-dir", "migration-lock-timeout"}

// atlasNativeHistoryFlags are the native flags that say where the history of
// applied migrations is: the revision table, its schema and its layout.
var atlasNativeHistoryFlags = []string{
	dbcli.MigrationsSchemaFlagName,
	dbcli.MigrationsTableFlagName,
	dbcli.RevisionTableFormatFlagName,
}

// atlasNativeHistoryOffTarget returns factory with the environment binding
// disabled on every flag of [atlasNativeHistoryFlags] the target has. A
// forwarded verb that reads applied history reads Atlas's
// atlas_schema_revisions: the adapter forwards the Atlas layout to `migrate
// down`, `edit`, `rebase` and `rm`, and the table sits where only this
// surface's own flags place it, through --revisions-schema where the verb
// takes one. `migrate apply` and `migrate status` read no
// PTAH_MIGRATIONS_SCHEMA, PTAH_MIGRATIONS_TABLE or PTAH_REVISION_FORMAT, so a
// target left to read one would act on a history those verbs never see:
// `migrate down` under PTAH_MIGRATIONS_SCHEMA=other reverts nothing and creates
// other.atlas_schema_revisions. A value the adapter forwards is typed, so it
// still reaches the target.
func atlasNativeHistoryOffTarget(factory func() *cobra.Command) func() *cobra.Command {
	return func() *cobra.Command {
		target := factory()
		for _, name := range atlasNativeHistoryFlags {
			if target.Flags().Lookup(name) == nil {
				continue
			}
			if err := cmdflags.DisableEnvBinding(target.Flags(), name); err != nil {
				panic(err)
			}
		}
		return target
	}
}

// atlasPrefixOffTarget returns factory with the environment binding disabled on
// every flag prefixArgs names. The adapter types those flags on every forwarded
// run, `--confirm` on `migrate down` and `--verify-sum` on `migrate ls`, so
// their native variables decide nothing here; left bound, the target would
// still check a present value and refuse a malformed PTAH_CONFIRM on a verb
// that takes no such variable.
func atlasPrefixOffTarget(factory func() *cobra.Command, prefixArgs []string) func() *cobra.Command {
	var names []string
	for _, arg := range prefixArgs {
		name, isFlag := strings.CutPrefix(arg, "--")
		if !isFlag {
			continue
		}
		name, _, _ = strings.Cut(name, "=")
		names = append(names, name)
	}
	return func() *cobra.Command {
		target := factory()
		for _, name := range names {
			if err := cmdflags.DisableEnvBinding(target.Flags(), name); err != nil {
				panic(err)
			}
		}
		return target
	}
}

// atlasRepeatedFlagsForTarget returns verb's flags with ForwardEach set on
// every repeatable flag whose native flag is repeatable too, a pflag
// stringArray. Such a native flag reads `a,b` as one value, so its values are
// forwarded one occurrence each; a native string or stringSlice flag reads the
// comma-separated join. The answer is read from the native command rather than
// declared beside the flag, so a native flag that changes type changes how it
// is forwarded. A repeatable flag whose native flag is missing or of another
// type panics when the tree is built, rather than forward values the native
// command misreads.
func atlasRepeatedFlagsForTarget(group string, verb atlasVerb) []atlasargs.Flag {
	if verb.factory == nil || !slices.ContainsFunc(verb.flags, func(flag atlasargs.Flag) bool {
		return flag.Kind == atlasargs.StringArrayFlag
	}) {
		return verb.flags
	}
	native := verb.factory()
	flags := slices.Clone(verb.flags)
	for i, flag := range flags {
		if flag.Kind != atlasargs.StringArrayFlag {
			continue
		}
		name := cmp.Or(flag.NativeName, flag.Name)
		target := native.Flags().Lookup(name)
		if target == nil {
			panic(fmt.Sprintf("atlas %s %s --%s forwards to --%s, which ptah %s does not register", group, verb.use, flag.Name, name, verb.native))
		}
		switch target.Value.Type() {
		case "stringArray":
			flags[i].ForwardEach = true
		case "string", "stringSlice":
		default:
			panic(fmt.Sprintf("atlas %s %s --%s forwards to --%s of type %s, which takes neither a joined list nor one value per occurrence",
				group, verb.use, flag.Name, name, target.Value.Type()))
		}
	}
	return flags
}

func atlasAdapterUse(verb atlasVerb) string {
	if verb.displayUse != "" {
		return verb.displayUse
	}
	if len(verb.positionals) == 0 {
		return verb.use
	}
	parts := make([]string, 0, 1+len(verb.positionals))
	parts = append(parts, verb.use)
	for _, positional := range verb.positionals {
		parts = append(parts, "<"+positional.name+">")
	}
	return strings.Join(parts, " ")
}

func atlasCommandLong(group string, verb atlasVerb) string {
	if verb.native == "" {
		return fmt.Sprintf("Atlas OSS `atlas %s %s` command path. Runtime behavior is not implemented yet.", group, verb.use)
	}
	return fmt.Sprintf("Atlas OSS `atlas %s %s` command path. The current native Ptah implementation is `ptah %s`.", group, verb.use, verb.native)
}

// registerAtlasRepeatedFlag declares a repeatable flag with the type its values
// are forwarded with. A joined flag is a StringSlice: Atlas prints these as
// `strings`, and the native command splits the joined value on its commas,
// which is what a pipeline passing `--schema a,b` expects. A flag forwarded
// one occurrence per value is a StringArray, because nothing splits its
// values: `-u` with a URL that holds a comma names one database.
func registerAtlasRepeatedFlag(flags *pflag.FlagSet, flag atlasargs.Flag) {
	if flag.ForwardEach {
		flags.StringArrayP(flag.Name, flag.Shorthand, nil, flag.Usage)
		return
	}
	flags.StringSliceP(flag.Name, flag.Shorthand, nil, flag.Usage)
}

func registerAtlasFlags(cmd *cobra.Command, flags []atlasargs.Flag) {
	for _, flag := range flags {
		switch flag.Kind {
		case atlasargs.StringFlag:
			cmd.Flags().StringP(flag.Name, flag.Shorthand, flag.Default, flag.Usage)
		case atlasargs.BoolFlag:
			cmd.Flags().BoolP(flag.Name, flag.Shorthand, false, flag.Usage)
		case atlasargs.UintFlag:
			cmd.Flags().UintP(flag.Name, flag.Shorthand, 0, flag.Usage)
		case atlasargs.StringArrayFlag:
			registerAtlasRepeatedFlag(cmd.Flags(), flag)
		}
		// The adapter reads the variable itself, through atlasargs.Map. The
		// declaration is repeated on the flag so that every reader of the tree
		// sees the variable refuse an empty value, as it does.
		if flag.EmptyEnv.Omitted != "" {
			if err := cmdflags.RefuseEmptyEnv(cmd.Flags(), flag.Name, flag.EmptyEnv); err != nil {
				panic(err)
			}
		}
		// A target whose binding of the native flag is disabled reads nothing,
		// and unless the adapter reads the variable itself, as it does for a
		// flag marked NativeEnv, nothing on the command does. Recorded, the
		// variable would be refused under strict mode on every command of the
		// tree, though no run reads it. The database and directory variables
		// are recorded anyway, so strict mode goes on refusing them.
		if flag.NativeName != "" && (flag.NativeEnv || !flag.TargetEnvDisabled ||
			slices.Contains(atlasStrictNativeAliases, flag.NativeName)) {
			if err := cmdflags.AddForwardedEnvBinding(
				cmd.Flags(),
				flag.Name,
				cmdflags.EnvName("PTAH", flag.NativeName),
			); err != nil {
				panic(err)
			}
		}
		if !flag.EnvDisabled {
			continue
		}
		// A flag the arg mapper will not read from the environment must not be
		// advertised with an "[env: PTAH_X]" suffix, or the help promises a
		// variable that does nothing. cmdflags owns that annotation, so the
		// opt-out has to be recorded there too — the same helper schema apply
		// uses for --auto-approve.
		if err := cmdflags.DisableEnvBinding(cmd.Flags(), flag.Name); err != nil {
			panic(err)
		}
	}
}

//nolint:gocognit // Each flag spelling and its position determine the forwarded arguments.
func atlasArgMapper(group string, verb atlasVerb) cmdadapter.ArgMapper {
	return func(
		cmd *cobra.Command,
		args []string,
		cleanup *cmdadapter.CleanupScope,
	) ([]string, context.Context, error) {
		profile, err := atlasTestProfileArgs(group, verb.use)
		if err != nil {
			return nil, nil, err
		}
		project, err := resolveAtlasVerbProject(cmd, group, verb, args, cleanup)
		if err != nil {
			return nil, nil, err
		}
		if err := dbcli.ReportIgnoredAtlasConstructs(cmd.Context(), cmd.ErrOrStderr(), project.project.Config); err != nil {
			return nil, nil, err
		}
		args = project.args
		if err := rejectNativeOnlyAtlasFlags(group, verb, args); err != nil {
			return nil, nil, err
		}
		positionalArgs := args
		args, nativeTail, err := mapAtlasPositionalArgs(group, verb, args)
		if _, refused := errors.AsType[*atlasPositionalRefusal](err); refused {
			if unknown := atlasUnknownFlag(cmd, verb, positionalArgs); unknown != nil {
				return nil, nil, unknown
			}
		}
		if err != nil {
			return nil, nil, err
		}
		// After the positional split, because on the mirrored surface the
		// arity check runs before the command body that reads --dir, and
		// before the flag mapper, because a directory URL naming no scheme is
		// refused there before the value is parsed as one.
		if err := requireAtlasVerbDirScheme(cmd, group, verb, project); err != nil {
			return nil, nil, err
		}
		verbFlags, err := atlasEnvAwareSourceFlags(group, verb, &project)
		if err != nil {
			return nil, nil, err
		}
		verbFlags = atlasInstanceDirFlags(verbFlags, project)
		mapped, err := atlasargs.Map(group, verb.use, verbFlags, args)
		if err != nil {
			return nil, nil, err
		}
		if err := refuseOneDatabaseForEveryInstance(project, mapped); err != nil {
			return nil, nil, err
		}
		mapped = append(quietingLogLevelArgs(verb, args), mapped...)
		mapped = append(mapped, project.nativeArgs...)
		if project.projectLoaded && slices.Contains(verb.nativeOnlyFlags, "atlas-env") {
			// The adapter resolved the directory. Only its SQL template
			// environment still needs to reach the native replay.
			mapped = append(mapped, "--atlas-env="+project.project.EnvName)
		}
		if verb.use == "test" {
			nativeTail, err = project.configuredTests(group, nativeTail)
			if err != nil {
				return nil, nil, err
			}
		}
		mapped = append(mapped, nativeTail...)
		if verb.finishNativeArgs != nil {
			if mapped, err = verb.finishNativeArgs(mapped); err != nil {
				return nil, nil, err
			}
		}
		return append(mapped, profile...), project.context, nil
	}
}

// atlasVerbArgs is one adapter invocation's Atlas-form arguments after the
// selected atlas.hcl environment has been merged into them. The project itself
// stays owned by the caller's cleanup scope.
type atlasVerbArgs struct {
	// args are the Atlas-form arguments with the project selection flags
	// removed and the project's values appended: exactly what atlasargs.Map
	// receives.
	args []string
	// nativeArgs bypass the Atlas flag mapper and are appended directly to the
	// forwarded native command. They carry adapter-derived values without
	// registering a duplicate Atlas-facing flag.
	nativeArgs []string
	// context carries the project's rooted migration directory and, for verbs
	// that ask for it, the merged native project config.
	context context.Context
	// project is the loaded atlas.hcl, zero when none was selected. It stays
	// open for the caller's cleanup scope, so a caller that has to read the
	// migration directory itself -- the atlas.sum gate on the writing verbs --
	// can read it through the same rooted boundary the forwarded native command
	// gets, instead of reopening the path unbounded.
	project atlasProject
	// projectFlags are the project selection flags this invocation resolved,
	// kept so a flag mapper can locate the config file the values came from.
	projectFlags atlasProjectFlagValues
	// projectLoaded reports whether a project file was actually selected. The
	// adapter loads one only when -c or --env names it, so a bare run has no
	// environment for an env:// reference to be read out of.
	projectLoaded bool
	// instances are the configs a verb marked [atlasVerb.eachInstance] hands
	// over, one per instance of the selected env; nil for every other verb.
	instances []projectconfig.Config
	// instanceDirs reports that each of instances carries its own migration
	// directory, so no --dir is forwarded; see
	// [atlasInstancesNameTheirDirectories].
	instanceDirs bool
}

// resolveAtlasVerbProject merges the Atlas project selection flags reachable
// from cmd with the inline ones, loads the selected atlas.hcl, and applies its
// values to the Atlas-form arguments.
//
// It is shared with the integrity verbs' converted-directory path
// (see newAtlasMigrateIntegrityCommand), which resolves the source directory
// format from this same state. Splitting it out is what keeps the format that
// selects the covered file set and the format the forwarded native command
// sees one decision rather than two computations that have to agree by
// inspection.
func resolveAtlasVerbProject(
	cmd *cobra.Command,
	group string,
	verb atlasVerb,
	args []string,
	cleanup *cmdadapter.CleanupScope,
) (atlasVerbArgs, error) {
	resolved := atlasVerbArgs{context: cmd.Context()}
	project, remaining, err := resolveAtlasProjectArgs(cmd, args)
	if err != nil {
		return atlasVerbArgs{}, err
	}
	resolved.args = remaining
	resolved.projectFlags = project.flags
	// The native target reads the project configuration this adapter selected
	// and nothing else. Left to itself it would discover ./atlas.hcl and
	// ./ptah.yaml and apply their top-level settings, a ptah.yaml `url` among
	// them, so a command whose flags named no database could run against one:
	// the decision made here that no project applies would be overwritten by
	// the target's own discovery. A verb that consumes project configuration natively gets the
	// merged snapshot below; every other verb, and every run that selects no
	// project, gets an empty one.
	resolved.context = dbcli.WithProjectConfig(resolved.context, projectconfig.Config{})

	compatibilityPolicy := atlasCompatibilityPolicy(cmd)
	if verb.eachInstance {
		return resolveAtlasVerbInstances(resolved, verb, project.flags, compatibilityPolicy, cleanup)
	}
	var selected selectedAtlasProject
	if project.flags.readsProject() {
		selected, err = loadAtlasAdapterProjectConfig(
			resolved.context,
			verb,
			project.flags,
			compatibilityPolicy,
			cmd.CommandPath(),
		)
		if err != nil {
			return atlasVerbArgs{}, err
		}
	}
	if !selected.loaded {
		if verb.nativeProjectConfig {
			resolved.context = dbcli.WithProjectConfig(resolved.context, projectconfig.Config{})
		}
		// With no project the verb's applier still runs: schema test forwards
		// --var to the HCL schema file it loads, which needs no project file.
		if verb.projectConfig == nil {
			return resolved, nil
		}
		resolved.args, resolved.nativeArgs, err = verb.projectConfig(
			verb.flags,
			resolved.args,
			atlasProject{},
			project.flags,
		)
		if err != nil {
			return atlasVerbArgs{}, err
		}
		return resolved, nil
	}
	loadedProject, targetCfg := selected.project, selected.targetConfig
	cleanup.Add(loadedProject.Close)
	if err := compatibilityPolicy.ValidateProjectConfig(loadedProject.Config); err != nil {
		return atlasVerbArgs{}, err
	}
	if err := loadedProject.resolveMigrationDirForArgs(verb, resolved.args); err != nil {
		return atlasVerbArgs{}, err
	}
	resolved.project = loadedProject
	resolved.projectLoaded = true
	if verb.projectContext != nil {
		resolved.context = verb.projectContext(resolved.context, verb.flags, resolved.args, loadedProject.Config)
	}
	applyProjectConfig := verb.projectConfig
	if applyProjectConfig == nil {
		applyProjectConfig = applyAtlasProjectConfigToArgs
	}
	resolved.args, resolved.nativeArgs, err = applyProjectConfig(
		verb.flags,
		resolved.args,
		loadedProject,
		project.flags,
	)
	if err != nil {
		return atlasVerbArgs{}, err
	}
	resolved.context = withAtlasProjectMigrationRoot(resolved.context, group, loadedProject)
	if verb.nativeProjectConfig {
		resolved.context = dbcli.WithProjectConfig(resolved.context, targetCfg)
	}
	return resolved, nil
}

func withAtlasProjectMigrationRoot(
	ctx context.Context,
	group string,
	project atlasProject,
) context.Context {
	if group != "migrate" || !project.migrationDirResolved {
		return ctx
	}
	if project.migrationFS != nil {
		return migrationsource.WithVirtual(
			ctx,
			project.migrationDir.Path,
			project.migrationFS,
			project.migrationDisplay,
		)
	}
	localOptions := project.localOptions(project.migrationDir)
	if localOptions.Root != nil {
		return migrationsource.WithRootedLocal(ctx, project.migrationDir.Path, localOptions.Root)
	}
	return migrationsource.WithLocalRoot(ctx, project.migrationDir.Path, localOptions.AllowedRoot)
}

// selectedAtlasProject is the outcome of resolving one adapter invocation's
// project file. loaded is false when the invocation selected no project file,
// which is a normal outcome and never an error.
type selectedAtlasProject struct {
	project      atlasProject
	targetConfig projectconfig.Config
	loaded       bool
}

// verbPath is the command path the diagnostics name, so a refusal that must
// say WHICH command cannot run -- a for_each env expanding to several
// environments, for one -- names it on every branch. Passing "" here left the
// table-driven forwarded commands with the generic wording while the bespoke
// ones were specific (stokaro/ptah#1696).
func loadAtlasAdapterProjectConfig(
	ctx context.Context,
	verb atlasVerb,
	flags atlasProjectFlagValues,
	policy atlascompatpolicy.Policy,
	verbPath string,
) (selectedAtlasProject, error) {
	if !verb.nativeProjectConfig {
		project, loaded, err := openAtlasProjectWithPolicy(ctx, flags, policy, verbPath)
		return selectedAtlasProject{project: project, loaded: loaded}, err
	}
	return openMergedProjectConfigWithPolicy(ctx, flags, policy, verbPath)
}

func rejectNativeOnlyAtlasFlags(group string, verb atlasVerb, args []string) error {
	for _, arg := range args {
		flagName, found := atlasLongFlagName(arg)
		if !found || !slices.Contains(verb.nativeOnlyFlags, flagName) {
			continue
		}
		if verb.nativeOnlyInvocation != nil {
			return fmt.Errorf("atlas %s %s does not accept native Ptah flag --%s; run ptah %s %s",
				group, verb.use, flagName, verb.native, verb.nativeOnlyInvocation(flagName))
		}
		return fmt.Errorf("atlas %s %s does not accept native Ptah flag --%s", group, verb.use, flagName)
	}
	return nil
}

// mapAtlasPositionalArgs splits declared positional values out of the
// Atlas-form args and returns them separately as native flag pairs. The native
// pairs are appended after atlasargs.Map has run, so a positional's native
// flag name is never re-mapped when it collides with an Atlas flag name of the
// same verb (for example the native test-case --dir versus the Atlas
// migration-directory --dir).
// atlasPositionalRefusal is a refusal of the positional arguments that an
// [atlasPositionalArg.mapAll] returned. An unknown flag is reported in its
// place, see [atlasUnknownFlag].
type atlasPositionalRefusal struct {
	err error
}

func (r *atlasPositionalRefusal) Error() string { return r.err.Error() }

func (r *atlasPositionalRefusal) Unwrap() error { return r.err }

// atlasUnknownFlag returns pflag's refusal of the first flag in args that
// neither cmd nor the native command verb forwards to declares, and nil when
// every flag is declared. The value after an unknown flag reads as a
// positional argument, so a positional refusal waits for this answer: cobra
// names the unknown flag before it checks the arguments, and `--lock-nam
// probe` is refused as the flag it misspells rather than as an amount of
// "probe". The flags are read and never written; see [cmdflags.ParseOnly].
func atlasUnknownFlag(cmd *cobra.Command, verb atlasVerb, args []string) error {
	sets := []*pflag.FlagSet{cmd.LocalFlags(), cmd.InheritedFlags()}
	if verb.factory != nil {
		sets = append(sets, verb.factory().LocalFlags())
	}
	err := cmdflags.ParseOnly(sets...).Parse(args)
	if _, unknown := errors.AsType[*pflag.NotExistError](err); unknown {
		return err
	}
	return nil
}

func mapAtlasPositionalArgs(group string, verb atlasVerb, args []string) (remaining, nativeTail []string, err error) {
	if len(verb.positionals) == 0 {
		return args, nil, nil
	}
	if len(verb.positionals) != 1 {
		return nil, nil, fmt.Errorf("atlas %s %s declares unsupported positional mapping", group, verb.use)
	}
	withoutPositionals, positionals := splitAtlasPositionals(atlasPositionalValueFlags(verb), args)
	positional := verb.positionals[0]
	if positional.mapAll != nil {
		tail, err := positional.mapAll(positionals)
		if err != nil {
			return withoutPositionals, nil, &atlasPositionalRefusal{err: err}
		}
		return withoutPositionals, tail, nil
	}
	switch len(positionals) {
	case 0:
		if verb.positionalOptional {
			return withoutPositionals, nil, nil
		}
		return nil, nil, fmt.Errorf("atlas %s %s requires %s argument", group, verb.use, positional.name)
	case 1:
		value, err := mapAtlasPositionalValue(group, verb, positional, positionals[0])
		if err != nil {
			return nil, nil, err
		}
		return withoutPositionals, []string{"--" + positional.nativeName, value}, nil
	default:
		if positional.repeatable {
			tail, err := mapRepeatedAtlasPositionals(group, verb, positional, positionals)
			if err != nil {
				return nil, nil, err
			}
			return withoutPositionals, tail, nil
		}
		return nil, nil, fmt.Errorf("atlas %s %s accepts one %s argument, got %q", group, verb.use, positional.name, positionals)
	}
}

// mapRepeatedAtlasPositionals turns every value of a repeatable positional into
// its own native flag pair, in the order they were written. Order is preserved
// rather than sorted because it is what the caller asked for and what decides
// the order the values are acted on.
func mapRepeatedAtlasPositionals(
	group string,
	verb atlasVerb,
	positional atlasPositionalArg,
	positionals []string,
) ([]string, error) {
	tail := make([]string, 0, 2*len(positionals))
	for _, raw := range positionals {
		value, err := mapAtlasPositionalValue(group, verb, positional, raw)
		if err != nil {
			return nil, err
		}
		tail = append(tail, "--"+positional.nativeName, value)
	}
	return tail, nil
}

func mapAtlasPositionalValue(group string, verb atlasVerb, positional atlasPositionalArg, value string) (string, error) {
	if positional.mapValue == nil {
		return value, nil
	}
	mapped, err := positional.mapValue(value)
	if err != nil {
		return "", fmt.Errorf("atlas %s %s %s argument: %w", group, verb.use, positional.name, err)
	}
	return mapped, nil
}

func splitAtlasPositionals(valueFlags map[string]struct{}, args []string) (
	withoutPositionals,
	positionals []string,
) {
	withoutPositionals = make([]string, 0, len(args))
	positionals = make([]string, 0, 1)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positionals = append(positionals, args[i+1:]...)
			break
		}
		name, inlineValue, ok := atlasFlagName(valueFlags, arg)
		if ok {
			withoutPositionals = append(withoutPositionals, arg)
			if !inlineValue {
				if _, found := valueFlags[name]; found && i+1 < len(args) {
					i++
					withoutPositionals = append(withoutPositionals, args[i])
				}
			}
			continue
		}
		positionals = append(positionals, arg)
	}
	return withoutPositionals, positionals
}

// atlasPositionalValueFlags names the flags whose next argument is their value
// when a verb's positionals are split out: the verb's own value flags, and the
// value flags of the native command it forwards to, which reach that command
// although the verb does not register them. Without the second set, the value
// of a flag only the target declares reads as a positional, and the flag takes
// the next argument the verb forwards. A flag the verb registers keeps the
// kind the verb gives it, and a target flag that takes no value when it is
// written alone, such as a boolean, takes none here.
func atlasPositionalValueFlags(verb atlasVerb) map[string]struct{} {
	names := atlasValueFlagNames(verb.flags)
	if verb.factory == nil {
		return names
	}
	registered := make(map[string]bool, 2*len(verb.flags))
	for _, flag := range verb.flags {
		registered[flag.Name] = true
		registered[flag.Shorthand] = true
	}
	verb.factory().LocalFlags().VisitAll(func(flag *pflag.Flag) {
		if flag.NoOptDefVal != "" {
			return
		}
		for _, name := range []string{flag.Name, flag.Shorthand} {
			if name != "" && !registered[name] {
				names[name] = struct{}{}
			}
		}
	})
	return names
}

func atlasValueFlagNames(flags []atlasargs.Flag) map[string]struct{} {
	names := make(map[string]struct{})
	for _, flag := range flags {
		if flag.Kind == atlasargs.BoolFlag {
			continue
		}
		names[flag.Name] = struct{}{}
		if flag.Shorthand != "" {
			names[flag.Shorthand] = struct{}{}
		}
	}
	return names
}

func atlasLongFlagName(arg string) (string, bool) {
	if !strings.HasPrefix(arg, "--") || len(arg) <= len("--") {
		return "", false
	}
	body := strings.TrimPrefix(arg, "--")
	before, _, _ := strings.Cut(body, "=")
	return before, true
}

// atlasFlagName reads arg with [atlasargs.ParseArg], with valueFlags naming
// the flags that take a value, and returns the name it spells, the long name
// or the shorthand letter, and whether the argument carries the value.
func atlasFlagName(valueFlags map[string]struct{}, arg string) (name string, inlineValue, ok bool) {
	parsed, ok := atlasargs.ParseArg(arg, func(shorthand string) bool {
		_, found := valueFlags[shorthand]
		return found
	})
	return parsed.Name, parsed.HasValue, ok
}

// quietingLogLevelArgs returns the native --log-level argument that keeps a
// forwarded verb's own narration off this surface, or nothing when lowering the
// threshold would delete the command's output instead.
//
// The distinction is the log format, and it is not cosmetic. In text mode the
// report is written straight to the command's writer and no threshold reaches
// it, so lowering the level removes exactly what this surface does not want:
// the migrator's lifecycle records and the dialect writers' "[DRY RUN] Would
// ..." narration.
//
// Under a machine-readable format the emitter turns that same report into
// Info-level records, so the threshold and the output become one knob.
// Measured on a one-migration rollback: 2687 bytes across 15 records became 0,
// exit 0, with the rollback still performed. Silence on a destructive command
// is a worse defect than the narration this was fixing.
//
// The format is read from the raw arguments rather than from cobra, because
// this surface registers neither logging flag -- they are forwarded verbatim to
// the native command, so a flag lookup here finds nothing and reports the
// default for every invocation.
//
// The result is PREPENDED, so an explicit `--log-level` from the user still
// wins: pflag keeps the last value. The environment ranks below every flag, so
// a level PTAH_LOG_LEVEL names would lose to the argument; there is none then,
// and the native command reads the variable itself.
//
// warn rather than error: it reproduces the #968 threshold exactly, so a
// Warn-level diagnostic that exists on no other channel -- a migration lock
// that would not release, a skipped out-of-order migration -- still arrives.
func quietingLogLevelArgs(verb atlasVerb, args []string) []string {
	if !verb.quietNarration {
		return nil
	}
	if cliobs.EnvironmentLogLevelSet() || !logFormatWritesReportDirectly(args) {
		return nil
	}
	return []string{"--log-level", "warn"}
}

// logFormatWritesReportDirectly reports whether the selected log format sends a
// command's report to its writer rather than through the logger.
func logFormatWritesReportDirectly(args []string) bool {
	format := strings.TrimSpace(os.Getenv("PTAH_LOG_FORMAT"))
	for index, arg := range args {
		switch {
		case arg == "--log-format" && index+1 < len(args):
			format = args[index+1]
		case strings.HasPrefix(arg, "--log-format="):
			format = strings.TrimPrefix(arg, "--log-format=")
		}
	}
	format = strings.ToLower(strings.TrimSpace(format))
	return format == "" || format == "text"
}

// atlasEnvAwareSourceFlags binds the selected project environment into the
// desired-state source flag of `schema test` and `schema validate`.
//
// The flag list is built at registration, where no environment exists yet, so
// the mapper it carries could only ever refuse `env://`. Rewriting the entry
// here — the pattern atlasMigrateSourceFlags already uses for --dir — hands the
// mapper the environment the run actually selected, which is what --to and
// --from have had all along (stokaro/ptah#1761).
//
// `schema validate` forwards to a native command that reads the
// environment from flags this surface does not forward, so without the binding
// an `env://` value reached it unexpanded, and its refusal asked for the
// --env the run had passed.
//
// Other verbs are returned untouched, and so is a run that selected no
// environment: with nothing selected there is no attribute to read, and the
// mapper's own refusal still names the scheme and the attribute. A file
// --config names without --env is loaded with no environment in it, so it is
// such a run too, as it is for --to.
func atlasEnvAwareSourceFlags(
	group string, verb atlasVerb, project *atlasVerbArgs,
) ([]atlasargs.Flag, error) {
	sourceFlag, mapper := "", atlasSchemaTestSourceValueWithEnv
	switch verb.use {
	case "test":
		sourceFlag = "url"
	case "validate", "lint":
		sourceFlag, mapper = "schema-file", atlasSchemaValidateSourceValueWithEnv
	}
	if group != "schema" || sourceFlag == "" || !project.projectLoaded || project.projectFlags.envName == "" {
		return verb.flags, nil
	}
	baseDir, err := atlasProjectConfigBaseDir(project.projectFlags)
	if err != nil {
		return nil, err
	}
	projectEnv := atlassource.ProjectEnv{
		Loaded:   true,
		Config:   project.project.Config,
		BaseDir:  baseDir,
		Programs: execpolicy.From(project.context),
	}
	if verb.use == "test" {
		project.context = schema.WithTestProjectEnv(project.context, projectEnv)
	}
	out := slices.Clone(verb.flags)
	for i := range out {
		if out[i].Name != sourceFlag {
			continue
		}
		out[i].MapValue = mapper(projectEnv)
	}
	return out, nil
}

// atlasSchemaValidateSourceValueWithEnv maps one --schema-file value of
// `schema validate`, expanding an `env://` reference through the selected
// environment into the schema file it names. Any other value is mapped as
// [atlasSchemaFileValue] maps it. An environment naming several sources, or a
// source that is no local schema file, is refused: each value forwards to one
// native --schema-file, which reads a file.
func atlasSchemaValidateSourceValueWithEnv(
	projectEnv atlassource.ProjectEnv,
) func(string) (string, error) {
	return func(value string) (string, error) {
		trimmed := strings.TrimSpace(value)
		if !strings.HasPrefix(strings.ToLower(trimmed), "env://") {
			return atlasSchemaFileValue(value)
		}
		set, err := atlassource.ClassifySet("--schema-file", []string{trimmed}, projectEnv, nil)
		if err != nil {
			return "", err
		}
		if len(set.Sources) != 1 || set.Sources[0].Kind != atlassource.KindLocalFile {
			return "", fmt.Errorf("%q names %d desired-state sources of kind %s, and this flag forwards one schema file; "+
				"name the schema file itself, or repeat --schema-file once for each", value, len(set.Sources), set.Kind)
		}
		return atlasargs.LocalDirValue(set.Sources[0].Raw)
	}
}

// atlasSchemaFileValue maps one --schema-file value of `schema validate` to
// the path the native --schema-file reads: a file:// URL to its local path, as
// --to and --dir read one, and a bare path as given. Without it the native
// command reads the URL as a relative path and reports that `file:/x.sql`
// does not exist.
func atlasSchemaFileValue(value string) (string, error) {
	if trimmed := strings.TrimSpace(value); fileurl.Is(trimmed) {
		return atlasargs.LocalDirValue(trimmed)
	}
	return value, nil
}

// atlasSchemaTestSourceValueWithEnv maps one desired-state source URL for
// `schema test`, expanding an `env://` reference through the selected
// environment first.
//
// An environment naming several sources is refused rather than silently
// reduced to the first. This is where the verb parts company with --to, which
// merges them: -u forwards to a single native --root-dir, so there is nowhere
// for the second source to go, and picking one would test a schema the
// environment does not describe.
func atlasSchemaTestSourceValueWithEnv(
	projectEnv atlassource.ProjectEnv,
) func(string) (string, error) {
	return func(value string) (string, error) {
		trimmed := strings.TrimSpace(value)
		if !strings.HasPrefix(strings.ToLower(trimmed), "env://") {
			return atlasSchemaTestSourceValue(value)
		}
		set, err := atlassource.ClassifySet("-u", []string{trimmed}, projectEnv, nil)
		if err != nil {
			return "", err
		}
		if len(set.Sources) != 1 {
			return "", fmt.Errorf(
				"%q names %d desired-state sources, and this flag forwards one:"+
					" the verb reads a single --root-dir. Name the source itself,"+
					" or point the env at one source",
				value,
				len(set.Sources),
			)
		}
		// Raw, not Path: expandEnv already resolved the value against the
		// project's base directory, and the existing mapper is what decides
		// which kinds this verb reads.
		switch set.Kind {
		case atlassource.KindExternalSchema, atlassource.KindCompositeSchema, atlassource.KindRemoteSchema:
			return trimmed, nil
		}
		return atlasSchemaTestSourceValue(set.Sources[0].Raw)
	}
}

// atlasSchemaValidateNativeCommand reads a SQL schema file in the engine's own
// type names, as every verb of this surface does: `flag boolean` is refused on
// SQL Server, which has no such type.
func atlasSchemaValidateNativeCommand() *cobra.Command {
	return schema.NewSchemaValidateCommandWith(schema.ValidateCommandConfig{SQLTypeNames: sqlschema.EngineTypeNames})
}

// atlasSchemaFileFlag is the --schema-file flag of `schema validate`, whose
// values are mapped by [atlasSchemaFileValue].
func atlasSchemaFileFlag() atlasargs.Flag {
	flag := atlasargs.NativeStringArray("schema-file", "", "YAML, HCL, or SQL desired-schema file (repeatable)", "schema-file")
	flag.MapValue = atlasSchemaFileValue
	return flag
}

// atlasSchemaValidateVerb resolves the desired files and target dialect
// without opening the dev database. CE exposes no validation command.
func atlasSchemaValidateVerb() atlasVerb {
	url := atlasargs.NativeStringArray("url", "u", "Desired schema URL (repeatable)", "schema-file")
	// PTAH_URL supplies a database connection. Validation reads local
	// files, which already have an environment binding on --schema-file.
	url.EnvDisabled = true
	url.MapValue = atlasSchemaFileValue
	dev := atlasargs.NativeString("dev-url", "", "Dev URL whose dialect validates the schema", "dialect")
	dev.MapValue = atlasurl.DialectFromURL
	return atlasVerb{
		use:           "validate",
		displayUse:    "validate [flags]",
		short:         "Report structural problems in a desired schema without a database",
		native:        "schema validate",
		factory:       atlasSchemaValidateNativeCommand,
		projectConfig: applyAtlasSchemaValidateProjectConfig,
		flags: []atlasargs.Flag{url, dev,
			atlasargs.NativeStringArray("dialect", "", "Target dialect to validate against (repeatable)", "dialect"),
			atlasargs.NativeStringArray("root-dir", "", "Root directory to scan for Go entities (repeatable)", "root-dir"),
			atlasSchemaFileFlag(),
			atlasargs.NativeString("server-version", "", "Server version whose capability preset one target is validated against", "server-version"),
		},
	}
}
