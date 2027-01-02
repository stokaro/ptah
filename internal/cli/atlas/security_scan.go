package atlas

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/cli/dbvulnerabilities"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/envbool"
	"ptah.run/internal/vulnerability"
)

// atlasSecurityScanEnvVar routes `ptah-compat security scan` to the native
// vulnerability scan, `ptah db vulnerabilities`. Unset, every spelling of
// `security` answers as the unknown command the community binary reports.
//
// It is a variable rather than a flag because the compatibility surface
// registers no flag the community binary does not have.
const atlasSecurityScanEnvVar = "PTAH_ATLAS_SECURITY_SCAN"

// atlasSecurityScan is the declaration of the variable. See
// [ptah.run/internal/envbool].
//
// It is [ptah.run/internal/envbool.Gated]: the pinned community binary
// registers no security command and refuses `security`, `security scan` and
// their help flags as an unknown command, so strict compatibility refuses an
// enabled value rather than run a scan the oracle has no command for.
var atlasSecurityScan = envbool.New(atlasSecurityScanEnvVar, false, envbool.Gated)

// atlasSecurityJSONFormat is the one --format value `security scan` reads, with
// its whitespace removed: the template that renders the report as JSON on
// every Atlas verb that takes one.
const atlasSecurityJSONFormat = "{{json.}}"

// newAtlasSecurityCommand returns the `security` group, registered outside the
// strict profile only, as `script` is. It is hidden, and until
// PTAH_ATLAS_SECURITY_SCAN is enabled every spelling of it answers as the tree
// without it does: running it is the community binary's unknown-command error,
// and asking for its help prints the root's help.
//
// The decision is taken when the command runs, not when the tree is built, so
// the tree and the command reference generated from it do not depend on the
// environment of whoever built them. The group and its verb both read their
// own flags, which is what lets a help flag reach the decision: a help flag
// cobra parses is answered with help at exit 0 before any run function, and
// the community binary refuses `security --help` at exit 1. The help command
// and shell completion run no function of the group, so [gateAtlasRequests]
// decides for them.
func newAtlasSecurityCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:                "security [command]",
		Short:              "Security checks of connected databases",
		Hidden:             true,
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireAtlasSecurityScan(cmd); err != nil {
				return err
			}
			return runAtlasGroupHelp(cmd, args)
		},
	}
	// Like the schema and migrate groups, an extra word asks for the group's
	// help.
	cmdutil.ConfigureCommandArgs(cmd, nil)
	registerAtlasProjectFlags(cmd.PersistentFlags(), &atlasProjectFlagValues{})
	scan := newAtlasAdapterCommand("security", atlasSecurityScanVerb())
	scan.Long = atlasSecurityScanLong
	// The scan connects, so it has a provider session as the verbs of the
	// other groups do ([installAtlasProviderSession]). It is installed below
	// the gate: with the variable off, the answer is the unknown command,
	// whatever PTAH_PROVIDER_CONFIG holds.
	installProviderSession(scan)
	run := scan.RunE
	scan.RunE = func(cmd *cobra.Command, args []string) error {
		if err := requireAtlasSecurityScan(cmd); err != nil {
			return err
		}
		return run(cmd, args)
	}
	cmd.AddCommand(scan)
	return cmd
}

// requireAtlasSecurityScan resolves PTAH_ATLAS_SECURITY_SCAN for a run of the
// group or its verb. A malformed value is refused on every such run; an unset
// or false one is the unknown-command error the root gives a word it does not
// register, so the default surface answers exactly as the community binary.
func requireAtlasSecurityScan(cmd *cobra.Command) error {
	enabled, err := atlasSecurityScan.Resolve()
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	if !enabled {
		return unknownAtlasRootCommand(cmd.Root(), "security")
	}
	return nil
}

// gateAtlasSecurityHelp makes the help of the security group and its verb the
// root's help while PTAH_ATLAS_SECURITY_SCAN is not enabled, which is what
// `help security` prints in a tree without the group. A help function cannot
// fail the run, so the help command refuses a malformed value before it gets
// here ([gateAtlasRequests]), and here a malformed value counts as not
// enabled.
//
// It wraps the help function the usage tree installed, so it runs after
// installAtlasUsageTree.
func gateAtlasSecurityHelp(cmd *cobra.Command) {
	help := cmd.HelpFunc()
	cmd.SetHelpFunc(func(cmd *cobra.Command, args []string) {
		if enabled, err := atlasSecurityScan.Resolve(); err != nil || !enabled {
			// The help command initializes the help flag of the command it
			// found, which is this one; the root's help lists the root's.
			root := cmd.Root()
			root.InitDefaultHelpFlag()
			root.HelpFunc()(root, args)
			return
		}
		help(cmd, args)
	})
	for _, child := range cmd.Commands() {
		gateAtlasSecurityHelp(child)
	}
}

// atlasCommandWithin reports whether the command args name under root is
// within, or is, group.
func atlasCommandWithin(root *cobra.Command, args []string, group *cobra.Command) bool {
	target, _, err := root.Find(args)
	for ; err == nil && target != nil; target = target.Parent() {
		if target == group {
			return true
		}
	}
	return false
}

// atlasSecurityScanLong is the help text of `security scan`. It names the
// native variables because they are the only way this surface takes the scan's
// other options.
const atlasSecurityScanLong = `Forwards to ` + "`ptah db vulnerabilities`" + `.

The command matches the version of each database server -u/--url names
against reviewed vendor advisories and reports what affects it. --format
'{{ json . }}' prints the report as JSON; without it the report is a table.

--min-severity and --fail-on take the Atlas levels NORMAL, ELEVATED, HIGH and
CRITICAL, which read as the CVSS ratings low, medium, high and critical.
Without --fail-on, findings are reported and do not fail the run. A database
that could not be scanned always does. The security block of atlas.hcl gives
the same settings, a flag replaces its level, and --ignore adds to its list.

The scan's other options are the native command's environment variables:
PTAH_ADVISORIES, PTAH_ADVISORY_SOURCE, PTAH_SUPPRESSIONS and PTAH_DEPLOYMENT.
PTAH_FAIL_ON, PTAH_FAIL_SEVERITY and PTAH_MIN_SEVERITY keep the values of the
native flags, and apply where neither a flag of this command nor atlas.hcl
gives a level. PTAH_FAIL_SEVERITY without PTAH_FAIL_ON fails the run on the
findings that reach it.`

// atlasSecurityScanVerb forwards `ptah-compat security scan` to the native
// `ptah db vulnerabilities`. -u/--url names a database and repeats, and an
// atlas.hcl environment's url fills it under --env. The report is the native
// table, or the native JSON document under --format '{{ json . }}'.
// --min-severity, --fail-on and --ignore are the Atlas flags of those names, and
// an atlas.hcl `security` block gives the same settings ([atlasScanPolicyArgs]).
// Every other scan option is a native flag this surface does not register: it
// reaches the scan through the native command's own PTAH_* variable, such as
// PTAH_ADVISORIES.
func atlasSecurityScanVerb() atlasVerb {
	url := atlasargs.NativeStringArray("url", "u", "URL of a database to scan; repeat it to scan several", "db-url")
	url.MapValue = atlasSecurityScanURL
	format := atlasargs.NativeString("format", "", "Go template to use to format the output", "format")
	format.MapValue = atlasSecurityScanFormat
	// The native flags named --min-severity and --fail-on own PTAH_MIN_SEVERITY
	// and PTAH_FAIL_ON, whose values are CVSS ratings and failure policies. Read
	// here as well, one variable would take two sets of values.
	minSeverity := atlasargs.ExplicitNativeString("min-severity", "",
		"Leave out findings below this level: "+atlasSeverityLevelList, "min-severity")
	minSeverity.MapValue = atlasSeverity
	// The native --fail-on takes a policy, not a level, so this flag forwards
	// to the severity that policy reads, and atlasScanPolicyArgs selects the
	// policy.
	failOn := atlasargs.ExplicitNativeString("fail-on", "",
		"Fail on a finding at or above this level: "+atlasSeverityLevelList+" (default: findings do not fail the run)", "fail-severity")
	failOn.MapValue = atlasSeverity
	ignore := atlasargs.NativeStringArray("ignore", "", "Advisory ID to accept; repeat it or separate IDs with commas", "ignore")
	ignore.ForwardEach = true
	return atlasVerb{
		use:        "scan",
		displayUse: "scan [flags]",
		short:      "Report known server vulnerabilities of connected databases",
		native:     "db vulnerabilities",
		factory:    dbvulnerabilities.NewCommand,
		// Every invocation needs a database, and the native refusal names a
		// flag this surface refuses; projectConfig runs on every invocation,
		// with or without a project file.
		projectConfig:    applyAtlasSecurityScanProject,
		finishNativeArgs: splitAtlasIgnoredAdvisories,
		nativeOnlyFlags: []string{
			"advisories",
			"advisory-source",
			"db-url",
			"deployment",
			"fail-severity",
			"provider-config",
			"provider-engine",
			"provider-exchanges",
			"suppressions",
		},
		flags: []atlasargs.Flag{url, format, minSeverity, failOn, atlasAdapterOnlyFlag(ignore)},
	}
}

// applyAtlasSecurityScanProject applies the selected atlas.hcl environment as
// every verb does, then refuses a scan that names no database: no -u/--url, no
// environment url, and neither PTAH_URL nor the native PTAH_DB_URL, both of
// which atlasFlagValueSet reads. The environment's url outranks PTAH_DB_URL,
// which names the database only where nothing of this surface does: left to
// stand in for the flag, it scanned another database than the env's
// (stokaro/ptah#8412).
//
// A native flag is refused first, as the mapper refuses it after this step:
// `--db-url x` names a database, just not in a spelling this surface reads,
// and the refusal that says so is the one to give.
func applyAtlasSecurityScanProject(
	flags []atlasargs.Flag,
	args []string,
	project atlasProject,
	projectFlags atlasProjectFlagValues,
) (mappedArgs, nativeArgs []string, err error) {
	// A separator with nothing behind it separates nothing, and left in place
	// it would turn what is added below into positional arguments.
	if last := len(args) - 1; last >= 0 && args[last] == "--" {
		args = args[:last]
	}
	// The env's url is added as it is on every verb, without asking the native
	// variable first.
	adapterOnly := slices.Clone(flags)
	for i := range adapterOnly {
		adapterOnly[i] = atlasAdapterOnlyFlag(adapterOnly[i])
	}
	mappedArgs, nativeArgs, err = applyAtlasProjectConfigToArgs(adapterOnly, args, project, projectFlags)
	if err != nil {
		return nil, nil, err
	}
	if err := rejectNativeOnlyAtlasFlags("security", atlasSecurityScanVerb(), mappedArgs); err != nil {
		return nil, nil, err
	}
	if !atlasFlagValueSet(flags, mappedArgs, "url") {
		return nil, nil, errors.New(`required flag(s) "url" not set`)
	}
	// The native command refuses a positional argument and names every one of
	// them, so nothing is added behind a separator that has some.
	if slices.Contains(mappedArgs, "--") {
		return mappedArgs, nativeArgs, nil
	}
	policy, err := atlasScanPolicyArgs(flags, mappedArgs, project.SecurityScan)
	if err != nil {
		return nil, nil, err
	}
	return mappedArgs, append(nativeArgs, policy...), nil
}

// atlasSeverityLevels are the levels Atlas grades a finding with, lowest first,
// each with the CVSS rating it reads as. Ptah's advisories carry a CVSS score
// and no Atlas level, so the two scales meet at their four steps.
var atlasSeverityLevels = []struct {
	level  string
	rating vulnerability.Severity
}{
	{level: "NORMAL", rating: vulnerability.SeverityLow},
	{level: "ELEVATED", rating: vulnerability.SeverityMedium},
	{level: "HIGH", rating: vulnerability.SeverityHigh},
	{level: "CRITICAL", rating: vulnerability.SeverityCritical},
}

// atlasSeverityLevelList names the levels in help and refusals.
const atlasSeverityLevelList = "NORMAL, ELEVATED, HIGH or CRITICAL"

// atlasSeverityRating reads one level.
func atlasSeverityRating(level string) (vulnerability.Severity, error) {
	for _, known := range atlasSeverityLevels {
		if level == known.level {
			return known.rating, nil
		}
	}
	return vulnerability.SeverityNone, fmt.Errorf("unknown severity level %q: expected %s", level, atlasSeverityLevelList)
}

// atlasSeverity maps a level onto the name the native flags give its rating.
func atlasSeverity(level string) (string, error) {
	rating, err := atlasSeverityRating(level)
	if err != nil {
		return "", err
	}
	return rating.String(), nil
}

// atlasScanPolicyArgs returns the native arguments that the flags in args and
// the atlas.hcl `security` block leave to add: the failure policy, and the
// settings only the block gives. The arguments go after the mapped ones, so a
// severity here replaces the one a flag mapped to.
//
// A flag replaces the level the block sets for every check. The level of the
// block's `cve` check still applies where it is the higher one, as it does
// without the flag. --ignore adds to the block's list.
func atlasScanPolicyArgs(flags []atlasargs.Flag, args []string, block *projectconfig.SecurityScan) ([]string, error) {
	if block == nil {
		block = new(projectconfig.SecurityScan)
	}
	native := make([]string, 0, len(block.Ignore)+2)
	floor, err := atlasBlockRating(block, "min_severity", block.MinSeverity)
	if err != nil {
		return nil, err
	}
	checkFloor, err := atlasBlockRating(block, "cve.min_severity", block.CVEMinSeverity)
	if err != nil {
		return nil, err
	}
	if level, typed := atlasargs.LastValue(flags, args, "min-severity"); typed {
		// A level that does not read is left to the mapper, which refuses it
		// and names the flag.
		if floor, err = atlasSeverityRating(level); err != nil {
			floor = vulnerability.SeverityNone
		}
	}
	if floor = max(floor, checkFloor); floor > vulnerability.SeverityNone {
		native = append(native, "--min-severity="+floor.String())
	}

	threshold, err := atlasBlockRating(block, "fail_on", block.FailOn)
	if err != nil {
		return nil, err
	}
	switch {
	case atlasargs.FlagPresent(flags, args, "fail-on"):
		native = append(native, "--fail-on="+string(vulnerability.FailOnFindings))
	case threshold > vulnerability.SeverityNone:
		native = append(native, "--fail-on="+string(vulnerability.FailOnFindings), "--fail-severity="+threshold.String())
	case nonEmptyEnvironmentVariable(cmdflags.EnvName("PTAH", "fail-on")):
		// The native command reads the variable.
	case nonEmptyEnvironmentVariable(cmdflags.EnvName("PTAH", "fail-severity")):
		// A threshold without a policy asks to fail on the findings that reach
		// it. The policy of a run without a level would switch it off.
		native = append(native, "--fail-on="+string(vulnerability.FailOnFindings))
	default:
		native = append(native, "--fail-on="+string(vulnerability.FailOnNone))
	}

	for _, id := range block.Ignore {
		native = append(native, "--ignore="+id)
	}
	return native, nil
}

// atlasBlockRating reads the level a `security` block sets under name, and
// answers [vulnerability.SeverityNone] for one it does not set.
func atlasBlockRating(block *projectconfig.SecurityScan, name, level string) (vulnerability.Severity, error) {
	if level == "" {
		return vulnerability.SeverityNone, nil
	}
	rating, err := atlasSeverityRating(level)
	if err != nil {
		return vulnerability.SeverityNone, fmt.Errorf("%s: %s: %w", block.Origin(), name, err)
	}
	return rating, nil
}

// splitAtlasIgnoredAdvisories splits each --ignore value at its commas, as the
// Atlas flag reads one, and keeps one argument for each ID. The native flag
// takes one ID per occurrence and refuses a repeated one, and here the command
// line and atlas.hcl may both name an ID.
func splitAtlasIgnoredAdvisories(native []string) ([]string, error) {
	const prefix = "--ignore="
	out := make([]string, 0, len(native))
	for _, arg := range native {
		value, found := strings.CutPrefix(arg, prefix)
		if !found {
			out = append(out, arg)
			continue
		}
		for id := range strings.SplitSeq(value, ",") {
			if one := prefix + strings.TrimSpace(id); !slices.Contains(out, one) {
				out = append(out, one)
			}
		}
	}
	return out, nil
}

// atlasSecurityScanURL refuses an empty -u/--url value. Refused here, the
// error names the flag as the caller wrote it; forwarded, the native command
// would name --db-url, which this surface does not accept.
func atlasSecurityScanURL(value string) (string, error) {
	if value == "" {
		return "", errors.New("a database URL must not be empty")
	}
	return value, nil
}

// atlasSecurityScanFormat maps the Atlas --format template onto the native
// --format. The report has no Atlas shape to render a template against, so the
// JSON template is the one value it reads, spaced any way, and anything else is
// refused rather than printed as the table.
func atlasSecurityScanFormat(value string) (string, error) {
	if strings.Join(strings.Fields(value), "") == atlasSecurityJSONFormat {
		return "json", nil
	}
	return "", fmt.Errorf("security scan reads --format only as '{{ json . }}', got %q; omit it for the table report", value)
}
