package schema

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/providerselect"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/sourceerr"
	"ptah.run/internal/sqlschema"
)

const (
	validateRootDirFlag    = "root-dir"
	validateSchemaFileFlag = "schema-file"
	validateDialectFlag    = "dialect"
	validateNoSkippedFlag  = "no-skipped"
)

type schemaValidateOptions struct {
	rootDirs      []string
	schemaFiles   []string
	dialects      []string
	serverVersion string
	plainHTTP     bool
	noSkipped     bool
	configPath    string
	envName       string
	sqlTypeNames  sqlschema.TypeNames
}

// ValidateCommandConfig is what a command tree decides about `schema validate`
// that no flag says.
type ValidateCommandConfig struct {
	// SQLTypeNames is what the column types of a SQL schema file mean on an
	// engine whose renderer maps portable type names. The native command
	// leaves the zero value and reads portable names; the Atlas-compatible
	// tree selects [sqlschema.EngineTypeNames], as every verb of that tree
	// that reads a SQL schema file does.
	SQLTypeNames sqlschema.TypeNames
}

// NewSchemaValidateCommand returns the native `schema validate` command.
func NewSchemaValidateCommand() *cobra.Command {
	return NewSchemaValidateCommandWith(ValidateCommandConfig{})
}

// NewSchemaValidateCommandWith returns the `schema validate` command with
// config's policies, so the Atlas-compatible surface can forward its own verb
// to the same body.
func NewSchemaValidateCommandWith(config ValidateCommandConfig) *cobra.Command {
	opts := schemaValidateOptions{sqlTypeNames: config.SQLTypeNames}
	cmd := &cobra.Command{
		Use:   "validate",
		Short: "Report structural problems in a desired schema without a database",
		Long: `Load the desired schema and report every structural problem found in it, without
connecting to any database.

The desired schema comes from schema files or OCI artifacts (--schema-file,
repeatable) or Go annotations (--root-dir, repeatable). Sources merge into one
composite schema, the same way every other verb that reads a desired schema
takes them.

Validation is per target, because a declaration valid for one dialect can be
invalid for another. Pass --dialect once per target to check; repeated values
are each reported under their own name.

Exits 0 when nothing is wrong and prints nothing. Exits 1 and prints one line
per problem otherwise, so a pre-commit hook can use the status alone.`,
		SilenceErrors: true,
		// Wrapped so the expected-negative status survives: WrapRunE maps an
		// ordinary failure to exit 2 and leaves an explicit code alone.
		RunE: cmdutil.WrapRunE(func(cmd *cobra.Command, _ []string) error {
			return runSchemaValidate(cmd, opts)
		}),
	}
	flags := cmd.Flags()
	flags.StringArrayVar(&opts.rootDirs, validateRootDirFlag, nil, "Root directory to scan for Go entities (repeatable)")
	flags.StringArrayVar(&opts.schemaFiles, validateSchemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable)")
	flags.StringArrayVar(&opts.dialects, validateDialectFlag, nil, "Target dialect to validate against (repeatable; required)")
	flags.BoolVar(&opts.noSkipped, validateNoSkippedFlag, false,
		"Also fail when rendering for a target would leave out a declared object or property")
	serverversion.Register(flags, &opts.serverVersion)
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaValidate(cmd *cobra.Command, opts schemaValidateOptions) error {
	// Resolved first: a dialect a provider serves is a target only the runtime
	// knows, so the provider of each named engine starts here.
	targets := make([]providerselect.Target, 0, len(opts.dialects))
	for _, dialect := range opts.dialects {
		targets = append(targets, engineruntime.Dialect(dialect))
	}
	runtime, err := engineruntime.Resolve(cmd.Context(), targets...)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	dialects := schemavalidate.Dialects(opts.dialects, runtime)
	if len(dialects) == 0 {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"--%s is required: validation is per target, and a declaration valid for one dialect can be invalid for another",
			validateDialectFlag,
		))
	}
	// A version pinned for several targets cannot describe all of them, which
	// is the same refusal --server-version carries on every other offline verb.
	if opts.serverVersion != "" && len(dialects) > 1 {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"--%s applies to one target: %d dialects were named, and one server version cannot describe all of them",
			serverversion.FlagName, len(dialects),
		))
	}
	if len(opts.rootDirs) == 0 && len(opts.schemaFiles) == 0 {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"pass --%s or --%s: there is nothing to validate",
			validateRootDirFlag,
			validateSchemaFileFlag,
		))
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemaSourceEnv, err := dbcli.SchemaSourceProjectEnv(cmd, projectCfg)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	declaredVars, err := dbcli.DeclaredVars(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	var problems []schemavalidate.Problem
	for _, dialect := range dialects {
		// Loaded once per dialect on purpose: loading is dialect-aware, so a
		// source that parses for one target can fail for another, and that
		// failure is itself a problem this verb owes an answer about.
		database, err := schemaload.LoadContext(cmd.Context(), schemaload.Options{
			RootDirs:        opts.rootDirs,
			Owners:          runtime,
			SchemaFiles:     opts.schemaFiles,
			SQLTypeNames:    opts.sqlTypeNames,
			ProjectEnv:      schemaSourceEnv,
			EnvSelectorFlag: dbcli.SchemaSourceEnvSelectorFlag(cmd),
			Dialect:         dialect,
			PlainHTTP:       opts.plainHTTP,
			Vars:            declaredVars,
		})
		if err != nil {
			if cmd.Context().Err() != nil {
				return cmdutil.Fail(cmd, cmd.Context().Err())
			}
			// A source that was never read -- a missing or unreadable path, or
			// an artifact that could not be fetched -- is a failure to perform
			// validation (exit 2), not a finding about the schema. Returning
			// here reports it once whatever the number of targets. A source
			// that was read and refused by its parser stays a finding below:
			// it can parse for one dialect and fail for another.
			if sourceerr.IsUnreadable(err) {
				return cmdutil.Fail(cmd, err)
			}
			problems = append(problems, schemavalidate.Problem{
				Dialect: dialect,
				Kind:    "source",
				Message: err.Error(),
			})
			continue
		}
		caps, err := validateCapabilities(dialect, opts.serverVersion)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		found, err := schemavalidate.CollectWithOptions(cmd.Context(), runtime, database, dialect, schemavalidate.Options{
			Capabilities: caps,
			NoSkipped:    opts.noSkipped,
		})
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		problems = append(problems, found...)
	}
	if len(problems) == 0 {
		return nil
	}
	lines := make([]string, 0, len(problems))
	for _, problem := range problems {
		lines = append(lines, problem.String())
	}
	fmt.Fprintln(cmd.OutOrStdout(), strings.Join(lines, "\n"))
	summary := problemCount(len(problems), opts.problemNoun())
	fmt.Fprintln(cmd.ErrOrStderr(), summary)
	// Exit 1, not 2: finding problems is this verb's expected negative result,
	// the status the reference table gives a drift check or a lint finding. A
	// caller that cannot tell "the schema is wrong" from "you passed a bad
	// flag" cannot use the status alone, which is the point of the verb.
	return exitcode.New(1, errors.New(summary))
}

// problemNoun names what this run counts.
//
// The adjective goes away under --no-skipped because the count is no longer
// only structural: a declaration this target renders nothing for is a loss, not
// a fault in the schema, and calling it structural would send the reader looking
// for a mistake they did not make.
func (o schemaValidateOptions) problemNoun() string {
	if o.noSkipped {
		return "problem"
	}
	return "structural problem"
}

// problemCount names the count in the summary line, so a single problem does
// not read as "1 structural problems".
func problemCount(count int, noun string) string {
	if count == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", count, noun)
}

// validateCapabilities picks the capability set one dialect is validated
// against.
//
// Unpinned, it is the dialect default, which is what the renderer uses on its
// own, so a run with no --server-version answers exactly what it answered
// before the flag existed. A pinned value goes through servertarget rather
// than capability.ForServerVersion so a string that names no server is
// refused: answering an unreadable version with the dialect default would
// report a clean schema against a server nobody asked about.
func validateCapabilities(dialect, serverVersion string) (capability.Capabilities, error) {
	if serverVersion == "" {
		return capability.ForDialect(dialect), nil
	}
	target, err := servertarget.Resolve(dialect, serverVersion)
	if err != nil {
		return capability.Capabilities{}, fmt.Errorf("invalid --%s: %w", serverversion.FlagName, err)
	}
	if target.Capabilities.Len() == 0 {
		return capability.ForDialect(dialect), nil
	}
	return target.Capabilities, nil
}
