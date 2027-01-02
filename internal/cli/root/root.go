// Package root wires the Ptah command tree.
package root

import (
	"context"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/buildinfo"
	assistcmd "ptah.run/internal/cli/assist"
	"ptah.run/internal/cli/banner"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/commandrun"
	"ptah.run/internal/cli/db"
	"ptah.run/internal/cli/inference"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/ignoredvars"
	"ptah.run/internal/cli/internal/providercommand"
	"ptah.run/internal/cli/introspect"
	"ptah.run/internal/cli/license"
	mcpcmd "ptah.run/internal/cli/mcp"
	"ptah.run/internal/cli/migrations"
	"ptah.run/internal/cli/oci"
	"ptah.run/internal/cli/project"
	"ptah.run/internal/cli/providers"
	"ptah.run/internal/cli/schema"
	"ptah.run/internal/cli/seed"
	"ptah.run/internal/cli/skill"
	sqlcmd "ptah.run/internal/cli/sql"
	"ptah.run/internal/cli/version"
	"ptah.run/internal/cli/viz"
)

const envPrefix = "PTAH"

// withBanner draws the Ptah identity above the root command's own help.
//
// Cobra reaches the help three ways -- a bare `ptah`, `ptah --help` and `ptah
// help` -- and routes all three through one function, so the decision lives
// here once rather than at each entry. What keeps it out of a pipeline is the
// terminal half of the condition: a conformance run capturing stdout, a script
// reading the command list and an editor client all get the help alone.
//
// The banner is scoped to the root's own help. Cobra hands a child's help to
// the same function, and a wordmark above `ptah schema render --help` is
// chrome between the reader and the flags they asked for.
func withBanner(cmd *cobra.Command, release string) {
	help := cmd.HelpFunc()
	cmd.SetHelpFunc(func(target *cobra.Command, args []string) {
		out := target.OutOrStdout()
		banner.PrintIf(out, helpDrawsBanner(cmd, target) && banner.Wanted(out), "ptah", release)
		help(target, args)
	})
}

// withStdlibHelpValues gives the flags of the command whose help is printed
// the wording [cmdflags.InstallStdlibValues] gives the rest of the tree. cobra
// adds --help and --version to that command just before printing, after
// NewRootCommand's pass over the tree, and the help template renders the flags
// with pflag's own renderer.
func withStdlibHelpValues(cmd *cobra.Command) {
	help := cmd.HelpFunc()
	cmd.SetHelpFunc(func(target *cobra.Command, args []string) {
		cmdflags.InstallStdlibFlagValues(target.Flags())
		help(target, args)
	})
}

// helpDrawsBanner reports whether a help call is the root's own.
//
// It is separate from the terminal question so that each half can be measured.
// banner.Wanted answers false for every writer a test can hand it, so a
// combined predicate would assert "writes nothing" and stay green against a
// routing rule that had stopped selecting anything at all.
func helpDrawsBanner(root, target *cobra.Command) bool {
	return target == root
}

// NewRootCommand returns the root Ptah command with every subcommand registered.
func NewRootCommand() *cobra.Command {
	info := buildinfo.Resolve()
	cmd := &cobra.Command{
		Use:   "ptah",
		Short: rootShortDescription,
		Long:  rootLongDescription,
		// Version is what makes cobra register --version/-v at all; the
		// template below is what makes those spellings answer with the same
		// bytes as the `version` subcommand (stokaro/ptah#1064).
		Version: info.Version,
		// A bare `ptah` is the entry screen, and the entry screen is the
		// help. The banner belongs to whoever is reading it, so the help
		// function below decides whether to draw it and this reaches the
		// help like every other path into it.
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.SetVersionTemplate(versionTemplate(info))
	withBanner(cmd, info.Version)
	cmdutil.ConfigureCommandArgs(cmd, nil)

	cmd.AddCommand(inference.NewCommand())
	cmd.AddCommand(introspect.NewIntrospectCommand())
	cmd.AddCommand(schema.NewSchemaCommand())
	cmd.AddCommand(db.NewDBCommand())
	cmd.AddCommand(migrations.NewMigrationsCommand())
	cmd.AddCommand(oci.NewCommand())
	cmd.AddCommand(project.NewProjectCommand())
	cmd.AddCommand(providers.NewCommand())
	cmd.AddCommand(seed.NewSeedCommand())
	cmd.AddCommand(sqlcmd.NewSQLCommand())
	cmd.AddCommand(viz.NewCommand())
	cmd.AddCommand(mcpcmd.NewCommand())
	cmd.AddCommand(skill.NewCommand())
	cmd.AddCommand(assistcmd.NewCommand())
	cmd.AddCommand(version.NewVersionCommand())
	cmd.AddCommand(license.NewLicenseCommand())

	// After the tree is complete, so a verb that names a database or a dialect
	// selects a provider whichever namespace added it.
	providercommand.Install(cmd)
	installProgramPolicy(cmd)
	cmdflags.InstallEnvBinding(envPrefix, cmd)
	cmdflags.InstallStdlibValues(cmd)
	withStdlibHelpValues(cmd)
	installJSONFailures(cmd)
	// The compatibility surface reads PTAH_FORMAT, so the report belongs to each
	// tree and not to the verbs they share.
	ignoredvars.Install(cmd, ignoredvars.Format, ignoredvars.Output, ignoredvars.SeedsDir)
	return cmd
}

// versionTemplate renders build metadata in the exact format the `version`
// subcommand prints, so `ptah version`, `ptah --version` and `ptah -v` emit
// identical bytes instead of cobra's built-in "ptah version <v>" one-liner
// (stokaro/ptah#1064). A caller should not have to know which spelling it used
// in order to parse the answer.
//
// Cobra parses the string it is given as a text/template, so braces arriving
// from a build stamp are escaped rather than interpreted as template actions.
func versionTemplate(info buildinfo.Info) string {
	var block strings.Builder
	buildinfo.Write(&block, info)
	return strings.ReplaceAll(block.String(), "{{", `{{"{{"}}`)
}

// Execute runs the root command and exits the process with the command's
// declared exit-code contract. PTAH_LOG_LEVEL and PTAH_LOG_FORMAT, when set,
// describe the default logger of every command; see
// [cliobs.EnvironmentDefaultLogger].
func Execute(args ...string) {
	cliobs.EnvironmentDefaultLogger()
	commandrun.ExecuteCommand(NewRootCommand(), args...)
}

// RunContext runs a command without installing process signal handlers.
func RunContext(ctx context.Context, cmd *cobra.Command, args ...string) int {
	return commandrun.RunContext(ctx, cmd, args...)
}

const rootShortDescription = "Ptah manages database change across schemas and " +
	"persistent inference state"

// rootLongDescription is the first sentence most users read about Ptah, so it
// describes the product rather than one of the six sources a schema can be
// written in.
//
// It names no engine and no engine count on purpose. Ptah renders for ten
// dialects, the number moves, and a list here is one more place for it to go
// stale -- the previous text named five families and left out Oracle, SQL
// Server, CockroachDB and YugabyteDB, all of which render. "ptah db
// capabilities" answers for the server the reader actually has.
//
// It also stops short of calling ptah-compat a drop-in replacement.
// docs/STYLE_GUIDE.md and atlas/license-boundary.md both reserve that claim for
// what the conformance evidence proves, and the conformance page says in as
// many words that green reports do not prove it.
const rootLongDescription = `Ptah manages database change across schemas and
persistent inference state.

For schemas, it compares a desired schema with a live database and either writes
versioned migrations or applies an approved plan directly. Use either route, or
both, across supported databases.

For inference state, it builds a candidate embedding generation beside the
active one, calls an external embedding endpoint, verifies the result, and
switches consumers with a rollback path.

Run "ptah db capabilities --db-url <url>" to see what Ptah resolves for a
specific server. Scripts written for the Atlas CLI can use the separate
ptah-compat binary, which presents an Atlas-compatible command surface.`
