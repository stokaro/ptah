package dbcli

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/cli/internal/cmdadapter"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/replaytrust"
)

// RetainClickHouseProfileFlagName is the native flag that names the ClickHouse
// settings a replay keeps from the profile of its connection's user. It has no
// environment binding, so a CI job cannot set it for every command.
const RetainClickHouseProfileFlagName = chreplayprofile.Flag

// ReplayFlags are the flags of a native command that runs SQL on a dev or a
// shadow database, which decide what the replay guard accepts there. One
// registration installs them all, so no command that replays takes one of them
// and lacks another.
type ReplayFlags struct {
	trustSQL         bool
	retainedSettings []string
}

// RegisterReplayFlags registers the flags of [ReplayFlags] on a native command
// that runs SQL on a dev database: a migration directory it replays, a
// desired-state SQL file it loads there, or a plan it rehearses. The
// environment binding of --trust-replay-sql, PTAH_TRUST_REPLAY_SQL, is
// installed with every other flag's, and parses the value with the strict
// boolean grammar before the command runs.
func RegisterReplayFlags(flags *pflag.FlagSet, target *ReplayFlags) {
	registerReplayFlags(flags, target, "dev", "the dev replay guard")
}

// RegisterShadowReplayFlags is [RegisterReplayFlags] for a native command
// whose only replay runs on its shadow database, with the help that names that
// database.
func RegisterShadowReplayFlags(flags *pflag.FlagSet, target *ReplayFlags) {
	registerReplayFlags(flags, target, "shadow", "the replay guard")
}

func registerReplayFlags(flags *pflag.FlagSet, target *ReplayFlags, database, guard string) {
	flags.BoolVar(&target.trustSQL, TrustReplaySQLFlagName, false,
		"Run the SQL replayed on the "+database+" database with the "+database+" connection's privileges, "+
			"including routines, DO blocks and roles "+guard+" refuses by default. "+
			"Ptah still cleans only the "+database+" database it claimed: a role or another server-level object the SQL creates stays on the server")
	flags.StringSliceVar(&target.retainedSettings, RetainClickHouseProfileFlagName, nil,
		"ClickHouse setting the replay on the "+database+" database keeps at the value the settings profile of the connection's user gives it, "+
			"where the provider of a managed server fixes that profile (comma-separated, repeatable); "+
			chreplayprofile.Auto+" keeps every setting the replay can run under")
	_ = cmdflags.DisableEnvBinding(flags, RetainClickHouseProfileFlagName)
}

// ReplayFlagsOf reads the flags of [ReplayFlags] a command registered without
// keeping their target.
func ReplayFlagsOf(cmd *cobra.Command) (ReplayFlags, error) {
	trusted, trustErr := cmd.Flags().GetBool(TrustReplaySQLFlagName)
	retained, retainErr := cmd.Flags().GetStringSlice(RetainClickHouseProfileFlagName)
	return ReplayFlags{trustSQL: trusted, retainedSettings: retained}, errors.Join(trustErr, retainErr)
}

// Attach attaches the answers the flags parsed to cmd's context. Every dev
// database the command resolves through internal/devdocker with that context
// is then recorded for the replay guard, which reads trust by the URL the dev
// connection opens ([replaytrust]) and the kept settings from the context
// ([chreplayprofile]).
//
// A command calls it before its first early return, so the answers reach every
// path that resolves a dev database, and a blank name is refused before any
// work.
func (f ReplayFlags) Attach(cmd *cobra.Command) error {
	trustReplaySQL(cmd, f.trustSQL)
	// The compatibility surface forwards to the command and takes no flag for
	// the settings, so no refusal there may name it.
	if cmdadapter.Forwarded(cmd) {
		return nil
	}
	if cmd.Flags().Changed(RetainClickHouseProfileFlagName) && len(f.retainedSettings) == 0 {
		return fmt.Errorf("--%s takes the name of a ClickHouse setting", RetainClickHouseProfileFlagName)
	}
	if f.trustSQL && len(f.retainedSettings) != 0 {
		return fmt.Errorf("--%s and --%s exclude each other: a setting is kept only for a replay the guard confines to one database; "+
			"leave --%s out, and unset %s", RetainClickHouseProfileFlagName, TrustReplaySQLFlagName, TrustReplaySQLFlagName, replaytrust.EnvVar)
	}
	ctx, err := chreplayprofile.With(cmd.Context(), f.retainedSettings, cmd.ErrOrStderr())
	if err != nil {
		return err
	}
	cmd.SetContext(ctx)
	return nil
}

// TypedTrust reports whether the operator typed --trust-replay-sql on cmd's
// command line with a true value. A run that replays nothing refuses it, as it
// refuses another flag it would ignore. The variable's binding is not typed,
// so a PTAH_TRUST_REPLAY_SQL a CI job sets for every command stays silent.
func (f ReplayFlags) TypedTrust(cmd *cobra.Command) bool {
	return f.trustSQL && cmdflags.SetOnCommandLine(cmd.Flags(), TrustReplaySQLFlagName)
}

// Typed returns the name of a flag of [ReplayFlags] the operator typed on
// cmd's command line, or an empty string. A run that replays nothing refuses
// it by that name.
func (f ReplayFlags) Typed(cmd *cobra.Command) string {
	switch {
	case f.TypedTrust(cmd):
		return TrustReplaySQLFlagName
	case len(f.retainedSettings) != 0:
		return RetainClickHouseProfileFlagName
	default:
		return ""
	}
}

// RequireDatabase refuses the settings the operator asked the replay to keep
// on a run that names no dev or shadow database, since such a run replays
// nothing and would ignore them. urls are the values the run resolved, from a
// flag or the project, and flag is the one that names the database.
func (f ReplayFlags) RequireDatabase(flag string, urls ...string) error {
	if len(f.retainedSettings) == 0 || strings.TrimSpace(strings.Join(urls, "")) != "" {
		return nil
	}
	return fmt.Errorf("--%s is used only with --%s: a run without that database replays no SQL", RetainClickHouseProfileFlagName, flag)
}
