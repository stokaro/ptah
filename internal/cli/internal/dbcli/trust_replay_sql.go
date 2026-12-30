package dbcli

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/replaytrust"
	"ptah.run/migration/shadow"
)

// TrustReplaySQLFlagName is the native flag that trusts the SQL a command runs
// on its dev database. Its environment binding is [replaytrust.EnvVar].
const TrustReplaySQLFlagName = replaytrust.FlagName

// trustReplaySQL attaches trusted to cmd's context, where internal/devdocker
// reads it for every dev database the command resolves; see [replaytrust].
func trustReplaySQL(cmd *cobra.Command, trusted bool) {
	cmd.SetContext(replaytrust.With(cmd.Context(), trusted))
}

// TrustReplaySQLDeclared resolves [replaytrust.EnvVar] for a command that takes
// no flag for it, as a ptah-compat command does, and attaches the answer as
// [ReplayFlags.Attach] does. A malformed value is returned as an error, so the
// command refuses before it does any work.
func TrustReplaySQLDeclared(cmd *cobra.Command) error {
	trusted, err := replaytrust.Declared()
	if err != nil {
		return err
	}
	trustReplaySQL(cmd, trusted)
	return attachCompatProfile(cmd)
}

// A command can forward to a native command after resolving its own replay
// settings. Keep the selection and its reporter across that boundary.
func attachCompatProfile(cmd *cobra.Command) error {
	if !chreplayprofile.FromContext(cmd.Context()).Empty() {
		return nil
	}
	raw, present := os.LookupEnv(chreplayprofile.CompatEnv)
	if !present {
		return nil
	}
	if replaytrust.From(cmd.Context()) {
		return fmt.Errorf("%s and %s exclude each other", chreplayprofile.CompatEnv, replaytrust.EnvVar)
	}
	ctx, err := chreplayprofile.WithCompat(cmd.Context(), strings.Split(raw, ","), cmd.ErrOrStderr())
	if err != nil {
		return err
	}
	cmd.SetContext(ctx)
	return nil
}

// ResolveShadowDB resolves the shadow database a command replays a migration
// history on -- the --shadow-db of a native command, the --dev-url of compat
// migrate down and of a drift check -- as [devdocker.Resolve] does: it
// provisions a docker:// URL and returns any other URL unchanged, with a
// release the caller must always call.
//
// It is the one construction point for a shadow database, and it never records
// the URL's server as the run's own, whatever PTAH_DEV_SERVER_DISPOSABLE says.
// A shadow database is often a database on the target's own server, and a
// server recorded as the run's own lets the replay cleanup drop the roles the
// target uses. Only trust ([ReplayFlags]) and a docker:// shadow lift a
// refusal of the replay guard there.
func ResolveShadowDB(ctx context.Context, rawURL string) (string, func(), error) {
	return devdocker.Resolve(ctx, rawURL, devdocker.Options{})
}

// shadowTrustRemedy ends a shadow replay's refusal that trust would lift. It
// names the variable, which both binaries read, as [replaytrust.Remedy] does
// for a dev database.
const shadowTrustRemedy = "if you trust this SQL to run with the shadow connection's privileges, set " +
	replaytrust.EnvVar + "=1"

// shadowServerRemedy ends a shadow replay's refusal that a server the run
// discards would lift: the one way a command reaches such a server for its
// shadow database, since none declares a shadow's server disposable.
const shadowServerRemedy = "use a " + devdocker.Scheme + ":// or " + devdocker.Scheme +
	"+<driver>:// URL for the shadow database"

// ShadowReplayTrust is the trust a command passes to a replay on its shadow
// database: the answer [ReplayFlags.Attach] or
// [TrustReplaySQLDeclared] attached to ctx, with the remedies a
// refusal ends with.
func ShadowReplayTrust(ctx context.Context) shadow.ReplayTrust {
	return shadow.ReplayTrust{
		Trusted:      replaytrust.From(ctx),
		Remedy:       shadowTrustRemedy,
		ServerRemedy: shadowServerRemedy,
	}
}
