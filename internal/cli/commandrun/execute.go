// Package commandrun runs both CLI trees with the same cancellation,
// error reporting and exit code policy.
package commandrun

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"ptah.run/dbschema/azuresql"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
)

// ExecuteCommand runs cmd and exits the process with Ptah's CLI exit-code
// contract.
func ExecuteCommand(cmd *cobra.Command, args ...string) {
	azuresql.Register()
	if code := runCommand(cmd, args...); code != 0 {
		os.Exit(code) //revive:disable-line:deep-exit commandrun owns the process exit contract
	}
}

// runCommand is RunContext under a context the process's own signals cancel.
// It exists so that every release the command set up -- signal delivery above
// all -- is torn down before os.Exit, which runs no deferred function, and so
// that the exit-code contract can be exercised without ending the test binary.
func runCommand(cmd *cobra.Command, args ...string) int {
	// An interrupt cancels the command rather than killing the process, so the
	// releases it defers -- a dev-database container above all -- actually run
	// before the exit. See withInterruptCancel.
	ctx, interrupted, release := withInterruptCancel(context.Background(), cmd.ErrOrStderr())
	defer release()
	ctx, workFinished := cmdutil.WithWorkReport(ctx)

	status := runContext(ctx, cmd, args...)
	code := status.code
	sig := interrupted()
	if sig == nil {
		return code
	}
	// A verb that reported its work finished had nothing left for the signal to
	// stop, so the status it earned stands: `ptah migrations up` whose last
	// migration committed before the signal exits 0 against a database it fully
	// migrated. Anything else -- a failure, or a command that ends because it
	// was stopped -- reports the interrupt, not whatever error the cancelation
	// happened to surface as. What that status is belongs to the surface: see
	// interruptExitCode.
	if code == 0 && workFinished() {
		return code
	}
	return interruptExitCode(cmd, sig, status)
}

// ExecuteWithRecovery runs a configured command and reports panics as command errors.
func ExecuteWithRecovery(cmd *cobra.Command) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = exitcode.New(2, cmdutil.InternalError(recovered))
			fmt.Fprintf(cmd.ErrOrStderr(), "%s: %v\n", cmdutil.ErrorPrefix(cmd), err)
		}
	}()

	executed, err := cmd.ExecuteC()
	if executed == nil {
		executed = cmd
	}
	return cmdutil.NormalizeCommandError(executed, err, 2)
}

// rootShortDescription is the product in one line.
//
// It says what Ptah manages rather than listing the verbs it offers: the verb
// list read as the whole product while persistent inference state was half of
// it, and a list of six is also a list that goes stale. `.goreleaser.yaml`
// carries the same sentence for `brew info`, and a test holds the two together
// (stokaro/ptah#2361).
