//go:build unix

package commandrun

// White-box testing required: runCommand is the seam where the process exit
// code is decided, and observing an interrupted command through ExecuteCommand
// would end the test binary. Unix only: sending a signal to this process needs
// syscall.Kill, which Windows does not have.

import (
	"bytes"
	"io"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
)

func TestAnInterruptedCommandExitsWithTheSignalStatus(t *testing.T) {
	c := qt.New(t)

	stderr := &bytes.Buffer{}
	cmd := &cobra.Command{Use: "blocks", SilenceUsage: true, SilenceErrors: true}
	cmd.SetOut(io.Discard)
	cmd.SetErr(stderr)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		// runCommand has registered signal delivery by the time RunE runs, so
		// this interrupt cannot reach the default handler and kill the test
		// binary. It stands in for the Ctrl-C an operator sends while a verb is
		// waiting on a dev database.
		c.Assert(syscall.Kill(syscall.Getpid(), syscall.SIGINT), qt.IsNil)
		awaitCancel(c, cmd.Context(), "the running command was not canceled by the interrupt")
		return cmd.Context().Err()
	}

	c.Assert(runCommand(cmd), qt.Equals, 130)
	c.Assert(stderr.String(), qt.Contains, interruptNotice)
}

// TestACommandThatFinishedItsWorkKeepsItsOwnStatus covers the window a signal
// cannot do anything about: the verb has committed everything the invocation
// asked for, and the interrupt arrives while the process is on its way out.
// Telling the operator the run was interrupted, against a database it fully
// migrated, is the defect (stokaro/ptah#3314).
func TestACommandThatFinishedItsWorkKeepsItsOwnStatus(t *testing.T) {
	c := qt.New(t)

	stderr := &bytes.Buffer{}
	cmd := &cobra.Command{Use: "finishes", SilenceUsage: true, SilenceErrors: true}
	cmd.SetOut(io.Discard)
	cmd.SetErr(stderr)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		cmdutil.ReportWorkFinished(cmd.Context())
		c.Assert(syscall.Kill(syscall.Getpid(), syscall.SIGINT), qt.IsNil)
		// Waiting for the cancelation is what makes this the narrow window
		// rather than a race: the signal is delivered and recorded before the
		// command returns.
		awaitCancel(c, cmd.Context(), "the interrupt did not reach the running command")
		return nil
	}

	c.Assert(runCommand(cmd), qt.Equals, 0)
	c.Assert(stderr.String(), qt.Contains, interruptNotice)
}

// TestACommandThatEndsBecauseOfTheSignalReportsTheSignal is the control, and
// the shape of `ptah schema serve`: a command that returns nil from its own
// shutdown looks exactly like one that finished, so the status stays the
// signal's until a verb says otherwise. docs/exit_codes.md promises 130 here.
func TestACommandThatEndsBecauseOfTheSignalReportsTheSignal(t *testing.T) {
	c := qt.New(t)

	stderr := &bytes.Buffer{}
	cmd := &cobra.Command{Use: "serves", SilenceUsage: true, SilenceErrors: true}
	cmd.SetOut(io.Discard)
	cmd.SetErr(stderr)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		c.Assert(syscall.Kill(syscall.Getpid(), syscall.SIGINT), qt.IsNil)
		awaitCancel(c, cmd.Context(), "the interrupt did not reach the running command")
		return nil
	}

	c.Assert(runCommand(cmd), qt.Equals, 130)
	c.Assert(stderr.String(), qt.Contains, interruptNotice)
}

// interruptedLeaf is a leaf of a surface whose error-code policy is 1, as the
// Atlas-compatible tree's is. Its run sends sig to this process, waits for the
// cancelation, and ends with the error end makes of the context's.
func interruptedLeaf(c *qt.C, sig syscall.Signal, end func(error) error) *cobra.Command {
	c.Helper()
	surface := &cobra.Command{Use: "compat", SilenceUsage: true, SilenceErrors: true}
	surface.SetOut(io.Discard)
	surface.SetErr(io.Discard)
	cmdutil.SetErrorCodePolicy(surface, 1)
	leaf := &cobra.Command{Use: "leaf", SilenceUsage: true, SilenceErrors: true}
	leaf.RunE = func(cmd *cobra.Command, _ []string) error {
		c.Assert(syscall.Kill(syscall.Getpid(), sig), qt.IsNil)
		awaitCancel(c, cmd.Context(), "the interrupt did not reach the running command")
		return end(cmd.Context().Err())
	}
	surface.AddCommand(leaf)
	return surface
}

// A command that owns its exit statuses, as `ptah-compat migrate drift` owns
// 1 for drift and 2 for a run that could not decide, is outside the surface's
// policy when interrupted too: it exits with the signal's status, so a
// pipeline that reads 1 as drift does not read a stopped check as drift.
func TestAnInterruptedOwnedStatusIsTheSignalStatus(t *testing.T) {
	tests := []struct {
		name string
		sig  syscall.Signal
		want int
	}{
		{name: "SIGINT", sig: syscall.SIGINT, want: 130},
		{name: "SIGTERM", sig: syscall.SIGTERM, want: 143},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			surface := interruptedLeaf(c, test.sig, func(err error) error { return exitcode.Owned(2, err) })

			c.Assert(runCommand(surface, "leaf"), qt.Equals, test.want)
		})
	}
}

// The control: a command of the same surface whose status is the policy's
// keeps the policy's 1 when interrupted, whichever signal stopped it.
func TestAnInterruptedPolicyStatusKeepsThePolicy(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			c := qt.New(t)
			surface := interruptedLeaf(c, sig, func(err error) error { return err })

			c.Assert(runCommand(surface, "leaf"), qt.Equals, 1)
		})
	}
}
