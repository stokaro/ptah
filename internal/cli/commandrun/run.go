package commandrun

import (
	"context"
	"os"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/rundiag"
)

// RunContext runs cmd under ctx and reports the status a process would exit
// with, without exiting one.
//
// Execute owns the process: it installs signal delivery and it calls os.Exit.
// A caller that is not a process owns neither, and needs both halves of that
// separated -- a test, which os.Exit would end before it could assert, and a
// build with no process to exit, js/wasm above all.
//
// Cancelation is a parameter here rather than a signal handler for the same
// reason. Nothing in a browser ever sends SIGINT, so a handler there would
// watch for something that cannot arrive; a host that wants to stop a command
// cancels the context it passed in. On the native surface runCommand still
// derives that context from the signal, so the CLI's behavior is unchanged.
//
// The run collects the warnings that concern many objects and writes one line
// per kind to cmd's error stream when the command ends, whether it succeeded
// or not, in the words cmd's surface declares for listing them, and as JSON
// records when PTAH_LOG_FORMAT makes the log JSON. A command that starts a
// logger of its own from --log-level and --log-format gives the run that
// logger; see [rundiag], [rundiag.UseLogger], [cmdutil.SetDiagnosticsListing]
// and [cliobs.JSONLog].
func RunContext(ctx context.Context, cmd *cobra.Command, args ...string) int {
	return runContext(ctx, cmd, args...).code
}

// runStatus is how a run ended: the status a process would exit with, and
// whether the command declared that status as a contract of its own; see
// [exitcode.Owned].
type runStatus struct {
	code  int
	owned bool
}

// runContext is [RunContext] reporting whether the command owns the status.
func runContext(ctx context.Context, cmd *cobra.Command, args ...string) runStatus {
	ctx = dburldisplay.WithErrorRedaction(ctx)
	dburldisplay.RecordErrorArguments(ctx, typedArguments(args))
	restoreLogger := cliobs.RedactDefaultLogger(ctx)
	defer restoreLogger()
	report := rundiag.New(rundiag.Options{
		Stream: cmd.ErrOrStderr(), Listing: cmdutil.DiagnosticsListing(cmd), Records: cliobs.JSONLog(),
	})
	defer report.Flush()
	cmd.SetArgs(args)
	cmd.SetContext(rundiag.With(ctx, report))
	hideHelpTopics(ctx, cmd)

	if err := ExecuteWithRecovery(cmd); err != nil {
		return runStatus{code: exitcode.Code(err, 2), owned: exitcode.IsOwned(err)}
	}
	return runStatus{}
}

// hideHelpTopics takes the secrets recorded under ctx out of the topics given to
// the help command, which prints one it does not know itself, so it does not
// pass through the error of the run. No topic holds a secret.
func hideHelpTopics(ctx context.Context, cmd *cobra.Command) {
	cmd.InitDefaultHelpCmd()
	for _, child := range cmd.Commands() {
		run := child.Run
		if child.Name() != "help" || run == nil {
			continue
		}
		child.Run = func(help *cobra.Command, topics []string) {
			shown := make([]string, len(topics))
			for index, topic := range topics {
				shown[index] = dburldisplay.RedactRecordedText(ctx, topic)
			}
			run(help, shown)
		}
	}
}

// typedArguments are the arguments cobra reads for a run given args: its own
// when there are some, and the process's when there are none.
func typedArguments(args []string) []string {
	if args == nil && len(os.Args) > 0 {
		return os.Args[1:]
	}
	return args
}
