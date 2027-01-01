package root

import (
	"io"
	"strings"
	"sync/atomic"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/flagvalue"
)

type reportWriter struct {
	io.Writer
	wrote atomic.Bool
}

func (w *reportWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if n > 0 {
		w.wrote.Store(true)
	}
	return n, err
}

// Install only on native verbs. Cobra rejects invalid command lines before
// RunE, when there is no run to report. Some failures already carry a full
// report, such as a vulnerability assessment with an unavailable target.
func installJSONFailures(cmd *cobra.Command) {
	for _, child := range cmd.Commands() {
		installJSONFailures(child)
	}
	run := cmd.RunE
	if run == nil {
		return
	}
	cmd.RunE = func(verb *cobra.Command, args []string) error {
		if !jsonRequested(verb) {
			return run(verb, args)
		}
		out := &reportWriter{Writer: verb.OutOrStdout()}
		verb.SetOut(out)
		defer verb.SetOut(out.Writer)
		err := run(verb, args)
		if err == nil || out.wrote.Load() || exitcode.IsOwned(err) || exitcode.Code(err, 2) != 2 {
			return err
		}
		err = cmdutil.NormalizeCommandError(verb, err, 2)
		cmdutil.WriteJSONFailure(verb, strings.TrimPrefix(verb.CommandPath(), "ptah "), err)
		return err
	}
}

func jsonRequested(cmd *cobra.Command) bool {
	flags := cmd.Flags()
	enabled, _ := flags.GetBool("json")
	format, _ := flags.GetString("format")
	report, _ := flags.GetString("report")
	return enabled || flagvalue.Is(format, "json") || flagvalue.Is(report, "json")
}
