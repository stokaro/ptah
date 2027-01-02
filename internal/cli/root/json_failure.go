package root

import (
	"io"
	"strings"
	"sync/atomic"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/outputformat"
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
//
// The same runs name the variables that look as if they chose the format. The
// compatibility surface reads PTAH_FORMAT, so the notice belongs here and not in
// the verbs it shares.
func installOutputFormat(cmd *cobra.Command) {
	for _, child := range cmd.Commands() {
		installOutputFormat(child)
	}
	run := cmd.RunE
	if run == nil || cmd.Flags().Lookup(outputformat.FlagName) == nil {
		return
	}
	cmd.RunE = func(verb *cobra.Command, args []string) error {
		outputformat.ReportIgnoredVariables(verb.ErrOrStderr())
		if !outputformat.Requested(verb.Flags()) {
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
