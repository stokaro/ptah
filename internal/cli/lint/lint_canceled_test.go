package lint_test

import (
	"bytes"
	"context"
	"io/fs"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
	cmdlint "ptah.run/internal/cli/lint"
)

// executeCanceledLint runs the command under a context that is canceled, which
// is what an interrupt leaves the command with.
func executeCanceledLint(c *qt.C, args ...string) (stdout, stderr string, err error) {
	c.Helper()
	ctx, cancel := context.WithCancel(c.Context())
	cancel()
	cmd := cmdlint.NewLintCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.ExecuteContext(ctx)
	return out.String(), errOut.String(), err
}

// An operator who stopped the command reads that it was canceled, in every
// format, and not which call noticed it first. The error still wraps the cause.
func TestRunLint_FailurePath_ReportsACancellation(t *testing.T) {
	tests := []struct {
		format, stdout, stderr string
	}{
		{format: "text", stderr: "error: canceled\n"},
		{format: "github-actions", stderr: "::error::canceled\n"},
		{format: "json", stderr: "error: canceled\n",
			stdout: `{"contract_version":1,"command":"migrations lint","error":{"message":"canceled"}}` + "\n"},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writeLintDevURLFile(c, dir, "1_create.sql", "CREATE TABLE lint_canceled (id INTEGER PRIMARY KEY);\n")

			stdout, stderr, err := executeCanceledLint(c, "--migrations-dir", dir,
				"--dev-url", "sqlite://"+filepath.Join(c.TempDir(), "dev.db"), "--format", test.format)

			c.Assert(stderr, qt.Equals, test.stderr)
			c.Assert(stdout, qt.Equals, test.stdout)
			c.Assert(err, qt.ErrorIs, cmdutil.ErrCanceled)
			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
		})
	}
}

// A run that fails for its own reason keeps that reason, although an interrupt
// arrives while it is reported: the operator did not stop what had already gone
// wrong. The error wraps its cause, for a caller that asks for it.
func TestRunLint_FailurePath_KeepsAnotherFailureOfACanceledRun(t *testing.T) {
	c := qt.New(t)
	missing := filepath.Join(c.TempDir(), "missing")

	_, stderr, err := executeCanceledLint(c, "--migrations-dir", missing)

	c.Assert(stderr, qt.Contains, missing)
	c.Assert(stderr, qt.Not(qt.Contains), "canceled")
	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	c.Assert(err, qt.Not(qt.ErrorIs), cmdutil.ErrCanceled)
}
