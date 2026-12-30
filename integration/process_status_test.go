//go:build integration

package integration_test

import (
	"os/exec"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql
)

// exitStatusOf reports the process exit code a run finished with. The exit code
// is one of the five outputs #1074 asks to align, so it is read as a number
// rather than matched as the text of an error -- a nil error and an error that
// is not an exit status are different outcomes, and only one of them means the
// process exited 0.
func exitStatusOf(c *qt.C, err error) int {
	c.Helper()
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	c.Assert(err, qt.ErrorAs, &exitErr, qt.Commentf("run failed without an exit status: %v", err))
	return exitErr.ExitCode()
}
