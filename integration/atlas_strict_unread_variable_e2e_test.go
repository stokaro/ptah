//go:build integration

package integration_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
)

// Strict mode refuses, before any command runs, a PTAH_* variable that some
// command of the full compatibility tree reads. PTAH_TARGET and
// PTAH_MIGRATION_LOCK_NAME belong to native flags whose bindings the
// adapters disable, so no command reads them, and a pipeline that exports one
// for a native step runs the compatibility command in strict mode
// (stokaro/ptah#6562).
func TestAtlasStrictCompatLeavesUnreadVariables_HappyPathE2E(t *testing.T) {
	for _, variable := range []string{"PTAH_TARGET=2", "PTAH_MIGRATION_LOCK_NAME=other"} {
		t.Run(variable, func(t *testing.T) {
			c := qt.New(t)
			root, database := strictRunnerDirectory(c)
			env := append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_ATLAS_STRICT_COMPAT=1", variable)

			result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: root, Env: env},
				"migrate", "apply", "--dir", "file://m", "--url", "sqlite://app.db")

			c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
			c.Assert(limitHistoryColumn(c, atlasurl.SQLiteURLFromPath(database),
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name = 't1'"), qt.DeepEquals, []string{"t1"})
		})
	}
}

// The control: PTAH_TO_VERSION, which `migrate down` reads in place of
// PTAH_TARGET, is refused before anything runs.
func TestAtlasStrictCompatRefusesAReadVariable_FailurePathE2E(t *testing.T) {
	c := qt.New(t)
	root, database := strictRunnerDirectory(c)
	env := append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_ATLAS_STRICT_COMPAT=1", "PTAH_TO_VERSION=2")

	result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: root, Env: env},
		"migrate", "apply", "--dir", "file://m", "--url", "sqlite://app.db")

	c.Assert(result.ExitCode, qt.Equals, 1)
	c.Assert(result.Stdout, qt.Equals, "")
	c.Assert(result.Stderr, qt.Equals, "Error: PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_TO_VERSION\n")
	_, err := os.Stat(database)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}
