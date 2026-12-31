//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// Only ClickHouse and the MySQL family give the revision table an engine
// clause. On every other target a named engine is refused before any
// statement runs: rendered into the generic statement, it is a syntax error on
// SQLite, `near "=": syntax error`. Each refusal names what the binary that
// ran takes: ptah-compat registers no engine flag, so it names
// PTAH_MIGRATIONS_ENGINE alone.

// TestMigrationsEngineSQLiteRefusesANamedEngineE2E names InnoDB for a SQLite
// target through each spelling each binary takes, and on each path of `ptah
// migrations tag`, which reads and writes the tag table beside the history.
// The run is refused, names the setting of its binary, and creates no table.
// Without the refusal on the tag paths, a tag at a named version is recorded
// under an engine the tag at the version reached refuses.
func TestMigrationsEngineSQLiteRefusesANamedEngineE2E(t *testing.T) {
	tests := []struct {
		name     string
		target   clirun.Target
		env      []string
		args     []string
		exitCode int
		setting  string
		absent   string
	}{
		{
			name:     "ptah through the variable",
			target:   clirun.Ptah,
			env:      []string{"PTAH_MIGRATIONS_ENGINE=InnoDB"},
			args:     []string{"migrations", "up", "--db-url", "{url}", "--migrations-dir", "{dir}"},
			exitCode: 2,
			setting:  "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
			absent:   "near",
		},
		{
			name:     "ptah through the flag",
			target:   clirun.Ptah,
			args:     []string{"migrations", "up", "--db-url", "{url}", "--migrations-dir", "{dir}", "--migrations-engine", "InnoDB"},
			exitCode: 2,
			setting:  "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
			absent:   "near",
		},
		{
			name:     "ptah tag at the version reached",
			target:   clirun.Ptah,
			env:      []string{"PTAH_MIGRATIONS_ENGINE=InnoDB"},
			args:     []string{"migrations", "tag", "v1", "--db-url", "{url}"},
			exitCode: 2,
			setting:  "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
			absent:   "near",
		},
		{
			name:     "ptah tag at a named version",
			target:   clirun.Ptah,
			env:      []string{"PTAH_MIGRATIONS_ENGINE=InnoDB"},
			args:     []string{"migrations", "tag", "v1", "--version", "1", "--db-url", "{url}"},
			exitCode: 2,
			setting:  "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
			absent:   "Tagged",
		},
		{
			name:     "ptah tag list",
			target:   clirun.Ptah,
			env:      []string{"PTAH_MIGRATIONS_ENGINE=InnoDB"},
			args:     []string{"migrations", "tag", "--db-url", "{url}"},
			exitCode: 2,
			setting:  "--migrations-engine or PTAH_MIGRATIONS_ENGINE",
			absent:   "near",
		},
		{
			name:     "ptah-compat through the variable",
			target:   clirun.Compat,
			env:      []string{"PTAH_MIGRATIONS_ENGINE=InnoDB"},
			args:     []string{"migrate", "apply", "--url", "{url}", "--dir", "{dirURL}"},
			exitCode: 1,
			setting:  "PTAH_MIGRATIONS_ENGINE",
			absent:   "--migrations-engine",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqliteScratchURL(c)
			dir := c.TempDir()
			writeFiles(c, dir, map[string]string{
				"1_create.up.sql":   "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
				"1_create.down.sql": "DROP TABLE notes;\n",
			})
			atlasDir := c.TempDir()
			writeFiles(c, atlasDir, map[string]string{"20260101000001_create.sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n"})
			dirURL := "file://" + filepath.ToSlash(atlasDir)
			env := append(clirun.WithoutPtahVariables(os.Environ()), test.env...)
			hashed := clirun.Run(c, clirun.Compat, clirun.Options{Timeout: time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())},
				"migrate", "hash", "--dir", dirURL)
			c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))
			args := make([]string, 0, len(test.args))
			for _, arg := range test.args {
				args = append(args, strings.NewReplacer("{url}", target, "{dir}", dir, "{dirURL}", dirURL).Replace(arg))
			}

			got := clirun.Run(c, test.target, clirun.Options{Timeout: time.Minute, Env: env}, args...)

			c.Assert(got.ExitCode, qt.Equals, test.exitCode, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stderr, qt.Contains, `migrations engine "InnoDB" cannot be named on sqlite: `+
				`the revision table there has no engine clause (unset `+test.setting+` for this target)`)
			c.Assert(got.Stderr, qt.Not(qt.Contains), test.absent)
			c.Assert(heldColumns(c, target, "SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_master WHERE type = 'table'"), qt.Equals, "0")
		})
	}
}
