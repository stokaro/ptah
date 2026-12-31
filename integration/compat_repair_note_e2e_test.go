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

// Only ptah has a repair verb. A refusal that names a `ptah migrations
// repair` command says, on ptah-compat, that the ptah binary runs it.

// compatResumeRepair is the refusal both binaries print over a revision whose
// file changed after a run without a transaction failed in it, up to the
// repair it names.
const compatResumeRepair = "migration 20260101000002 cannot resume automatically: the previous attempt " +
	"applied 1 of 2 statements but the file now has 3; inspect the database, then use " +
	"'ptah migrations repair --version 20260101000002 --force --revision-format atlas'"

// compatRestructuredRevision applies an Atlas directory whose second file
// runs without a transaction and fails in its second statement, then gives
// that file a third statement and hashes the directory again. It returns the
// database and the directory.
func compatRestructuredRevision(c *qt.C) (target, dir string) {
	c.Helper()
	target = sqliteScratchURL(c)
	dir = c.TempDir()
	writeFiles(c, dir, map[string]string{
		"20260101000001_notes.sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
		"20260101000002_pets.sql": "-- atlas:txmode none\n\nCREATE TABLE pets (id INTEGER PRIMARY KEY);\n" +
			"INSERT INTO missing VALUES (1);\n",
	})
	dirURL := "file://" + filepath.ToSlash(dir)
	options := clirun.Options{Timeout: time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	hashed := clirun.Run(c, clirun.Compat, options, "migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
	failed := clirun.Run(c, clirun.Compat, options, "migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(failed.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", failed.Stdout, failed.Stderr))
	writeFiles(c, dir, map[string]string{
		"20260101000002_pets.sql": "-- atlas:txmode none\n\nCREATE TABLE pets (id INTEGER PRIMARY KEY);\n" +
			"CREATE TABLE missing (id INTEGER);\nINSERT INTO missing VALUES (1);\n",
	})
	rehashed := clirun.Run(c, clirun.Compat, options, "migrate", "hash", "--dir", dirURL)
	c.Assert(rehashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", rehashed.Stderr))
	return target, dir
}

// TestCompatMigrateApplyNamesThePtahBinaryForTheRepairE2E resumes the
// restructured revision with --allow-dirty on each binary. Each refuses
// before the new file runs and names the same repair; ptah-compat adds that
// the ptah binary runs it, and ptah adds nothing.
func TestCompatMigrateApplyNamesThePtahBinaryForTheRepairE2E(t *testing.T) {
	tests := []struct {
		name     string
		target   clirun.Target
		args     []string
		exitCode int
		want     string
	}{
		{
			name:     "ptah-compat",
			target:   clirun.Compat,
			args:     []string{"migrate", "apply", "--allow-dirty", "--url", "{url}", "--dir", "{dirURL}"},
			exitCode: 1,
			want:     compatResumeRepair + "; ptah-compat has no repair verb, so run the repair with the ptah binary\n",
		},
		{
			name:   "ptah",
			target: clirun.Ptah,
			args: []string{"migrations", "up", "--allow-dirty", "--revision-format", "atlas",
				"--db-url", "{url}", "--migrations-dir", "{dir}"},
			exitCode: 2,
			want:     compatResumeRepair + "\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := compatRestructuredRevision(c)
			fill := strings.NewReplacer("{url}", target, "{dir}", dir, "{dirURL}", "file://"+filepath.ToSlash(dir))
			args := make([]string, 0, len(test.args))
			for _, arg := range test.args {
				args = append(args, fill.Replace(arg))
			}

			got := clirun.Run(c, test.target, clirun.Options{Timeout: time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())},
				args...)

			c.Assert(got.ExitCode, qt.Equals, test.exitCode, qt.Commentf("%s%s", got.Stdout, got.Stderr))
			c.Assert(got.Stderr, qt.Contains, test.want)
			c.Assert(heldColumns(c, target, "SELECT group_concat(name, ',') FROM "+
				"(SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name)"),
				qt.Equals, "atlas_schema_revisions,notes,pets")
			c.Assert(heldColumns(c, target, "SELECT applied || '/' || total FROM atlas_schema_revisions "+
				"WHERE version = '20260101000002'"), qt.Equals, "1/2")
		})
	}
}
