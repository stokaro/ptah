//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A ptah-compat refusal or hint that names a `ptah migrations` command names
// one the ptah binary runs, as printed, over the state ptah-compat left. Each
// test reads the command out of what ptah-compat printed, runs it with ptah,
// and reads the database back. The connection and the directory reach ptah
// through PTAH_DB_URL and PTAH_MIGRATIONS_DIR, so the arguments are exactly
// the quoted ones.

// quotedPtahCommand matches a quoted `ptah migrations` command and captures
// the arguments after the binary.
var quotedPtahCommand = regexp.MustCompile(`'ptah (migrations [^']*)'`)

// namedPtahArgs is the first `ptah migrations` command text quotes, as the
// arguments after the binary, with <identity> replaced by identity.
func namedPtahArgs(c *qt.C, text, identity string) []string {
	c.Helper()
	match := quotedPtahCommand.FindStringSubmatch(text)
	c.Assert(match, qt.HasLen, 2, qt.Commentf("%s", text))
	return strings.Fields(strings.ReplaceAll(match[1], "<identity>", identity))
}

// runNamedPtah runs ptah with args over the database at target and the
// directory dir, requires it to succeed, and returns its standard output.
func runNamedPtah(c *qt.C, target, dir string, args []string) string {
	c.Helper()
	env := append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_DB_URL="+target, "PTAH_MIGRATIONS_DIR="+dir)
	got := clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute, Env: env}, args...)
	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%v\n%s%s", args, got.Stdout, got.Stderr))
	return got.Stdout
}

// compatNamedRepairOptions runs ptah-compat with no PTAH_* variable.
func compatNamedRepairOptions(env ...string) clirun.Options {
	return clirun.Options{Timeout: time.Minute, Env: append(clirun.WithoutPtahVariables(os.Environ()), env...)}
}

// compatHashedDirectory writes files into a new directory and hashes it with
// ptah-compat. It returns the directory and its file URL.
func compatHashedDirectory(c *qt.C, files map[string]string) (dir, dirURL string) {
	c.Helper()
	dir = c.TempDir()
	writeFiles(c, dir, files)
	dirURL = "file://" + filepath.ToSlash(dir)
	rehashCompatDirectory(c, dirURL)
	return dir, dirURL
}

// rehashCompatDirectory hashes the directory at dirURL again.
func rehashCompatDirectory(c *qt.C, dirURL string) {
	c.Helper()
	hashed := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(), "migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
}

// compatHeldTables is every table of a SQLite database, comma-separated in name
// order.
const compatHeldTables = "SELECT COALESCE(group_concat(name, ','), '') FROM " +
	"(SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name)"

// TestCompatResumeRefusalNamesARepairThatRunsAsPrintedE2E resumes a revision
// whose file changed after a run without a transaction failed in it. The
// repair ptah-compat names records the migration applied, after which
// ptah-compat has nothing left to apply.
func TestCompatResumeRefusalNamesARepairThatRunsAsPrintedE2E(t *testing.T) {
	c := qt.New(t)
	target, dir := compatRestructuredRevision(c)
	dirURL := "file://" + filepath.ToSlash(dir)
	refused := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "apply", "--allow-dirty", "--url", target, "--dir", dirURL)
	c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
	args := namedPtahArgs(c, refused.Stderr, "")
	c.Assert(args, qt.DeepEquals, []string{
		"migrations", "repair", "--version", "20260101000002", "--force", "--revision-format", "atlas",
	})

	runNamedPtah(c, target, dir, args)

	c.Assert(heldColumns(c, target, "SELECT applied || '/' || total || ':' || COALESCE(error, '') "+
		"FROM atlas_schema_revisions WHERE version = '20260101000002'"), qt.Equals, "3/3:")
	applied := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout, qt.Contains, "No migration files to execute")
}

// TestCompatRepeatableRollbackRefusalNamesARepairThatRunsAsPrintedE2E rolls
// back a database whose record of repeatable migrations ptah-compat wrote. The
// operator drops the view the repeatable migration created, as the refusal
// says. The repair it names, for the identity it names, reads R__v1.sql as the
// repeatable migration it is and removes the row although the file is still in
// the directory. The rollback then runs, and the next apply, over a database
// holding nothing but the two empty bookkeeping tables, applies version 1 and
// runs R__v1.sql again.
func TestCompatRepeatableRollbackRefusalNamesARepairThatRunsAsPrintedE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir, dirURL := compatHashedDirectory(c, map[string]string{
		"1_notes.sql":      "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
		"1_notes.down.sql": "DROP TABLE notes;\n",
		"R__v1.sql":        "CREATE VIEW v_notes AS SELECT id FROM notes;\n",
	})
	applied := clirun.Run(c, clirun.Compat, compatNamedRepairOptions("PTAH_ATLAS_REPEATABLE_MIGRATIONS=1"),
		"migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
	refused := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "down", "--url", target, "--dir", dirURL)
	c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "after you drop what they created, remove their rows from "+
		"\"atlas_schema_revisions_repeatable\" with 'ptah migrations repair --repeatable <identity> --force "+
		"--dir-format atlas --revision-format atlas' and roll back again, or roll forward with a new migration "+
		"instead; ptah-compat has no repair verb, so run the repair with the ptah binary\n")
	_, err := connectDevDialect(c, target).ExecContext(c.Context(), "DROP VIEW v_notes")
	c.Assert(err, qt.IsNil)

	repaired := runNamedPtah(c, target, dir, namedPtahArgs(c, refused.Stderr, "v1"))

	c.Assert(repaired, qt.Equals, "Removed the record of repeatable migration v1, state applied; its file is still "+
		"in the directory, and the next up run executes it as new; no migration SQL ran\n")
	c.Assert(heldColumns(c, target, "SELECT count(*) FROM atlas_schema_revisions_repeatable"), qt.Equals, "0")
	rolledBack := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "down", "--url", target, "--dir", dirURL)
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", rolledBack.Stdout, rolledBack.Stderr))
	c.Assert(heldColumns(c, target, "SELECT count(*) FROM atlas_schema_revisions"), qt.Equals, "0")
	c.Assert(heldColumns(c, target, compatHeldTables), qt.Equals,
		"atlas_schema_revisions,atlas_schema_revisions_repeatable")
	reapplied := clirun.Run(c, clirun.Compat, compatNamedRepairOptions("PTAH_ATLAS_REPEATABLE_MIGRATIONS=1"),
		"migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(reapplied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", reapplied.Stdout, reapplied.Stderr))
	c.Assert(heldColumns(c, target, "SELECT group_concat(version, ',') FROM atlas_schema_revisions"), qt.Equals, "1")
	c.Assert(heldColumns(c, target, "SELECT group_concat(identity || ':' || state, ',') "+
		"FROM atlas_schema_revisions_repeatable"), qt.Equals, "v1:applied")
	c.Assert(heldColumns(c, target, "SELECT count(*) FROM sqlite_master WHERE type = 'view' AND name = 'v_notes'"),
		qt.Equals, "1")
}

// TestCompatOrphanedRepeatableRefusalNamesARepairThatRunsAsPrintedE2E applies
// a directory whose repeatable migration failed and whose file is then gone.
// The repair the refusal names removes the row, and the next apply runs.
func TestCompatOrphanedRepeatableRefusalNamesARepairThatRunsAsPrintedE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir, dirURL := compatHashedDirectory(c, map[string]string{
		"1_notes.sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
		"R__v1.sql":   "THIS IS NOT SQL;\n",
	})
	repeatables := compatNamedRepairOptions("PTAH_ATLAS_REPEATABLE_MIGRATIONS=1")
	failed := clirun.Run(c, clirun.Compat, repeatables, "migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(failed.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", failed.Stdout, failed.Stderr))
	c.Assert(os.Remove(filepath.Join(dir, "R__v1.sql")), qt.IsNil)
	rehashCompatDirectory(c, dirURL)
	refused := clirun.Run(c, clirun.Compat, repeatables, "migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "with 'ptah migrations repair --repeatable v1 --dir-format atlas "+
		"--revision-format atlas'; ptah-compat has no repair verb, so run the repair with the ptah binary\n")

	runNamedPtah(c, target, dir, namedPtahArgs(c, refused.Stderr, ""))

	c.Assert(heldColumns(c, target, "SELECT count(*) FROM atlas_schema_revisions_repeatable"), qt.Equals, "0")
	applied := clirun.Run(c, clirun.Compat, repeatables, "migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
}

// compatStoppedRollback applies a one-version directory whose down file runs
// without a transaction and fails in its second statement, rolls it back so
// the rollback stops there, then fixes that statement and hashes the
// directory again. It returns the database, the directory and its file URL.
func compatStoppedRollback(c *qt.C) (target, dir, dirURL string) {
	c.Helper()
	target = sqliteScratchURL(c)
	dir, dirURL = compatHashedDirectory(c, map[string]string{
		"1_pets.sql":      "CREATE TABLE pets (id INTEGER PRIMARY KEY);\nCREATE TABLE toys (id INTEGER PRIMARY KEY);\n",
		"1_pets.down.sql": "-- atlas:txmode none\n\nDROP TABLE toys;\nDROP TABLE missing;\n",
	})
	applied := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "apply", "--url", target, "--dir", dirURL)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
	stopped := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
		"migrate", "down", "--url", target, "--dir", dirURL)
	c.Assert(stopped.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", stopped.Stdout, stopped.Stderr))
	writeFiles(c, dir, map[string]string{"1_pets.down.sql": "-- atlas:txmode none\n\nDROP TABLE toys;\nDROP TABLE pets;\n"})
	rehashCompatDirectory(c, dirURL)
	return target, dir, dirURL
}

// TestCompatRollbackHintNamesARepairThatRunsAsPrintedE2E rolls back over the
// revision a stopped rollback left, on each path. Each prints the resume, and
// the resume, run as printed, finishes the rollback and removes the revision.
func TestCompatRollbackHintNamesARepairThatRunsAsPrintedE2E(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "forwarded"},
		{name: "with --format", args: []string{"--format", compatDownFormat}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir, dirURL := compatStoppedRollback(c)
			refused := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
				append([]string{"migrate", "down", "--url", target, "--dir", dirURL}, test.args...)...)
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Contains, "\nThis rollback stopped after 1 of 2 down statements. Run "+
				"'ptah migrations repair --version 1 --resume-from 2 --revision-format atlas' to run the remaining "+
				"down statements and remove the revision; ptah-compat has no repair verb, so run the ptah "+
				"migrations commands with the ptah binary.\n")

			runNamedPtah(c, target, dir, namedPtahArgs(c, refused.Stderr, ""))

			c.Assert(heldColumns(c, target, compatHeldTables), qt.Equals, "atlas_schema_revisions")
			c.Assert(heldColumns(c, target, "SELECT count(*) FROM atlas_schema_revisions"), qt.Equals, "0")
		})
	}
}

// TestCompatRollbackHintNamesTheCompatRetryE2E rolls back over the revision
// a run left that failed in its first statement outside a transaction, on
// each path. Each names the ptah-compat retry and no ptah command, and the
// retry, given the run's connection flags, applies the fixed file.
func TestCompatRollbackHintNamesTheCompatRetryE2E(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "forwarded"},
		{name: "with --format", args: []string{"--format", compatDownFormat}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqliteScratchURL(c)
			dir, dirURL := compatHashedDirectory(c, map[string]string{
				"1_notes.sql":      "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
				"1_notes.down.sql": "DROP TABLE notes;\n",
				"2_toys.sql": "-- atlas:txmode none\n\nINSERT INTO missing VALUES (1);\n" +
					"CREATE TABLE toys (id INTEGER PRIMARY KEY);\n",
				"2_toys.down.sql": "DROP TABLE toys;\n",
			})
			failed := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
				"migrate", "apply", "--url", target, "--dir", dirURL)
			c.Assert(failed.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", failed.Stdout, failed.Stderr))
			refused := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
				append([]string{"migrate", "down", "--url", target, "--dir", dirURL}, test.args...)...)
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Contains, "\nNo statement of this migration reached the database. Run "+
				"'ptah-compat migrate apply --allow-dirty' to apply it.\n")
			c.Assert(refused.Stderr, qt.Not(qt.Contains), "'ptah migrations")
			writeFiles(c, dir, map[string]string{
				"2_toys.sql": "-- atlas:txmode none\n\nCREATE TABLE missing (id INTEGER);\n" +
					"CREATE TABLE toys (id INTEGER PRIMARY KEY);\n",
			})
			rehashCompatDirectory(c, dirURL)

			retried := clirun.Run(c, clirun.Compat, compatNamedRepairOptions(),
				"migrate", "apply", "--allow-dirty", "--url", target, "--dir", dirURL)

			c.Assert(retried.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", retried.Stdout, retried.Stderr))
			c.Assert(heldColumns(c, target, compatHeldTables), qt.Equals, "atlas_schema_revisions,missing,notes,toys")
			c.Assert(heldColumns(c, target, "SELECT applied || '/' || total FROM atlas_schema_revisions "+
				"WHERE version = '2'"), qt.Equals, "2/2")
		})
	}
}
