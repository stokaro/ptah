//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// TestMigrationsGenerateCheckDestructiveNamesTheFlagE2E holds two tables in a
// SQLite database that the desired schema leaves out, and runs the shipped
// binary's migrations generate with --check-destructive. The refusal names
// the flag that allows the statements, the first DROP and why it is
// destructive, and how many more there are, and no file is written. The
// generator's option name, AllowDestructive, is not in it
// (stokaro/ptah#7249). With --allow-destructive the same run writes the
// migration.
func TestMigrationsGenerateCheckDestructiveNamesTheFlagE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	target := sqliteScratchURL(c)
	held := writeDeclaredSchema(c, "CREATE TABLE audit (id INTEGER PRIMARY KEY);\n"+
		"CREATE TABLE notes (id INTEGER PRIMARY KEY);\nCREATE TABLE kept (id INTEGER PRIMARY KEY);\n")
	desired := writeDeclaredSchema(c, "CREATE TABLE kept (id INTEGER PRIMARY KEY);\n")
	created, createdStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", target, "--schema-file", held, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", created, createdStderr))

	refused := c.TempDir()
	stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "generate",
		"--db-url", target, "--schema-file", desired, "--migrations-dir", refused, "--name", "drop", "--check-destructive")
	refusedFiles, readErr := os.ReadDir(refused)

	c.Assert(exitStatusOf(c, err), qt.Equals, 2, qt.Commentf("stdout:\n%s", stdout))
	c.Assert(stderr, qt.Equals, "error: the generated migration holds destructive statements, and --check-destructive refuses them; "+
		"rerun with --allow-destructive after review: DROP TABLE \"audit\" (DROP TABLE removes the table and all rows), and 1 more\n")
	c.Assert(readErr, qt.IsNil)
	c.Assert(refusedFiles, qt.HasLen, 0)

	allowed := c.TempDir()
	written, writtenStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "generate",
		"--db-url", target, "--schema-file", desired, "--migrations-dir", allowed, "--name", "drop",
		"--check-destructive", "--allow-destructive")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", written, writtenStderr))
	up := migrationFile(c, allowed, "*_drop.up.sql")
	c.Assert(readText(c, up), qt.Contains, `DROP TABLE "audit";`)
}
