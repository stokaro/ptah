//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// shadowProbeHistory declares an enum and a composite type that a column and
// a function both use. Comparing it on the shadow database makes the probes
// create temporary tables and routines over both types.
const shadowProbeHistory = `CREATE TYPE mood AS ENUM ('happy', 'sad');
CREATE TYPE pair AS (a integer, b text);
CREATE TABLE people (id integer PRIMARY KEY, mood mood, p pair);
CREATE FUNCTION mood_label(m mood, p pair) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT m::text || p.b';
`

// shadowProbeRuns is how many times the test generates in a row. A probe
// object left behind lasts until another session is given the same temporary
// schema, so stokaro/ptah#6735 saw the failure on some runs and not others.
// With the fix, the probe drops what it created inside its own transaction,
// and either half of that taken away fails the first run: measured with each
// half disabled, run 0 failed with 2BP01. The runs after the first check
// that a run leaves the shadow clean for the next one, which two more runs
// show as well as more would, at about 12 seconds a run.
const shadowProbeRuns = 3

// TestShadowReplayLeavesNoProbeObjectsE2E runs `migrations generate
// --shadow-db` on YugabyteDB again and again over the same history, and reads
// the shadow database back after each run: the run succeeds, and the shadow
// holds no temporary object and none of the history's types. YugabyteDB keeps
// a probe's temporary table past the probe's rollback, and the probe table's
// column of type mood made the cleanup after the replay fail with `cannot drop
// type mood because other objects depend on it` (SQLSTATE 2BP01); the next
// run then found the shadow not clean.
func TestShadowReplayLeavesNoProbeObjectsE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 15*time.Minute)
	defer cancel()
	adminURL := dbtarget.URL(c, dbtarget.YugabyteDB)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	suffix := time.Now().UnixNano()
	databases := make(map[string]string)
	for _, role := range []string{"target", "shadow"} {
		name := fmt.Sprintf("ptah_shadow_probe_%s_%d", role, suffix)
		createE2EDatabase(c, ctx, admin, name)
		c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, name) })
		databases[role] = replaceDatabaseName(c, adminURL, name)
	}
	dir := c.TempDir()
	history := filepath.Join(dir, "history")
	c.Assert(os.MkdirAll(history, 0o750), qt.IsNil)
	writeReplayCleanupMigration(c, history, "0000000001_types", shadowProbeHistory,
		"DROP FUNCTION mood_label(mood, pair);\nDROP TABLE people;\nDROP TYPE pair;\nDROP TYPE mood;\n")
	desired := filepath.Join(dir, "desired.sql")
	c.Assert(os.WriteFile(desired, []byte(shadowProbeHistory+"CREATE TABLE extra (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	up := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"migrations", "up", "--db-url", databases["target"], "--migrations-dir", history)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	shadow, err := sql.Open("pgx", postgresFamilyDriverURL(c, databases["shadow"]))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(shadow.Close(), qt.IsNil) })

	for run := range shadowProbeRuns {
		// Each run plans from the history alone: the migration a run writes
		// goes to a directory of its own.
		migrations := filepath.Join(dir, fmt.Sprintf("run-%02d", run))
		c.Assert(os.CopyFS(migrations, os.DirFS(history)), qt.IsNil)

		generate := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
			"migrations", "generate", "--db-url", databases["target"], "--schema-file", desired,
			"--migrations-dir", migrations, "--shadow-db", databases["shadow"], "--trust-replay-sql", "--name", "extra")

		c.Assert(generate.ExitCode, qt.Equals, 0,
			qt.Commentf("run %d\nstdout:\n%s\nstderr:\n%s", run, generate.Stdout, generate.Stderr))
		var left int
		c.Assert(shadow.QueryRowContext(ctx, `
			SELECT (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			        WHERE n.nspname LIKE 'pg\_temp\_%')
				+ (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
				   WHERE n.nspname LIKE 'pg\_temp\_%')
				+ (SELECT count(*) FROM pg_type WHERE typname IN ('mood', 'pair'))`,
		).Scan(&left), qt.IsNil)
		c.Assert(left, qt.Equals, 0, qt.Commentf("run %d", run))
	}
}
