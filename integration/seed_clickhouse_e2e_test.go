//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// clickHouseSeeds is a scratch database with an empty table widgets, a
// directory holding one seed file with text, and a run of `ptah seed` over the
// two with extra arguments.
func clickHouseSeeds(c *qt.C, serverURL, text string) (url string, write func(text string), seed func(args ...string) clirun.Result) {
	c.Helper()
	url = createdDevDialectDatabase(c, serverURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	rebuildExec(c, connectDevDialect(c, url), "CREATE TABLE widgets (id Int32) ENGINE = MergeTree ORDER BY id")
	dir := c.TempDir()
	write = func(text string) {
		c.Assert(os.WriteFile(filepath.Join(dir, "010_widgets.test.sql"), []byte(text), 0o600), qt.IsNil)
	}
	write(text)
	seed = func(args ...string) clirun.Result {
		return runPtahIn(c, append([]string{"seed", "--db-url", url, "--seeds-dir", dir, "--env", "test"}, args...)...)
	}
	return url, write, seed
}

// The rows of widgets, and the ledger's record of the one file.
const (
	clickHouseWidgets    = "SELECT toString(id) FROM widgets ORDER BY id"
	clickHouseSeedLedger = "SELECT concat(seed_path, ' ', env, ' ', toString(length(checksum)), ' ', toString(applied_at > now() - 3600)) FROM schema_seeds"
)

// TestSeedClickHouseForceKeepsOneRecordE2E applies one file three times. The
// second run skips it, so the recorded row reads back under its path, and the
// third one forces it. The ledger is a MergeTree table, whose key keeps no
// second row out, so the run deletes the record it replaces.
func TestSeedClickHouseForceKeepsOneRecordE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, _, seed := clickHouseSeeds(c, server.url, "INSERT INTO widgets VALUES (1);\n")

			first, second, forced := seed(), seed(), seed("--force")

			assertRunExited(c, first, 0)
			assertRunExited(c, second, 0)
			assertRunExited(c, forced, 0)
			c.Assert(first.Stdout, qt.Contains, "Applied seeds: 1\n")
			c.Assert(second.Stdout, qt.Contains, "Skipped seeds: 1\n")
			c.Assert(forced.Stdout, qt.Contains, "Applied seeds: 1\n")
			c.Assert(catalogReadBack(c, url, []string{clickHouseWidgets, clickHouseSeedLedger}), qt.DeepEquals,
				[][]string{{"1", "1"}, {"010_widgets.test.sql test 64 1"}})
		})
	}
}

// TestSeedClickHouseRefusesIdempotentE2E asks for the flag that rolls a file
// back to a savepoint, which ClickHouse does not have. The refusal comes before
// any statement of a file runs.
func TestSeedClickHouseRefusesIdempotentE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, _, seed := clickHouseSeeds(c, server.url, "INSERT INTO widgets VALUES (1);\n")

			refused := seed("--idempotent")

			assertRunExited(c, refused, 2)
			c.Assert(refused.Stderr, qt.Contains, "idempotent")
			c.Assert(catalogReadBack(c, url, []string{clickHouseWidgets}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// TestSeedClickHouseFailedFileLeavesItsRowsE2E runs a file whose second
// statement fails. ClickHouse has no transaction to undo the first one, and a
// file that did not finish is not recorded, so the next run executes the
// corrected file from its beginning and the row is there twice.
func TestSeedClickHouseFailedFileLeavesItsRowsE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, write, seed := clickHouseSeeds(c, server.url, "INSERT INTO widgets VALUES (1);\nINSERT INTO missing VALUES (2);\n")

			failed := seed()
			left := catalogReadBack(c, url, []string{clickHouseWidgets, clickHouseSeedLedger})
			write("INSERT INTO widgets VALUES (1);\nINSERT INTO widgets VALUES (2);\n")
			corrected := seed()

			assertRunExited(c, failed, 2)
			c.Assert(failed.Stderr, qt.Contains, "apply seed 010_widgets.test.sql")
			c.Assert(left, qt.DeepEquals, [][]string{{"1"}, {}})
			assertRunExited(c, corrected, 0)
			c.Assert(catalogReadBack(c, url, []string{clickHouseWidgets, clickHouseSeedLedger}), qt.DeepEquals,
				[][]string{{"1", "1", "2"}, {"010_widgets.test.sql test 64 1"}})
		})
	}
}
