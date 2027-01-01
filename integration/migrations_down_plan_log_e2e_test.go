//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A derived rollback runs statements the migrator never sees, and moves the
// revision boundary all the same. The log is what is left of the versions it
// deleted, so a run recorded nothing would leave a database that reads exactly
// like one that was never at those versions (stokaro/ptah#3406).
func TestMigrationsDownPlanRecordsItsRollbackInTheLogE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dbURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	repoRoot := e2eRepoRoot(t)
	binaryPath := filepath.Join(t.TempDir(), "ptah")
	buildPtah(c, ctx, repoRoot, binaryPath)

	adminDB, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer adminDB.Close()
	testID := time.Now().UnixNano()
	targetDBName := fmt.Sprintf("ptah_down_plan_target_e2e_%d", testID)
	shadowDBName := fmt.Sprintf("ptah_down_plan_shadow_e2e_%d", testID)
	createE2EDatabase(c, ctx, adminDB, targetDBName)
	defer dropE2EDatabase(c, context.Background(), adminDB, targetDBName)
	createE2EDatabase(c, ctx, adminDB, shadowDBName)
	defer dropE2EDatabase(c, context.Background(), adminDB, shadowDBName)
	targetDBURL := replaceDatabaseName(c, dbURL, targetDBName)
	shadowDBURL := replaceDatabaseName(c, dbURL, shadowDBName)

	migrationsDir := writeDownPlanMigrations(c, t.TempDir())
	upOutput, err := runPtah(ctx, repoRoot, binaryPath,
		"migrations", "up", "--db-url", targetDBURL, "--migrations-dir", migrationsDir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", upOutput))

	downOutput, err := runPtah(ctx, repoRoot, binaryPath,
		"migrations", "down", "--plan",
		"--db-url", targetDBURL,
		"--shadow-db", shadowDBURL,
		"--migrations-dir", migrationsDir,
		"--target", "1",
		"--confirm")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", downOutput))

	logOutput, err := runPtah(ctx, repoRoot, binaryPath,
		"migrations", "log", "--db-url", targetDBURL, "--json")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", logOutput))
	attempts := decodeMigrationLogJSON(c, logOutput)
	c.Assert(attempts[0].Operation, qt.Equals, "down")
	c.Assert(attempts[0].Version, qt.Equals, int64(2))
	c.Assert(attempts[0].Outcome, qt.Equals, "rolled_back")
	// The control: the apply that put version 2 there is still recorded, so the
	// assertion above measures a rollback entry rather than any entry at all.
	c.Assert(attempts[1].Operation, qt.Equals, "up")
	c.Assert(attempts[1].Outcome, qt.Equals, "applied")
}

// The dev database records its replay in the tables with the default names, so
// each table the target keeps under a name of its own reads as one the rollback
// drops. A table left out of the plan is still there afterwards, with every
// entry it held (stokaro/ptah#8244).
func TestMigrationsDownPlanKeepsTheTablesOfANamedHistoryE2E(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		c := qt.New(t)
		checkNamedHistoryKept(c, sqliteScratchURL(c), sqliteScratchURL(c), "--migrations-table", "ops")
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		c := qt.New(t)
		checkNamedHistoryKept(c, postgresScratchDevURL(c, "named_history"), postgresScratchDevURL(c, "named_history_dev"),
			"--migrations-table", "ops")
	})
	t.Run("PostgreSQL, in a schema of its own", func(t *testing.T) {
		c := qt.New(t)
		checkNamedHistoryKept(c, postgresScratchDevURL(c, "named_history"), postgresScratchDevURL(c, "named_history_dev"),
			"--migrations-table", "ops", "--migrations-schema", "history")
	})
}

// A table of the user can have the name of the log in another schema, and the
// rollback drops it with the migration that created it.
func TestMigrationsDownPlanDropsATableNamedLikeTheLogE2E(t *testing.T) {
	c := qt.New(t)
	target, dev := postgresScratchDevURL(c, "named_history"), postgresScratchDevURL(c, "named_history_dev")
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "m"), 0o755), qt.IsNil)
	for name, text := range map[string]string{
		"0000000001_a.up.sql": "CREATE SCHEMA app;\n", "0000000001_a.down.sql": "DROP SCHEMA app;\n",
		"0000000002_b.up.sql":   "CREATE TABLE app.ops_log (id INTEGER PRIMARY KEY);\n",
		"0000000002_b.down.sql": "DROP TABLE app.ops_log;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, "m", name), []byte(text), 0o600), qt.IsNil)
	}
	flags := []string{"--db-url", target, "--migrations-dir", "m", "--migrations-table", "ops", "--migrations-schema", "history"}
	historyRun(c, clirun.Ptah, dir, slices.Concat([]string{"migrations", "up"}, flags)...)

	down := historyRun(c, clirun.Ptah, dir, slices.Concat([]string{"migrations", "down"}, flags,
		[]string{"--plan", "--shadow-db", dev, "--target", "1", "--confirm"})...)

	c.Assert(down, qt.Matches, `(?s).*DROP TABLE (IF EXISTS )?"app"\."ops_log".*`)
	c.Assert(down, qt.Not(qt.Contains), `"history"`)
}

// checkNamedHistoryKept applies two migrations and a repeatable one to target
// and rolls the second back by a derived plan. history are the flags that name
// the tables, the revision table ops among them.
func checkNamedHistoryKept(c *qt.C, target, dev string, history ...string) {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "m"), 0o755), qt.IsNil)
	for name, text := range map[string]string{
		"0000000001_a.up.sql": "CREATE TABLE users (id INTEGER PRIMARY KEY);\n", "0000000001_a.down.sql": "DROP TABLE users;\n",
		"0000000002_b.up.sql": "CREATE TABLE posts (id INTEGER PRIMARY KEY);\n", "0000000002_b.down.sql": "DROP TABLE posts;\n",
		"R__rows.sql": "UPDATE users SET id = id;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, "m", name), []byte(text), 0o600), qt.IsNil)
	}
	run := func(command string, args ...string) string {
		return historyRun(c, clirun.Ptah, dir, slices.Concat([]string{"migrations", command, "--db-url", target}, history, args)...)
	}
	run("up", "--migrations-dir", "m")
	// A rollback refuses a database that records a repeatable migration,
	// and asks to remove the row. The table that held it stays.
	c.Assert(os.Remove(filepath.Join(dir, "m", "R__rows.sql")), qt.IsNil)
	run("repair", "--migrations-dir", "m", "--repeatable", "rows", "--force")

	down := run("down", "--migrations-dir", "m", "--plan", "--shadow-db", dev, "--target", "1", "--confirm")

	c.Assert(down, qt.Contains, "Derived rollback plan")
	c.Assert(down, qt.Contains, `"posts"`)
	c.Assert(down, qt.Not(qt.Contains), "ops")
	c.Assert(down, qt.Not(qt.Contains), "The migration log lost")
	var recorded []migrationLogJSONAttempt
	for _, attempt := range decodeMigrationLogJSON(c, run("log", "--json")) {
		recorded = append(recorded, migrationLogJSONAttempt{Operation: attempt.Operation, Version: attempt.Version})
	}
	c.Assert(recorded, qt.Contains, migrationLogJSONAttempt{Operation: "up", Version: 1})
	c.Assert(recorded, qt.Contains, migrationLogJSONAttempt{Operation: "up", Version: 2})
	c.Assert(recorded, qt.Contains, migrationLogJSONAttempt{Operation: "down", Version: 2})
}

// migrationLogJSONAttempt is the shape of one attempt `ptah migrations log --json`
// publishes,
// read here rather than imported so the test measures the output an operator
// parses.
type migrationLogJSONAttempt struct {
	Operation string `json:"operation"`
	Version   int64  `json:"version"`
	Outcome   string `json:"outcome"`
}

func decodeMigrationLogJSON(c *qt.C, output string) []migrationLogJSONAttempt {
	c.Helper()
	var document struct {
		Attempts []migrationLogJSONAttempt `json:"attempts"`
	}
	c.Assert(json.Unmarshal([]byte(output), &document), qt.IsNil, qt.Commentf("%s", output))
	c.Assert(len(document.Attempts) >= 2, qt.IsTrue, qt.Commentf("%s", output))
	return document.Attempts
}

// writeDownPlanMigrations writes two migrations whose down bodies exist, so a
// rollback that ran them would succeed too: what distinguishes the derived path
// is that it never opens them.
func writeDownPlanMigrations(c *qt.C, dir string) string {
	c.Helper()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrations, 0755), qt.IsNil)
	files := map[string]string{
		"0000000000001_create_users.up.sql":   "CREATE TABLE users (id SERIAL PRIMARY KEY);\n",
		"0000000000001_create_users.down.sql": "DROP TABLE users;\n",
		"0000000000002_create_posts.up.sql":   "CREATE TABLE posts (id SERIAL PRIMARY KEY);\n",
		"0000000000002_create_posts.down.sql": "DROP TABLE posts;\n",
	}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(body), 0600), qt.IsNil)
	}
	return migrations
}
