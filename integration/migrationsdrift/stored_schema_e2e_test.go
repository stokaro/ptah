//go:build integration

package migrationsdrift_test

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/ociregistrytest"
	"ptah.run/migration/migrator"
)

// These tests compare a database with a schema that `migrations push
// --store-schemas` stored. The evidence for a stored schema is the replay it
// stands for: on one database both give the same report, for a match and for a
// drift, on a history that uses what the engine has.

type storedHistory struct {
	engine     driftEngine
	migrations map[string]string
	// drift changes the database outside the history.
	drift string
}

var storedHistories = []storedHistory{
	{engine: postgresDrift, drift: "ALTER TABLE app.accounts ALTER COLUMN note DROP DEFAULT", migrations: map[string]string{
		"0000000001_accounts.up.sql": `CREATE SCHEMA app;
CREATE TYPE app.state AS ENUM ('open', 'closed');
CREATE TABLE app.accounts (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  state app.state NOT NULL DEFAULT 'open',
  note TEXT DEFAULT 'none',
  total NUMERIC(10, 2) CHECK (total >= 0),
  doubled NUMERIC GENERATED ALWAYS AS (total * 2) STORED
);
COMMENT ON TABLE app.accounts IS 'customer accounts';
CREATE VIEW app.open_accounts AS SELECT id, note FROM app.accounts WHERE state = 'open';
`,
		"0000000002_touch.up.sql": `CREATE FUNCTION app.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.note := 'touched'; RETURN NEW; END; $$;
CREATE TRIGGER accounts_touch BEFORE UPDATE ON app.accounts FOR EACH ROW EXECUTE FUNCTION app.touch();
ALTER TABLE app.accounts ENABLE ROW LEVEL SECURITY;
CREATE POLICY everyone ON app.accounts USING (true);
GRANT SELECT ON app.accounts TO PUBLIC;
`,
		"0000000003_closed.up.sql": "CREATE INDEX accounts_closed ON app.accounts (id) WHERE state = 'closed';\n",
	}},
	{engine: mysqlDrift, drift: "ALTER TABLE accounts ALTER COLUMN note DROP DEFAULT", migrations: map[string]string{
		"0000000001_accounts.up.sql": `CREATE TABLE accounts (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  state ENUM('open', 'closed') NOT NULL DEFAULT 'open',
  note VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT 'none',
  total DECIMAL(10, 2),
  doubled DECIMAL(11, 2) AS (total * 2) STORED,
  CONSTRAINT total_positive CHECK (total >= 0)
) COMMENT 'customer accounts';
`,
		"0000000002_entries.up.sql": `CREATE TABLE entries (
  id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  account BIGINT UNSIGNED NOT NULL,
  CONSTRAINT entries_account FOREIGN KEY (account) REFERENCES accounts (id) ON DELETE CASCADE
);
`,
		"0000000003_open.up.sql": "-- +ptah no_transaction\nCREATE VIEW open_accounts AS SELECT id, note FROM accounts WHERE state = 'open';\n",
	}},
}

// publish pushes the history with its stored schemas, and returns the
// reference of the artifact.
func (h storedHistory) publish(c *qt.C, run driftRun, extra ...string) string {
	c.Helper()
	dir := c.TempDir()
	for name, content := range h.migrations {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
		down := strings.Replace(name, ".up.sql", ".down.sql", 1)
		c.Assert(os.WriteFile(filepath.Join(dir, down), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	}
	reference := ociregistrytest.Start(c, "app/migrations").Reference("v1")
	args := append([]string{"migrations", "push", reference, "--plain-http", "--migrations-dir", dir}, extra...)
	pushed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, args...)
	c.Assert(pushed.ExitCode, qt.Equals, 0, qt.Commentf("%s", pushed.Stderr))
	c.Assert(run.scalar(c, run.shadow, run.engine.tables), qt.Equals, 0)
	return reference
}

func (r driftRun) storing() []string {
	return []string{"--store-schemas", "--shadow-db", r.shadow, "--trust-replay-sql"}
}

// up applies reference to the target up to version, and checks for drift
// first.
func (r driftRun) up(c *qt.C, reference, version string, extra ...string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, append([]string{
		"migrations", "up", "--db-url", r.target, "--migrations-dir", reference, "--plain-http", "--to-version", version,
	}, extra...)...)
}

// compared returns the report of a run with the stored schema and the report of
// a replay, which the exit status of both agrees with.
func (r driftRun) compared(c *qt.C, reference string, exitCode int) (stored, replayed map[string]any) {
	c.Helper()
	base := []string{"migrations", "drift", "--db-url", r.target, "--migrations-dir", reference, "--plain-http", "--format=json"}
	replay := []string{"--shadow-db", r.shadow, "--trust-replay-sql"}
	reports := make([]map[string]any, 2)
	for i, args := range [][]string{base, append(slices.Clip(base), replay...)} {
		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, args...)
		c.Assert(result.ExitCode, qt.Equals, exitCode, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
		c.Assert(json.Unmarshal([]byte(result.Stdout), &reports[i]), qt.IsNil, qt.Commentf("%s", result.Stdout))
	}
	return reports[0], reports[1]
}

// expectedSchema takes the field that says where the schema came from out of a
// report.
func expectedSchema(c *qt.C, report map[string]any) any {
	c.Helper()
	check, ok := report["check"].(map[string]any)
	c.Assert(ok, qt.IsTrue)
	source := check["expected_schema"]
	delete(check, "expected_schema")
	return source
}

func TestStoredSchemaE2E_ReportsWhatAReplayReports(t *testing.T) {
	for _, history := range storedHistories {
		t.Run(history.engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := emptyDriftRun(c, history.engine)
			reference := history.publish(c, run, run.storing()...)
			for _, version := range []string{"1", "2", "3"} {
				applied := run.up(c, reference, version, "--check-drift")
				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
				c.Assert(applied.Stdout, qt.Contains, "Expected schema: stored with the migration directory\n")

				stored, replayed := run.compared(c, reference, 0)

				c.Assert(expectedSchema(c, stored), qt.Equals, "stored")
				c.Assert(expectedSchema(c, replayed), qt.Equals, "replayed")
				c.Assert(stored, qt.DeepEquals, replayed)
			}

			run.exec(c, history.drift)
			stored, replayed := run.compared(c, reference, 1)

			c.Assert(expectedSchema(c, stored), qt.Equals, "stored")
			c.Assert(expectedSchema(c, replayed), qt.Equals, "replayed")
			c.Assert(stored, qt.DeepEquals, replayed)
			c.Assert(stored["statements"], qt.HasLen, 1)
			refused := run.up(c, reference, "3", "--check-drift")
			c.Assert(refused.ExitCode, qt.Equals, 1)
		})
	}
}

// Where no stored schema stands for the history of the database, the check
// asks for the shadow database and reports nothing.
func TestStoredSchemaE2E_AsksForAShadowDatabase(t *testing.T) {
	c := qt.New(t)
	history := storedHistories[0]
	run := emptyDriftRun(c, history.engine)
	stored := history.publish(c, run, run.storing()...)
	c.Assert(run.up(c, stored, "3").ExitCode, qt.Equals, 0)
	edited := history
	edited.migrations = maps.Clone(history.migrations)
	edited.migrations["0000000004_later.up.sql"] = "CREATE TABLE app.later (id INT);\n"
	later := edited.publish(c, run)
	later4 := edited.publish(c, run, run.storing()...)

	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "nothing is stored", args: []string{"--migrations-dir", later}, want: "--shadow-db is required: .*; the migration directory has no stored schemas"},
		{
			name: "other schemas are compared", args: []string{"--migrations-dir", stored, "--db-url", run.target + "&search_path=app"},
			want: "--shadow-db is required: .*; its stored schemas cover every schema, and this check compares the schema app",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				append([]string{"migrations", "drift", "--db-url", run.target, "--plain-http"}, test.args...)...)
			c.Assert(result.ExitCode, qt.Equals, 2)
			c.Assert(result.Stdout, qt.Equals, "")
			c.Assert(result.Stderr, qt.Matches, "(?s).*"+test.want+"\n")
		})
	}

	// A later push of the directory stores the same schema for the versions
	// the database has.
	report, _ := run.compared(c, later4, 0)
	c.Assert(expectedSchema(c, report), qt.Equals, "stored")
	c.Assert(report["pending"], qt.DeepEquals, []any{"4"})

	// The revision row says that another file ran.
	run.exec(c, "UPDATE schema_migrations SET checksum = 'other' WHERE version = 2")
	unable, _ := run.compared(c, later4, 2)
	check, _ := unable["check"].(map[string]any)
	c.Assert(check["outcome"], qt.Equals, string(migrator.DriftUnable))
	c.Assert(check["reason"], qt.Equals, migrator.UnreplayableChanged)
}

// A database that ran every file and one that a checkpoint bootstrapped both
// have a stored schema.
func TestStoredSchemaE2E_StoresBothHistoriesOfACheckpoint(t *testing.T) {
	c := qt.New(t)
	history := storedHistory{engine: postgresDrift, migrations: map[string]string{
		"0000000001_a.up.sql": "CREATE TABLE a (id INT);\n",
		"0000000002_b.up.sql": "CREATE TABLE b (id INT);\n",
	}}
	old := emptyDriftRun(c, history.engine)
	before := history.publish(c, old)
	c.Assert(old.up(c, before, "2").ExitCode, qt.Equals, 0)
	history.migrations["0000000003_all.checkpoint.up.sql"] = "CREATE TABLE a (id INT);\nCREATE TABLE b (id INT);\n"
	history.migrations["0000000004_c.up.sql"] = "CREATE TABLE c (id INT);\n"
	fresh := emptyDriftRun(c, history.engine)
	reference := history.publish(c, fresh, fresh.storing()...)

	for _, run := range []driftRun{old, fresh} {
		applied := run.up(c, reference, "4")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
		stored, replayed := run.compared(c, reference, 0)
		c.Assert(expectedSchema(c, stored), qt.Equals, "stored")
		c.Assert(expectedSchema(c, replayed), qt.Equals, "replayed")
		c.Assert(stored, qt.DeepEquals, replayed)
	}
}
