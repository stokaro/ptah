//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// retainedProfileRun is what a verb under test is given: a target the history
// in dir was applied to, a database that holds the history's table and records
// no migration, a dev database reached as a user whose settings profile the
// provider fixes, the same history as an Atlas directory, and a schema file
// that declares one column more than the history builds.
type retainedProfileRun struct {
	target      string
	unversioned string
	dev         string
	dir         string
	atlasDir    string
	schema      string
}

// retainedProfileVerbs are the native verbs that replay a history or load SQL
// on a dev or shadow database.
var retainedProfileVerbs = []struct {
	name string
	args func(run retainedProfileRun) []string
}{
	{"migrations checkpoint", func(run retainedProfileRun) []string {
		return []string{"migrations", "checkpoint", "--migrations-dir", run.dir, "--shadow-db", run.dev, "--dry-run"}
	}},
	{"migrations baseline", func(run retainedProfileRun) []string {
		return []string{"migrations", "baseline", "--db-url", run.unversioned, "--migrations-dir", run.dir, "--shadow-db", run.dev}
	}},
	{"migrations drift", func(run retainedProfileRun) []string {
		return []string{"migrations", "drift", "--db-url", run.target, "--migrations-dir", run.dir, "--shadow-db", run.dev}
	}},
	{"migrations up", func(run retainedProfileRun) []string {
		return []string{"migrations", "up", "--db-url", run.target, "--migrations-dir", run.dir, "--check-drift", "--shadow-db", run.dev}
	}},
	{"migrations down", func(run retainedProfileRun) []string {
		return []string{"migrations", "down", "--db-url", run.target, "--migrations-dir", run.dir, "--target", "0", "--confirm", "--shadow-db", run.dev}
	}},
	{"migrations lint", func(run retainedProfileRun) []string {
		return []string{"migrations", "lint", "--dir", run.dir, "--dev-url", run.dev}
	}},
	{"migrations validate", func(run retainedProfileRun) []string {
		return []string{"migrations", "validate", "--dir", run.dir, "--dev-url", run.dev}
	}},
	{"migrations generate, replay", func(run retainedProfileRun) []string {
		return []string{"migrations", "generate", "--migrations-dir", run.dir, "--schema-file", run.schema, "--replay", "--dev-url", run.dev}
	}},
	{"schema apply", func(run retainedProfileRun) []string {
		return []string{"schema", "apply", "--db-url", run.target, "--schema-file", run.schema, "--dev-url", run.dev, "--auto-approve"}
	}},
	{"schema diff", func(run retainedProfileRun) []string {
		return []string{"schema", "diff", "--from", "file://" + run.atlasDir, "--to", "file://" + run.schema, "--dev-url", run.dev}
	}},
	{"schema inspect", func(run retainedProfileRun) []string {
		return []string{"schema", "inspect", "--migrations-dir", run.atlasDir, "--dev-url", run.dev, "--format", "sql"}
	}},
}

// retainedProfileRemedy is the flag a refusal of the replay guard names, with
// its value.
var retainedProfileRemedy = regexp.MustCompile(`--retain-clickhouse-profile-setting \S+`)

// TestEveryReplayKeepsAChosenProfileSettingE2E runs each verb that replays on
// a dev database whose user has a settings profile the provider fixes. The
// guard refuses the session, because the replay would run under settings the
// history does not state, and names the flag that keeps them. With the flag as
// the refusal spells it, the verb runs and says which values it kept. A verb
// that lacks the flag leaves its user with a refusal nothing they control can
// lift.
func TestEveryReplayKeepsAChosenProfileSettingE2E(t *testing.T) {
	const (
		table = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id"
		wider = "CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;\n"
	)
	for _, verb := range retainedProfileVerbs {
		t.Run(verb.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
			dev := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
			run := retainedProfileRun{
				target:      createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath),
				unversioned: createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath),
				atlasDir:    writeHashedAtlasHistory(c, table),
				dev:         profileUser(c, adminURL, dev, "http_send_timeout = 180 READONLY, distributed_ddl_output_mode = 'throw_only_active' READONLY"),
				dir:         c.TempDir(),
				schema:      filepath.Join(c.TempDir(), "schema.sql"),
			}
			admin := connectDevDialect(c, adminURL)
			for _, grant := range []string{"SHOW DATABASES, SHOW TABLES ON *.*", "SELECT ON system.merge_tree_settings"} {
				_, err := admin.ExecContext(c.Context(), "GRANT "+grant+" TO ptah_"+databaseNameOf(c, dev))
				c.Assert(err, qt.IsNil)
			}
			_, err := connectDevDialect(c, run.unversioned).ExecContext(c.Context(), table)
			c.Assert(err, qt.IsNil)
			for name, body := range map[string]string{
				filepath.Join(run.dir, "0000000001_t.up.sql"):   table + ";\n",
				filepath.Join(run.dir, "0000000001_t.down.sql"): "DROP TABLE t;\n",
				run.schema: wider,
			} {
				c.Assert(os.WriteFile(name, []byte(body), 0o600), qt.IsNil)
			}
			hashed := runPtahIn(c, "migrations", "hash", "--dir", run.dir)
			c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))
			applied := runPtahIn(c, "migrations", "up", "--db-url", run.target, "--migrations-dir", run.dir)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))

			refused := runPtahIn(c, verb.args(run)...)
			remedy := strings.Fields(retainedProfileRemedy.FindString(refused.Stdout + refused.Stderr))
			kept := runPtahIn(c, slices.Concat(verb.args(run), remedy)...)

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stdout+refused.Stderr, qt.Contains, `http_send_timeout = "180"`, historyComment(refused))
			c.Assert(remedy, qt.DeepEquals, []string{"--retain-clickhouse-profile-setting", "http_send_timeout,distributed_ddl_output_mode"},
				historyComment(refused))
			c.Assert(kept.ExitCode, qt.Equals, 0, historyComment(kept))
			c.Assert(kept.Stderr, qt.Contains, "warning: the ClickHouse replay keeps settings of its user's profile: "+
				`http_send_timeout = "180", distributed_ddl_output_mode = "throw_only_active"`, historyComment(kept))
			c.Assert(strings.Count(kept.Stderr, "the ClickHouse replay keeps"), qt.Equals, 1, historyComment(kept))
			c.Assert(catalogReadBack(c, adminURL, []string{
				"SELECT name FROM system.tables WHERE database = '" + databaseNameOf(c, dev) + "'",
			}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// The compatibility surface registers no flag the community binary lacks, so
// its refusal of the same session does not send its user to one.
func TestACompatReplayNamesNoNativeFlagE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	dev := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	account := profileUser(c, adminURL, dev, "http_send_timeout = 180 READONLY")
	dir := writeHashedAtlasHistory(c, "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id")

	got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
		"migrate", "checkpoint", "--dir", "file://"+dir, "--dev-url", account)

	c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, `http_send_timeout = "180"`)
	c.Assert(got.Stdout+got.Stderr, qt.Not(qt.Contains), "retain-clickhouse-profile-setting")
}
