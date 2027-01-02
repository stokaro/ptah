//go:build integration

package integration_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// clickHouseLines are the oldest and the newest release line the contour runs.
var clickHouseLines = []struct {
	name   string
	engine dbtarget.Engine
	// resetsDev reports a line whose dev database a run can reset, which
	// needs CHECK GRANT.
	resetsDev bool
}{
	{name: "24.10", engine: dbtarget.ClickHouse2410},
	{name: "26.12", engine: dbtarget.ClickHouse, resetsDev: true},
}

// serverObjectRun is one test's database and the prefix of the names it gives to
// objects of the server, which every test of the contour shares.
type serverObjectRun struct {
	url, prefix, dir string
	env              []string
}

// newServerObjectRun creates a scratch database on engine, and drops the
// statements' objects when the test ends, failed halfway or not.
func newServerObjectRun(c *qt.C, engine dbtarget.Engine, cleanup ...string) *serverObjectRun {
	c.Helper()
	run := &serverObjectRun{prefix: "so" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_", dir: c.TempDir(), env: clirun.WithoutPtahVariables(os.Environ())}
	admin := connectDevDialect(c, dbtarget.URL(c, engine))
	c.Cleanup(func() {
		for _, statement := range cleanup {
			_, err := admin.ExecContext(context.Background(), run.text(statement))
			c.Check(err, qt.IsNil)
		}
	})
	run.url = createdDevDialectDatabase(c, dbtarget.URL(c, engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	return run
}

// text is text with the run's prefix in place of P_.
func (r *serverObjectRun) text(text string) string { return strings.ReplaceAll(text, "P_", r.prefix) }

// file writes a schema document and returns its path.
func (r *serverObjectRun) file(c *qt.C, name, text string) string {
	c.Helper()
	path := filepath.Join(r.dir, name)
	c.Assert(os.MkdirAll(filepath.Dir(path), 0o755), qt.IsNil)
	c.Assert(os.WriteFile(path, []byte(r.text(text)), 0o600), qt.IsNil)
	return path
}

func (r *serverObjectRun) ptah(c *qt.C, args ...string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: r.dir, Env: r.env}, args...)
}

// apply applies text as the whole schema and returns everything the run printed.
func (r *serverObjectRun) apply(c *qt.C, target, text string) string {
	c.Helper()
	applied := r.ptah(c, "schema", "apply", "--db-url", target, "--schema-file", r.file(c, "schema.sql", text), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	return applied.Stdout + applied.Stderr
}

// profileReads reads back the run's profiles, whom they apply to and their
// elements.
func (r *serverObjectRun) profileReads() []string {
	return []string{
		"SELECT name || ' TO ' || if(apply_to_all, 'ALL', '') || toString(apply_to_list) || ' EXCEPT ' || toString(apply_to_except) " +
			"FROM system.settings_profiles WHERE startsWith(name, '" + r.prefix + "')",
		"SELECT profile_name || ': ' || ifNull('INHERIT ' || inherit_profile, '') || ifNull(setting_name, '') || ifNull(' = ' || value, '') || ifNull(' MIN ' || min, '') || " +
			"ifNull(' MAX ' || max, '') || ifNull(' ' || toString(writability), '') FROM system.settings_profile_elements WHERE startsWith(profile_name, '" + r.prefix + "')",
	}
}

// TestApplyClickHouseSettingsProfilesE2E creates, changes and reads back two
// profiles, one of which inherits the other and applies to a role the same plan
// creates. A plan of the same document is empty: the server stores a size as its
// number of bytes and a flag as 0. A profile an administrator created is kept
// and reported, and so is a declared one the next document leaves out; DROP
// SETTINGS PROFILE in a migration removes it. A profile of the server's
// users.xml is never changed and its declaration is reported as undecided.
func TestApplyClickHouseSettingsProfilesE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP SETTINGS PROFILE IF EXISTS P_analyst", "DROP SETTINGS PROFILE IF EXISTS P_limits",
				"DROP SETTINGS PROFILE IF EXISTS P_other", "DROP ROLE IF EXISTS P_reader")
			conn := connectDevDialect(c, run.url)
			rebuildExec(c, conn, run.text("CREATE SETTINGS PROFILE P_other SETTINGS max_threads = 9"))
			other := run.text("UNMANAGED: ClickHouse settings profile P_other: the schema does not declare it, so nothing is planned for it; " +
				"DROP SETTINGS PROFILE in a migration removes it\n")
			const role = "CREATE ROLE P_reader;\n"
			first := "CREATE SETTINGS PROFILE P_analyst SETTINGS INHERIT P_limits, max_memory_usage = '10G' MAX '20G' CONST, log_comment = '007' TO P_reader;\n" +
				"CREATE SETTINGS PROFILE P_limits SETTINGS max_threads = 4 MIN 1, allow_ddl = false;\n" + role

			created := run.apply(c, run.url, first)

			c.Assert(created, qt.Contains, other)
			c.Assert(catalogReadBack(c, run.url, run.profileReads()), qt.DeepEquals, [][]string{
				{run.text("P_analyst TO ['P_reader'] EXCEPT []"), run.text("P_limits TO [] EXCEPT []"), run.text("P_other TO [] EXCEPT []")},
				{
					run.text("P_analyst: INHERIT P_limits"), run.text("P_analyst: log_comment = 007"),
					run.text("P_analyst: max_memory_usage = 10000000000 MAX 20000000000 CONST"),
					run.text("P_limits: allow_ddl = 0"), run.text("P_limits: max_threads = 4 MIN 1"), run.text("P_other: max_threads = 9"),
				},
			})
			c.Assert(run.apply(c, run.url, first), qt.Contains, "Schema is synced, no changes to be made.")

			second := "CREATE SETTINGS PROFILE P_limits SETTINGS max_threads = 5 TO ALL EXCEPT P_reader;\n" + role
			changed := run.apply(c, run.url, second)

			c.Assert(changed, qt.Contains, run.text("ALTER SETTINGS PROFILE P_limits SETTINGS max_threads = 5 TO ALL EXCEPT P_reader;\n"))
			c.Assert(changed, qt.Contains, other)
			c.Assert(changed, qt.Contains, run.text("UNMANAGED: ClickHouse settings profile P_analyst: "))
			c.Assert(catalogReadBack(c, run.url, run.profileReads()), qt.DeepEquals, [][]string{
				{run.text("P_analyst TO ['P_reader'] EXCEPT []"), run.text("P_limits TO ALL[] EXCEPT ['P_reader']"), run.text("P_other TO [] EXCEPT []")},
				{
					run.text("P_analyst: INHERIT P_limits"), run.text("P_analyst: log_comment = 007"),
					run.text("P_analyst: max_memory_usage = 10000000000 MAX 20000000000 CONST"),
					run.text("P_limits: max_threads = 5"), run.text("P_other: max_threads = 9"),
				},
			})
			c.Assert(run.apply(c, run.url, second), qt.Contains, "Schema is synced, no changes to be made.")

			configured := run.apply(c, run.url, second+"CREATE SETTINGS PROFILE readonly SETTINGS readonly = 1;\n")
			c.Assert(configured, qt.Contains, "ClickHouse settings profile readonly could not be compared between the database and the desired schema: "+
				"a configuration file of the server defines this settings profile (users_xml), and no statement can change it")

			migrations := filepath.Dir(run.file(c, "migrations/20270101000001_drop.up.sql", "DROP SETTINGS PROFILE P_analyst;\n"))
			dropped := run.ptah(c, "migrations", "up", "--db-url", run.url, "--migrations-dir", migrations, "--allow-destructive")
			c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s", dropped.Stderr))
			c.Assert(catalogReadBack(c, run.url, run.profileReads()[:1]), qt.DeepEquals,
				[][]string{{run.text("P_limits TO ALL[] EXCEPT ['P_reader']"), run.text("P_other TO [] EXCEPT []")}})
		})
	}
}

// TestInspectClickHouseProfileRolesE2E inspects a database whose settings
// profile applies to one role and leaves out another, where nothing else names
// either role. The document creates both roles, so it applies to the server once
// the roles and the profile are gone.
func TestInspectClickHouseProfileRolesE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP SETTINGS PROFILE IF EXISTS P_analyst", "DROP SETTINGS PROFILE IF EXISTS P_others",
				"DROP ROLE IF EXISTS P_reader, P_writer, P_unused")
			conn := connectDevDialect(c, run.url)
			rebuildExec(c, conn, run.text("CREATE ROLE P_reader, P_writer, P_unused"), run.text("CREATE SETTINGS PROFILE P_analyst SETTINGS max_threads = 4 TO P_reader"),
				run.text("CREATE SETTINGS PROFILE P_others SETTINGS max_threads = 5 TO ALL EXCEPT P_writer"))

			inspected := run.ptah(c, "schema", "inspect", "--db-url", run.url, "--format", "sql")

			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
			c.Assert(strings.Count(inspected.Stdout, run.text("CREATE ROLE IF NOT EXISTS `P_")), qt.Equals, 2, qt.Commentf("%s", inspected.Stdout))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), run.text("CREATE ROLE IF NOT EXISTS `P_unused`"))
			rebuildExec(c, conn, run.text("DROP SETTINGS PROFILE P_analyst, P_others"), run.text("DROP ROLE P_reader, P_writer"))
			run.apply(c, run.url, inspected.Stdout)
			c.Assert(catalogReadBack(c, run.url, run.profileReads()[:1]), qt.DeepEquals,
				[][]string{{run.text("P_analyst TO ['P_reader'] EXCEPT []"), run.text("P_others TO ALL[] EXCEPT ['P_writer']")}})
		})
	}
}

// pingURL answers Ok. to any client inside the server, and any other path of the
// same server refuses the request. So a query that reads the URL of a named
// collection tells which value the server holds, where no catalog shows it.
const pingURL = "http://localhost:8123/ping"

// reachesPing reads the address the collection name holds.
func reachesPing(c *qt.C, target, name string) error {
	c.Helper()
	var answer string
	conn := connectDevDialect(c, target)
	err := conn.QueryRowContext(c.Context(), "SELECT * FROM url("+name+")").Scan(&answer)
	return err
}

// TestApplyClickHouseNamedCollectionsE2E creates a collection ahead of a table
// that names it, changes its keys in place and reads the server back: the keys
// from the catalog, and a value through a query that uses it. A plan of the same
// document is empty. A collection the document does not name is kept and
// reported, and DROP NAMED COLLECTION in a migration removes one.
func TestApplyClickHouseNamedCollectionsE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source", "DROP NAMED COLLECTION IF EXISTS P_other")
			rebuildExec(c, connectDevDialect(c, run.url), run.text("CREATE NAMED COLLECTION P_other AS a = 'x'"))
			reads := []string{
				"SELECT name || ': ' || arrayStringConcat(arraySort(mapKeys(collection)), ',') FROM system.named_collections WHERE startsWith(name, '" + run.prefix + "')",
				"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'",
			}
			first := "CREATE TABLE pings (s String) ENGINE = URL(P_source);\n" +
				"CREATE NAMED COLLECTION P_source AS url = $PTAH_SECRET_SOURCE_URL, format = $PTAH_SECRET_SOURCE_FORMAT, compression_method = $PTAH_SECRET_SOURCE_COMPRESSION;\n"
			run.env = append(run.env, "PTAH_SECRET_SOURCE_URL="+pingURL, "PTAH_SECRET_SOURCE_FORMAT=TSV", "PTAH_SECRET_SOURCE_COMPRESSION=none", "PTAH_SECRET_SOURCE_STRUCTURE=s String")

			// A dev database shares its server's collections, so reading the
			// document through one must not leave the credentials there.
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			inspected := run.ptah(c, "schema", "inspect", "--schema-file", run.file(c, "schema.sql", first), "--dev-url", dev)
			c.Assert(inspected.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(inspected.Stderr, qt.Contains, run.text(`the desired schema declares named collection "P_source", which the dev server does not hold`))
			c.Assert(catalogReadBack(c, run.url, reads[:1]), qt.DeepEquals, [][]string{{run.text("P_other: a")}})

			created := run.apply(c, run.url, first)

			c.Assert(created, qt.Contains, run.text("UNMANAGED: ClickHouse named collection P_other: the schema does not declare it, so nothing is planned for it; "+
				"DROP NAMED COLLECTION in a migration removes it\n"))
			c.Assert(catalogReadBack(c, run.url, reads), qt.DeepEquals, [][]string{{run.text("P_other: a"), run.text("P_source: compression_method,format,url")}, {"pings"}})
			c.Assert(run.apply(c, run.url, first), qt.Contains, "Schema is synced, no changes to be made.")

			second := strings.NewReplacer("compression_method = $PTAH_SECRET_SOURCE_COMPRESSION", "structure = $PTAH_SECRET_SOURCE_STRUCTURE").Replace(first)
			changed := run.apply(c, run.url, second)

			c.Assert(changed, qt.Contains, run.text("ALTER NAMED COLLECTION P_source SET structure = $PTAH_SECRET_SOURCE_STRUCTURE;\n"))
			c.Assert(changed, qt.Contains, run.text("ALTER NAMED COLLECTION P_source DELETE compression_method;\n"))
			c.Assert(catalogReadBack(c, run.url, reads), qt.DeepEquals, [][]string{{run.text("P_other: a"), run.text("P_source: format,structure,url")}, {"pings"}})
			c.Assert(reachesPing(c, run.url, run.text("P_source")), qt.IsNil)
			c.Assert(run.apply(c, run.url, second), qt.Contains, "Schema is synced, no changes to be made.")

			migrations := filepath.Dir(run.file(c, "migrations/20270101000001_drop.up.sql", "DROP TABLE pings SYNC;\nDROP NAMED COLLECTION P_source;\n"))
			dropped := run.ptah(c, "migrations", "up", "--db-url", run.url, "--migrations-dir", migrations, "--allow-destructive")
			c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("%s", dropped.Stderr))
			c.Assert(catalogReadBack(c, run.url, reads[:1]), qt.DeepEquals, [][]string{{run.text("P_other: a")}})
		})
	}
}

// TestReplayClickHouseNamedCollectionMigrationsE2E replays migrations that hold a
// reference to a variable in place of each value of a collection, the form Ptah
// writes them in: to plan the next migration, and to write a checkpoint. The
// replay needs the variables, since the dev server stores what they hold.
func TestReplayClickHouseNamedCollectionMigrationsE2E(t *testing.T) {
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	conn := connectDevDialect(c, run.url)
	collection := "CREATE NAMED COLLECTION P_source AS url = $PTAH_SECRET_SOURCE_URL, format = $PTAH_SECRET_SOURCE_FORMAT;\n"
	document := func(name, columns string) string {
		return "file://" + filepath.ToSlash(run.file(c, name, collection+"CREATE TABLE t ("+columns+") ENGINE = MergeTree ORDER BY id;\n"))
	}
	migrations := filepath.Join(run.dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o755), qt.IsNil)
	diff := func(name, to string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Dir: run.dir, Env: run.env}, "migrate", "diff", name,
			"--dir", "file://"+filepath.ToSlash(migrations), "--to", to, "--dev-url", run.url)
	}
	first := diff("first", document("first.sql", "id UInt64"))
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s", first.Stderr))
	run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1")
	unset := diff("second", document("second.sql", "id UInt64, b UInt8"))
	c.Assert(unset.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(unset.Stderr, qt.Contains, "a value of a named collection comes from the environment variable PTAH_SECRET_SOURCE_URL, which is not set")
	run.env = append(run.env, "PTAH_SECRET_SOURCE_URL="+pingURL, "PTAH_SECRET_SOURCE_FORMAT=TSV")

	second := diff("second", document("second.sql", "id UInt64, b UInt8"))

	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("%s", second.Stderr))
	written, err := filepath.Glob(filepath.Join(migrations, "*_second.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.HasLen, 1)
	text, err := os.ReadFile(written[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(text), qt.Contains, "ALTER TABLE `t` ADD COLUMN `b` UInt8")
	c.Assert(string(text), qt.Not(qt.Contains), "NAMED COLLECTION")
	c.Assert(reachesPing(c, run.url, run.text("P_source")), qt.IsNil)

	rebuildExec(c, conn, run.text("DROP NAMED COLLECTION P_source"))
	native := filepath.Dir(run.file(c, "native/0000000001_first.up.sql", collection))
	run.file(c, "native/0000000001_first.down.sql", "DROP NAMED COLLECTION P_source;\n")
	checkpoint := run.ptah(c, "migrations", "checkpoint", "--migrations-dir", native, "--shadow-db", run.url, "--dry-run")
	c.Assert(checkpoint.ExitCode, qt.Equals, 0, qt.Commentf("%s", checkpoint.Stderr))
	c.Assert(checkpoint.Stdout, qt.Contains, run.text("CREATE NAMED COLLECTION P_source AS "))
}

// TestCheckpointKnowsTheCollectionsOfItsHistoryE2E writes a checkpoint of a
// migration that creates a collection. ClickHouse 24.10 does not show whether a
// statement or a configuration file defines a collection, and the migration
// answers it, so the run warns of nothing.
func TestCheckpointKnowsTheCollectionsOfItsHistoryE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source")
			run.env = append(run.env, "PTAH_SECRET_URL="+pingURL)
			history := filepath.Dir(run.file(c, "history/0000000001_first.up.sql", "CREATE NAMED COLLECTION P_source AS url = $PTAH_SECRET_URL;\n"))
			run.file(c, "history/0000000001_first.down.sql", "DROP NAMED COLLECTION P_source;\n")

			written := run.ptah(c, "migrations", "checkpoint", "--migrations-dir", history, "--shadow-db", run.url, "--trust-replay-sql", "--dry-run")

			c.Assert(written.ExitCode, qt.Equals, 0, qt.Commentf("%s", written.Stderr))
			c.Assert(written.Stdout, qt.Contains, run.text("CREATE NAMED COLLECTION P_source AS url = $PTAH_SECRET_COLLECTION_"))
			c.Assert(written.Stderr, qt.Not(qt.Contains), "is left out")
		})
	}
}

// TestReplayRefusesAnUnsetCollectionValueFirstE2E replays two migrations of which
// the second reads a variable that is not set. Every command that replays them is
// refused before the first one runs, so the dev server never holds the collection
// of the first, with its value.
func TestReplayRefusesAnUnsetCollectionValueFirstE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source", "DROP NAMED COLLECTION IF EXISTS P_other")
			target := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1", "PTAH_SECRET_SET="+pingURL)
			for _, dir := range []string{"native/%s.up.sql", "atlas/%s.sql"} {
				run.file(c, fmt.Sprintf(dir, "20270101000001_first"), "CREATE NAMED COLLECTION P_source AS url = $PTAH_SECRET_SET;\n")
				run.file(c, fmt.Sprintf(dir, "20270101000002_second"), "CREATE NAMED COLLECTION P_other AS url = $PTAH_SECRET_UNSET;\n")
			}
			run.file(c, "native/20270101000001_first.down.sql", "DROP NAMED COLLECTION P_source;\n")
			run.file(c, "native/20270101000002_second.down.sql", "DROP NAMED COLLECTION P_other;\n")
			native, atlas := filepath.Join(run.dir, "native"), "file://"+filepath.ToSlash(filepath.Join(run.dir, "atlas"))
			schema := run.file(c, "schema.sql", "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n")
			for _, hashed := range []clirun.Result{
				clirun.Run(c, clirun.Compat, clirun.Options{Dir: run.dir, Env: run.env}, "migrate", "hash", "--dir", atlas),
				run.ptah(c, "migrations", "hash", "--migrations-dir", native),
			} {
				c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
			}
			for _, command := range []struct {
				target clirun.Target
				args   []string
			}{
				{clirun.Ptah, []string{"migrations", "generate", "--replay", "--dev-url", run.url, "--schema-file", schema, "--migrations-dir", native, "--name", "next"}},
				{clirun.Ptah, []string{"migrations", "validate", "--dev-url", run.url, "--migrations-dir", native}},
				{clirun.Ptah, []string{"migrations", "lint", "--dev-url", run.url, "--migrations-dir", native}},
				{clirun.Ptah, []string{"schema", "inspect", "--dev-url", run.url, "--migrations-dir", native}},
				{clirun.Ptah, []string{"schema", "diff", "--dev-url", run.url, "--from", target, "--to", atlas}},
				{clirun.Ptah, []string{"schema", "apply", "--dev-url", run.url, "--db-url", target, "--to", atlas, "--auto-approve"}},
				{clirun.Compat, []string{"migrate", "diff", "next", "--dev-url", run.url, "--dir", atlas, "--to", "file://" + filepath.ToSlash(schema)}},
				{clirun.Compat, []string{"migrate", "validate", "--dev-url", run.url, "--dir", atlas}},
				{clirun.Compat, []string{"migrate", "lint", "--dev-url", run.url, "--dir", atlas, "--latest", "1"}},
			} {
				refused := clirun.Run(c, command.target, clirun.Options{Dir: run.dir, Env: run.env}, command.args...)

				c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%v\n%s", command.args, refused.Stdout))
				c.Assert(refused.Stdout+refused.Stderr, qt.Contains,
					"a value of a named collection comes from the environment variable PTAH_SECRET_UNSET, which is not set",
					qt.Commentf("%v", command.args))
				c.Assert(catalogReadBack(c, run.url, []string{"SELECT name FROM system.named_collections WHERE startsWith(name, '" + run.prefix + "')"}), qt.DeepEquals, [][]string{{}},
					qt.Commentf("%v", command.args))
			}
		})
	}
}

// TestInspectNamedCollectionOnTrustedDevServerE2E inspects a file through a dev
// server the run trusts the SQL on. The dev server gets the value the file
// states, and the printed document names a variable in its place.
func TestInspectNamedCollectionOnTrustedDevServerE2E(t *testing.T) {
	c := qt.New(t)
	run := newServerObjectRun(c, dbtarget.ClickHouse, "DROP NAMED COLLECTION IF EXISTS P_source")
	document := run.file(c, "schema.sql", "CREATE NAMED COLLECTION P_source AS url = '"+pingURL+"', format = 'TSV', structure = 's String';\n")

	inspected := run.ptah(c, "schema", "inspect", "--schema-file", document, "--dev-url", run.url, "--trust-replay-sql", "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "format = $PTAH_SECRET_COLLECTION_"+strings.ToUpper(run.prefix)+"SOURCE_FORMAT")
	c.Assert(reachesPing(c, run.url, run.text("P_source")), qt.IsNil)
}

// TestApplyKeepsHiddenNamedCollectionValuesE2E rotates a value on the server
// behind the declaration. Where the server shows the account no value -- 26.12
// does not by default, and 24.10 does not without SHOW NAMED COLLECTIONS SECRETS
// -- a plan leaves the rotated value alone and says so, and where the account
// sees it the plan writes the declared one.
func TestApplyKeepsHiddenNamedCollectionValuesE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		// user is the account Ptah runs as, and empty the administrator's. The
		// named one may not see the values.
		user       string
		overwrites bool
	}{
		{name: "24.10 with the privilege", engine: dbtarget.ClickHouse2410, overwrites: true},
		{name: "24.10 without the privilege", engine: dbtarget.ClickHouse2410, user: "P_user"},
		{name: "26.12", engine: dbtarget.ClickHouse},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, test.engine, "DROP NAMED COLLECTION IF EXISTS P_source", "DROP USER IF EXISTS P_user")
			admin := connectDevDialect(c, run.url)
			rebuildExec(c, admin, run.text("CREATE USER P_user IDENTIFIED WITH plaintext_password BY 'pw'"),
				run.text("GRANT SELECT, SHOW, CREATE, ALTER, DROP, INSERT ON *.* TO P_user"),
				run.text("GRANT SHOW NAMED COLLECTIONS, CREATE NAMED COLLECTION, ALTER NAMED COLLECTION ON * TO P_user"))
			account := run.as(c, test.user)
			const document = "CREATE NAMED COLLECTION P_source AS url = 'http://localhost:8123/declared', format = 'TSV', structure = 's String';\n"
			run.apply(c, account, document)
			c.Assert(reachesPing(c, run.url, run.text("P_source")), qt.IsNotNil)
			rebuildExec(c, admin, run.text("ALTER NAMED COLLECTION P_source SET url = '"+pingURL+"'"))

			output := run.apply(c, account, document)

			rotated := reachesPing(c, run.url, run.text("P_source")) == nil
			c.Assert(rotated, qt.Equals, !test.overwrites, qt.Commentf("%s", output))
			c.Assert(strings.Contains(output, "the server does not show this account the values of url, format, structure, so Ptah leaves them as they are"),
				qt.Equals, !test.overwrites, qt.Commentf("%s", output))
			c.Assert(strings.Contains(output, "ALTER NAMED COLLECTION"+run.text(" P_source SET url = ")), qt.Equals, test.overwrites, qt.Commentf("%s", output))
		})
	}
}

// as is the run's URL for user, or for the administrator where user is empty.
func (r *serverObjectRun) as(c *qt.C, user string) string {
	c.Helper()
	if user == "" {
		return r.url
	}
	parsed, err := url.Parse(r.url)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(r.text(user), "pw")
	return parsed.String()
}

// The secrets of the test below, one for each way a value reaches Ptah. Each has
// a quote and a backslash, which a statement and a JSON document spell in
// another way, and parts that stand in no word.
//
// #nosec G101 -- made-up values the test looks for, not credentials.
const (
	literalSecret  = `LitQ7x'qv9kL\tz3wL`
	variableSecret = `VarQ7x'qv9kV\tz3wV`
	rotatedSecret  = `RotQ7x'qv9kR\tz3wR`
	writtenSecret  = `WriQ7x'qv9kW\tz3wW`
)

// spellings are the forms a leaked secret could have: as it is, as a SQL, a JSON
// and a URL text spell it, in base64, and its parts between the characters that
// need an escape.
func spellings(secret string) []string {
	forms := []string{secret, strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(secret), strings.ReplaceAll(secret, `'`, `''`), strings.ReplaceAll(secret, `\`, `\\`),
		url.QueryEscape(secret), base64.StdEncoding.EncodeToString([]byte(secret)), fmt.Sprintf("%x", secret)}
	return append(forms, strings.FieldsFunc(secret, func(r rune) bool { return r == '\'' || r == '\\' })...)
}

// TestClickHouseNamedCollectionValuesStaySecretE2E runs every command that reads,
// plans, writes or changes a named collection, with each value reaching Ptah in a
// way of its own: as a literal of the schema, from an environment variable, and
// as a literal of a migration written by hand. It collects what each command
// printed with debug logging on, every file the commands wrote and every table
// Ptah keeps in the database, and searches it all for the values. The server holds
// them at the end, so the search is not over runs that never had one.
func TestClickHouseNamedCollectionValuesStaySecretE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source", "DROP NAMED COLLECTION IF EXISTS P_written", "DROP USER IF EXISTS P_user")
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			derived := "PTAH_SECRET_COLLECTION_" + strings.ToUpper(run.prefix) + "SOURCE_"
			run.env = append(run.env, "PTAH_LOG_LEVEL=debug", "PTAH_SECRET_TOKEN="+variableSecret, derived+"PASSWORD="+literalSecret, derived+"HOST=localhost")
			outputs := make(map[string]string)
			record := func(name string, target clirun.Target, wantExit bool, args ...string) string {
				result := clirun.Run(c, target, clirun.Options{Dir: run.dir, Env: run.env}, args...)
				outputs[name] = result.Stdout + result.Stderr
				c.Assert(result.ExitCode == 0, qt.Equals, wantExit, qt.Commentf("%s\n%s", name, outputs[name]))
				return outputs[name]
			}
			schema := func(c *qt.C, name, password string) string {
				return run.file(c, "input/"+name, "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n"+
					"CREATE NAMED COLLECTION P_source AS host = 'localhost', password = '"+strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(password)+"', token = $PTAH_SECRET_TOKEN;\n")
			}
			first, second := schema(c, "first.sql", literalSecret), schema(c, "second.sql", rotatedSecret)
			plan, migrations := filepath.Join(run.dir, "plan.json"), filepath.Join(run.dir, "migrations")
			c.Assert(os.Mkdir(migrations, 0o755), qt.IsNil)

			record("render", clirun.Ptah, true, "schema", "render", "--schema-file", first, "--dialect", "clickhouse")
			record("dry run", clirun.Ptah, true, "schema", "apply", "--db-url", run.url, "--schema-file", first, "--dry-run")
			record("generate", clirun.Ptah, true, "migrations", "generate", "--db-url", run.url, "--schema-file", first, "--migrations-dir", migrations, "--name", "first")
			record("save a plan", clirun.Ptah, true, "schema", "plan", "--db-url", run.url, "--schema-file", first, "--save", "--output", plan)
			record("apply the plan", clirun.Ptah, true, "schema", "apply", "--db-url", run.url, "--plan", plan, "--auto-approve")
			record("apply again", clirun.Ptah, true, "schema", "apply", "--db-url", run.url, "--schema-file", first, "--auto-approve", "--format=json")
			record("apply a rotated value", clirun.Ptah, true, "schema", "apply", "--db-url", run.url, "--schema-file", second, "--auto-approve", "--format=json")
			record("diff", clirun.Ptah, true, "schema", "diff", "--from", run.url, "--to", second)
			record("compat diff", clirun.Compat, true, "schema", "diff", "--from", "file://"+filepath.ToSlash(first), "--to", "file://"+filepath.ToSlash(second), "--dev-url", dev)
			record("read", clirun.Ptah, true, "db", "read", "--db-url", run.url)
			for _, format := range []string{"sql", "hcl", "json"} {
				record("inspect "+format, clirun.Ptah, true, "schema", "inspect", "--db-url", run.url, "--format", format)
			}
			record("inspect a file", clirun.Ptah, line.resetsDev, "schema", "inspect", "--schema-file", first, "--dev-url", dev)
			record("compat inspect", clirun.Compat, true, "schema", "inspect", "--url", run.url)
			record("introspect", clirun.Ptah, true, "introspect", "--db-url", run.url, "--output", filepath.Join(run.dir, "models"))

			literal := "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(writtenSecret) + "'"
			written := func(name, body string) { run.file(c, "input/written/"+name, body) }
			written("20270101000001_written.up.sql", "CREATE NAMED COLLECTION P_written AS token = "+literal+";\n")
			hand := filepath.Join(run.dir, "input", "written")
			record("run a written migration", clirun.Ptah, true, "migrations", "up", "--db-url", run.url, "--migrations-dir", hand)
			written("20270101000002_refused.up.sql", "ALTER NAMED COLLECTION P_written SET token = "+literal+" DELETE nosuch;\n")
			record("run a migration the server refuses", clirun.Ptah, false, "migrations", "up", "--db-url", run.url, "--migrations-dir", hand)
			record("status", clirun.Ptah, true, "migrations", "status", "--db-url", run.url, "--migrations-dir", hand)
			written("20270101000002_refused.up.sql", "ALTER NAMED COLLECTION P_written SET token other = "+literal+";\n")
			record("run a migration the server cannot read", clirun.Ptah, false, "migrations", "up", "--db-url", run.url, "--migrations-dir", hand, "--allow-dirty")
			record("apply a schema Ptah cannot read", clirun.Ptah, false, "schema", "apply", "--db-url", run.url, "--auto-approve",
				"--schema-file", run.file(c, "input/broken.sql", "CREATE NAMED COLLECTION P_source AS token = "+literal+" "+literal+";\n"))

			// An account that may not write Ptah's own logs: each failure is then
			// reported by a warning that carries the error of the log's INSERT.
			unlogged := run.as(c, "P_user")
			rebuildExec(c, connectDevDialect(c, run.url), run.text("CREATE USER P_user IDENTIFIED WITH plaintext_password BY 'pw'"), run.text("GRANT ALL ON "+databaseNameOf(c, run.url)+".* TO P_user"),
				run.text("GRANT SHOW DATABASES, SHOW TABLES, SHOW COLUMNS ON *.* TO P_user"), run.text("GRANT SELECT ON system.* TO P_user"), run.text("GRANT SHOW NAMED COLLECTIONS ON * TO P_user"),
				run.text("REVOKE INSERT ON "+databaseNameOf(c, run.url)+".schema_migrations_log FROM P_user"), run.text("REVOKE INSERT ON "+databaseNameOf(c, run.url)+".ptah_schema_apply_log FROM P_user"))
			c.Assert(record("run a migration the server cannot read, without the log", clirun.Ptah, false, "migrations", "up", "--db-url", unlogged, "--migrations-dir", hand, "--allow-dirty"),
				qt.Contains, "Could not append to the migration log")
			c.Assert(record("apply a collection the server refuses, without the log", clirun.Ptah, false, "schema", "apply", "--db-url", unlogged, "--auto-approve",
				"--schema-file", run.file(c, "input/refused.sql", "CREATE NAMED COLLECTION P_refused AS token = "+literal+";\n")), qt.Contains, "Could not append to the schema apply log")

			conn := connectDevDialect(c, run.url)
			outputs["the files"] = filesBelow(c, run.dir, "input")
			outputs["the tables"] = clickHouseTablesText(c, run.url)
			c.Assert(outputs["the files"], qt.Contains, run.text("CREATE NAMED COLLECTION P_source AS host = $PTAH_SECRET_COLLECTION_"))
			c.Assert(outputs["the tables"], qt.Contains, run.text("ALTER NAMED COLLECTION P_written SET token other = "))
			for name, output := range outputs {
				for _, secret := range []string{literalSecret, variableSecret, rotatedSecret, writtenSecret} {
					for _, spelling := range spellings(secret) {
						c.Assert(output, qt.Not(qt.Contains), spelling, qt.Commentf("%s", name))
					}
				}
			}
			var keys string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT arrayStringConcat(arraySort(groupArray(name || ':' || arrayStringConcat(arraySort(mapKeys(collection)), ','))), ' ') "+
				"FROM system.named_collections WHERE startsWith(name, '"+run.prefix+"')").Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, run.text("P_source:host,password,token P_written:token"))
		})
	}
}

// filesBelow is the path and the content of every file below root, without its
// directory skipped.
func filesBelow(c *qt.C, root, skipped string) string {
	c.Helper()
	var text strings.Builder
	files, err := os.OpenRoot(root)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(files.Close(), qt.IsNil) }()
	c.Assert(fs.WalkDir(files.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case path == skipped:
			return fs.SkipDir
		case entry.IsDir():
			return nil
		}
		content, err := files.ReadFile(path)
		text.WriteString(path + "\n" + string(content) + "\n")
		return err
	}), qt.IsNil)
	return text.String()
}

// clickHouseTablesText is every row of every table of the run's database.
func clickHouseTablesText(c *qt.C, target string) string {
	c.Helper()
	var text strings.Builder
	for _, table := range catalogReadBack(c, target, []string{"SELECT name FROM system.tables WHERE database = currentDatabase()"})[0] {
		for _, row := range catalogReadBack(c, target, []string{"SELECT toString(tuple(*)) FROM `" + table + "`"})[0] {
			text.WriteString(table + ": " + row + "\n")
		}
	}
	return text.String()
}
