//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

func TestCompatPlanRehearsalSelectionPostgres(t *testing.T) {
	for _, test := range []struct {
		name, devFlag string
	}{
		{"direct", ""},
		{"rehearsed", "--dev-url"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := newUndescribedSchemaDatabase(c)
			dev := newEmptyReadScopeDatabase(c, "review")
			run, path := runSchemaPlanSelection(c, db, "--schemas", "public")
			c.Assert(run.ExitCode, qt.Equals, 0, historyComment(run))
			dir := filepath.Dir(path)
			opts := clirun.Options{Dir: dir}
			plan := "file://" + filepath.Base(path)
			valid := clirun.Run(c, clirun.Compat, opts, "schema", "plan", "validate", "--from", db, "--to", "file://schema.sql", "--dev-url", dev, "--file", plan)
			c.Assert(valid.ExitCode, qt.Equals, 0, historyComment(valid))
			args := []string{"schema", "apply", "--url", db, "--to", "file://schema.sql", "--plan", plan, "--auto-approve"}
			args = schemaApplyRehearsalArgs(args, test.devFlag, dev)
			applied := clirun.Run(c, clirun.Compat, opts, args...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(readScopeTables(c, db), qt.Contains, "public.accounts")
			var kept bool
			c.Assert(openReadScopeDatabase(c, db).QueryRowContext(c.Context(), "SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_schema='crm')").Scan(&kept), qt.IsNil)
			c.Assert(kept, qt.IsTrue)
		})
	}
}

func schemaApplyRehearsalArgs(args []string, flag, dev string) []string {
	if flag != "" {
		return append(args, flag, dev)
	}
	return args
}

func TestCompatEmptyApplyUndecidedMySQL(t *testing.T) {
	c := qt.New(t)
	restricted := newRestrictedMySQLTarget(c)
	target, workDir := restricted.url, restricted.workDir
	dev := restricted.server.url("mysql", restricted.server.database(c, "inspect"))
	for _, test := range []struct{ file, want string }{
		{"undecided.sql", "1 declared object could not be decided"},
		{"converged.sql", "Schema is synced, no changes to be made"},
	} {
		got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: workDir}, "schema", "apply", "--url", target, "--to", "file://"+test.file, "--dev-url", dev, "--dry-run")
		c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		c.Assert(got.Stdout, qt.Contains, test.want)
	}
}

func TestSchemaDiffUnmanagedMembershipPostgres(t *testing.T) {
	c := qt.New(t)
	roles := newConnectingRoles(c)
	database := membershipDatabase(c, roles)
	dev := newEmptyReadScopeDatabase(c, "notes")
	file := writeMembershipSchema(c, roles, "")
	for _, binary := range []clirun.Target{clirun.Ptah, clirun.Compat} {
		got := clirun.Run(c, binary, clirun.Options{Dir: filepath.Dir(file)}, "schema", "diff", "--from", database, "--to", "file://schema.yaml", "--dev-url", dev)
		c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
		c.Assert(got.Stderr, qt.Contains, `UNMANAGED: role "`+roles.owner+`" is a member of the declared role "`+roles.grantee+`"`)
		c.Assert(got.Stdout, qt.Not(qt.Contains), "UNMANAGED")
	}
}

func TestSeedSessionPostgres(t *testing.T) {
	c := qt.New(t)
	database := newEmptyReadScopeDatabase(c, "ledger")
	execPostgresFamilySQL(c, c.Context(), database, "CREATE TABLE public.items (id int PRIMARY KEY)")
	dir := c.TempDir()
	writeSessionSeed(c, dir, "001", `SELECT pg_catalog.set_config('search_path', '', false); INSERT INTO public.items VALUES (1);`)
	writeSessionSeed(c, dir, "002", `INSERT INTO items VALUES (2);`)
	for range 2 {
		run := runPtahIn(c, "seed", "--db-url", database, "--seeds-dir", dir, "--env", "dev")
		c.Assert(run.ExitCode, qt.Equals, 0, historyComment(run))
	}
	db := openReadScopeDatabase(c, database)
	var rows, ledger int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT (SELECT count(*) FROM public.items), (SELECT count(*) FROM public.schema_seeds)").Scan(&rows, &ledger), qt.IsNil)
	c.Assert(rows, qt.Equals, 2)
	c.Assert(ledger, qt.Equals, 2)
}

func TestSeedSessionMySQL(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	first, url := scratch.builtAs(c, "seed_reader", "CREATE TABLE items (id INT PRIMARY KEY);\n")
	second, _ := scratch.builtAs(c, "seed_temp", "CREATE TABLE items (id INT PRIMARY KEY);\n")
	dir := c.TempDir()
	writeSessionSeed(c, dir, "001", "USE `"+second+"`; SET FOREIGN_KEY_CHECKS=0; INSERT INTO items VALUES (7);")
	writeSessionSeed(c, dir, "002", "INSERT INTO items VALUES (@@FOREIGN_KEY_CHECKS);")
	for range 2 {
		run := runPtahIn(c, "seed", "--db-url", url, "--seeds-dir", dir, "--env", "dev")
		c.Assert(run.ExitCode, qt.Equals, 0, historyComment(run))
	}
	c.Assert(mysqlSchemaSelectionRow(c, scratch, first), qt.Equals, 1)
	c.Assert(mysqlSchemaSelectionRow(c, scratch, second), qt.Equals, 7)
}

func writeSessionSeed(c *qt.C, dir, name, sql string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, name+"_items.dev.sql"), []byte(sql), 0o600), qt.IsNil)
}

func TestCompatApplyFailurePositionPostgres(t *testing.T) {
	for _, test := range []struct {
		mode    string
		applied int
	}{
		{"none", 1}, {"file", 0},
	} {
		t.Run(test.mode, func(t *testing.T) {
			c := qt.New(t)
			db := newEmptyReadScopeDatabase(c, "apply")
			dev := newEmptyReadScopeDatabase(c, "plan")
			for _, sql := range []string{
				"CREATE TABLE users (id integer PRIMARY KEY)",
				"CREATE TABLE z (v integer)",
				"INSERT INTO z VALUES (1),(1)",
			} {
				execPostgresFamilySQL(c, c.Context(), db, sql)
			}
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "want.sql"), []byte(`CREATE TABLE users (id integer PRIMARY KEY, extra integer);
CREATE TABLE z (v integer, CONSTRAINT uq_z UNIQUE (v));
CREATE TABLE zz (id integer PRIMARY KEY);`), 0o600), qt.IsNil)
			run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "apply", "--url", db, "--to", "file://want.sql", "--dev-url", dev, "--auto-approve", "--tx-mode", test.mode, "--format", "{{ json .Changes }}")
			c.Assert(run.ExitCode, qt.Equals, 1, historyComment(run))
			var changes struct {
				Applied, Pending []string
				Error            *struct{ Stmt, Text string }
			}
			c.Assert(json.Unmarshal([]byte(run.Stdout), &changes), qt.IsNil, historyComment(run))
			c.Assert(changes.Applied, qt.HasLen, test.applied, historyComment(run))
			c.Assert(changes.Pending, qt.HasLen, 3-test.applied)
			c.Assert(changes.Error, qt.IsNotNil)
			c.Assert(changes.Error.Stmt, qt.Contains, "uq_z")
			c.Assert(changes.Error.Text, qt.Contains, "23505")
		})
	}
}

type compatMigrationDirectory struct {
	dir string
	run func(...string) clirun.Result
}

func newCompatMigrationDirectory(c *qt.C, seed string) compatMigrationDirectory {
	c.Helper()
	dir := c.TempDir()
	if seed != "" {
		conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(filepath.Join(dir, "app.db")))
		c.Assert(err, qt.IsNil)
		defer dbschema.CloseAndWarn(conn)
		_, err = conn.ExecContext(c.Context(), seed)
		c.Assert(err, qt.IsNil)
	}
	return compatMigrationDirectory{dir: dir, run: func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, args...)
	}}
}

func (d compatMigrationDirectory) write(c *qt.C, path, body string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(d.dir, path), []byte(body), 0o600), qt.IsNil)
}

func (d compatMigrationDirectory) success(c *qt.C, args ...string) string {
	c.Helper()
	got := d.run(args...)
	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	return got.Stdout
}

func TestMigrationCompatProjectValidationAndStats(t *testing.T) {
	c := qt.New(t)
	d := newCompatMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE TABLE old (id INTEGER PRIMARY KEY);")
	d.write(c, "atlas.hcl", `env "ci" {
 url = "sqlite://app.db"
 dev = "sqlite://dev?mode=memory"
 schema { src = ["file://users.sql", "file://items.sql"] }
}`)
	d.write(c, "users.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY);")
	d.write(c, "items.sql", "CREATE TABLE items(id INTEGER PRIMARY KEY);")
	d.success(c, "schema", "validate", "--env", "ci")
	d.success(c, "schema", "validate", "--env", "ci", "--schema-file", "env://src")
	d.success(c, "schema", "validate", "--dev-url", "sqlite://dev?mode=memory", "-u", "file://users.sql")
	d.write(c, "items.sql", "CREATE TABLE broken (")
	refused := d.run("schema", "validate", "--env", "ci")
	c.Assert(refused.ExitCode, qt.Equals, 1, historyComment(refused))
	d.success(c, "schema", "validate", "--env", "ci", "--url", "file://users.sql")
	for _, args := range [][]string{{"--env", "ci", "--exclude", "old"}, {"-u", "sqlite://app.db", "--include", "users"}} {
		out := d.success(c, append([]string{"schema", "stats", "inspect"}, args...)...)
		c.Assert(out, qt.Contains, `ptah_schema_tables{dialect="sqlite"} 1`)
	}
	format := d.run("schema", "stats", "inspect", "--env", "ci", "--format", "{{ json .Realm }}")
	c.Assert(format.ExitCode, qt.Equals, 1)
	c.Assert(format.Stderr, qt.Contains, "OpenMetrics")
}

func TestMigrationCompatHiddenFlags(t *testing.T) {
	c := qt.New(t)
	d := newCompatMigrationDirectory(c, "")
	d.write(c, "atlas.hcl", `env "ci" {
 url = "sqlite://app.db"
 migration { dir = "file://m" }
}`)
	c.Assert(os.Mkdir(filepath.Join(d.dir, "m"), 0o700), qt.IsNil)
	d.write(c, "m/1_users.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY);")
	hash := d.run("migrate", "hash", "--dir", "file://m", "--force")
	c.Assert(hash.ExitCode, qt.Equals, 0, historyComment(hash))
	c.Assert(hash.Stderr, qt.Contains, "Flag --force has been deprecated")
	bad := d.run("migrate", "apply", "--env", "ci", "--context", "{")
	c.Assert(bad.Stderr, qt.Contains, "invalid --context")
	out := d.success(c, "migrate", "apply", "--env", "ci", "--context", `{"triggerType":"KUBERNETES"}`, "--log", "{{ .Target }}")
	c.Assert(out, qt.Equals, "1")
	c.Assert(d.success(c, "migrate", "status", "--env", "ci", "--log", "{{ .Current }}"), qt.Equals, "1")
	c.Assert(d.success(c, "schema", "inspect", "--env", "ci", "--log", "{{ sql . }}"), qt.Contains, "users")
	for _, path := range [][]string{{"schema", "apply"}, {"schema", "inspect"}, {"migrate", "apply"}, {"migrate", "lint"}, {"migrate", "status"}} {
		refused := d.run(append(path, "--format", "x", "--log", "y")...)
		c.Assert(refused.ExitCode, qt.Equals, 1)
		c.Assert(refused.Stderr, qt.Contains, "[log format]")
		c.Assert(d.success(c, append(path, "--help")...), qt.Not(qt.Contains), "--log ")
	}
}

func TestMigrationCompatSavedPlanSkipPolicy(t *testing.T) {
	for _, name := range []string{"change.json", "change.plan.hcl"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			d := newCompatMigrationDirectory(c, `CREATE TABLE users(id INTEGER PRIMARY KEY, extra TEXT);
 CREATE INDEX users_extra ON users(extra);
 CREATE TABLE legacy(id INTEGER PRIMARY KEY);`)
			d.write(c, "schema.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT);")
			d.write(c, "atlas.hcl", `env "skip" {
 url = "sqlite://app.db"
 src = "file://schema.sql"
 diff {
  skip {
   drop_table = true
   drop_column = true
   drop_index = true
  }
 }
}`)
			out := d.success(c, "schema", "plan", "--env", "skip", "-o", name, "--format", "{{ json . }}")
			var client struct {
				File *struct{ Name, FromHash, ToHash, Migration string }
			}
			c.Assert(json.Unmarshal([]byte(out), &client), qt.IsNil)
			c.Assert(client.File, qt.IsNotNil)
			c.Assert(client.File.FromHash, qt.Not(qt.Equals), "")
			c.Assert(client.File.ToHash, qt.Not(qt.Equals), "")
			c.Assert(client.File.Migration, qt.Contains, "ADD COLUMN")
			plan := "file://" + name
			unfiltered := d.run("schema", "plan", "validate", "--from", "sqlite://app.db", "--to", "file://schema.sql", "--file", plan)
			c.Assert(unfiltered.ExitCode, qt.Equals, 1, historyComment(unfiltered))
			c.Assert(unfiltered.Stderr, qt.Contains, "DROP TABLE", historyComment(unfiltered))
			d.success(c, "schema", "plan", "validate", "--env", "skip", "--file", plan)
			d.success(c, "schema", "plan", "lint", "--env", "skip", "--file", plan, "--format", "{{ json . }}")
			d.success(c, "schema", "apply", "--env", "skip", "--plan", plan, "--auto-approve")
			schema := d.success(c, "schema", "inspect", "--env", "skip", "--format", "{{ sql . }}")
			c.Assert(schema, qt.Contains, "legacy")
			c.Assert(schema, qt.Contains, "users_extra")
			c.Assert(schema, qt.Contains, "extra")
			c.Assert(schema, qt.Contains, "email")
		})
	}
}

func TestMigrationCompatApplyRefused(t *testing.T) {
	c := qt.New(t)
	d := newCompatMigrationDirectory(c, "CREATE TABLE users(id INTEGER PRIMARY KEY); CREATE TABLE legacy(id INTEGER PRIMARY KEY);")
	d.write(c, "schema.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY);")
	d.write(c, "atlas.hcl", `env "ci" {
 url = "sqlite://app.db"
 src = "file://schema.sql"
 dev = "sqlite://dev?mode=memory"
 lint {
  destructive { error = true }
 }
}`)
	got := d.run("schema", "apply", "--env", "ci", "--auto-approve", "--log", "{{ json .Changes }}")
	c.Assert(got.ExitCode, qt.Equals, 1, historyComment(got))
	var changes struct {
		Applied, Pending []string
		Error            *struct{ Text string }
	}
	c.Assert(json.Unmarshal([]byte(got.Stdout), &changes), qt.IsNil, historyComment(got))
	c.Assert(changes.Applied, qt.HasLen, 0)
	c.Assert(changes.Pending, qt.HasLen, 1)
	c.Assert(changes.Error, qt.IsNotNil)
	c.Assert(changes.Error.Text, qt.Contains, "lint")
}

func TestMigrationCompatSetWithoutVersion(t *testing.T) {
	c := qt.New(t)
	d := newCompatMigrationDirectory(c, "")
	c.Assert(os.Mkdir(filepath.Join(d.dir, "m"), 0o700), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(d.dir, "empty"), 0o700), qt.IsNil)
	d.write(c, "m/a_first.sql", "CREATE TABLE a (id INTEGER PRIMARY KEY);")
	d.success(c, "migrate", "hash", "--dir", "file://m")
	d.success(c, "migrate", "apply", "--dir", "file://m", "--url", "sqlite://app.db")
	d.write(c, "m/z_last.sql", "CREATE TABLE z (id INTEGER PRIMARY KEY);")
	args := []string{"migrate", "set", "--url", "sqlite://app.db", "--dir", "file://m"}
	c.Assert(d.run(args...).ExitCode, qt.Equals, 1)
	d.success(c, "migrate", "hash", "--dir", "file://m")
	c.Assert(d.success(c, args...), qt.Contains, "Current version is z (1 set)")
	c.Assert(revisionTableVersions(c, filepath.Join(d.dir, "app.db")), qt.DeepEquals, []string{"a", "z"})
	d.success(c, "migrate", "hash", "--dir", "file://empty")
	c.Assert(d.success(c, "migrate", "set", "--url", "sqlite://app.db", "--dir", "file://empty"), qt.Contains, "All revisions deleted (2 in total)")
	c.Assert(revisionTableVersions(c, filepath.Join(d.dir, "app.db")), qt.HasLen, 0)
	c.Assert(d.run(args...).Stderr, qt.Contains, "accepts 1 arg(s), received 0")
}

func TestMigrationBaselineGrantMySQL(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	_, target := scratch.database(c, "b_target")
	_, shadow := scratch.database(c, "b_shadow")
	role := fmt.Sprintf("ptah_base_%d", time.Now().UnixNano())
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE ROLE "+role)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	dir := c.TempDir()
	for file, sql := range map[string]string{
		"0000000001_items.up.sql":   "CREATE TABLE items (id INT PRIMARY KEY);",
		"0000000001_items.down.sql": "DROP TABLE items;",
		"0000000002_grant.up.sql":   "GRANT SELECT ON items TO " + role + ";",
		"0000000002_grant.down.sql": "REVOKE SELECT ON items FROM " + role + ";",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte(sql), 0o600), qt.IsNil)
	}
	run := func(args ...string) {
		c.Helper()
		cmd := append([]string{"migrations"}, args...)
		got := runPtahIn(c, append(cmd, "--db-url", target, "--migrations-dir", dir, "--migrations-table", "ops_revisions")...)
		c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	}
	run("up")
	run("drift", "--shadow-db", shadow, "--trust-replay-sql")
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), "DELETE FROM ops_revisions")
	c.Assert(err, qt.IsNil)
	run("baseline", "--version", "2", "--shadow-db", shadow, "--trust-replay-sql")
}

func TestMigrationCompatSavedPlanApplyError(t *testing.T) {
	c := qt.New(t)
	d := newCompatMigrationDirectory(c, `CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
 INSERT INTO users VALUES (1,'same'), (2,'same');`)
	d.write(c, "schema.sql", `CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
 CREATE UNIQUE INDEX uq_name ON users(name);`)
	d.success(c, "schema", "plan", "--from", "sqlite://app.db", "--to", "file://schema.sql", "-o", "review.json")
	got := d.run("schema", "apply", "--url", "sqlite://app.db", "--plan", "file://review.json", "--auto-approve", "--format", "{{ json .Changes }}")
	c.Assert(got.ExitCode, qt.Equals, 1, historyComment(got))
	var changes struct {
		Applied, Pending []string
		Error            *struct{ Stmt, Text string }
	}
	c.Assert(json.Unmarshal([]byte(got.Stdout), &changes), qt.IsNil, historyComment(got))
	c.Assert(changes.Applied, qt.HasLen, 0)
	c.Assert(changes.Pending, qt.HasLen, 1)
	c.Assert(changes.Error, qt.IsNotNil)
	c.Assert(changes.Error.Stmt, qt.Contains, "uq_name")
	c.Assert(changes.Error.Text, qt.Contains, "UNIQUE")
}
