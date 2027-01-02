//go:build integration

package integration_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A migrator records what it applied in a table of the database it migrates. A
// command that compares that database with a schema has to leave the table out:
// taken for one of the user's, it was planned for DROP TABLE, and the next
// `migrate apply` found a database with tables and no history. On PostgreSQL
// and on a whole MySQL server the Atlas table stands in a schema of its own,
// which the plan dropped with it (stokaro/ptah#7743).

// historySearchPath is rawURL bound to the schema public.
func historySearchPath(c *qt.C, rawURL string) string {
	c.Helper()
	parsed, err := url.Parse(rawURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("search_path", "public")
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

const (
	historyFirst  = "CREATE TABLE q (id int);\n"
	historySecond = "CREATE TABLE q (id int);\nCREATE TABLE r (id int);\n"
)

// historyProject is a directory with a migration directory m, hashed, and the
// schema files first.sql, which m creates, and second.sql, which adds table r.
func historyProject(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "m"), 0o755), qt.IsNil)
	for name, text := range map[string]string{
		filepath.Join("m", "1.sql"): historyFirst, "first.sql": historyFirst, "second.sql": historySecond,
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
	historyRun(c, clirun.Compat, dir, "migrate", "hash", "--dir", "file://m")
	return dir
}

// historyRun runs target in dir, which must succeed, and returns its output.
func historyRun(c *qt.C, target clirun.Target, dir string, args ...string) string {
	c.Helper()
	result := clirun.Run(c, target, clirun.Options{Dir: dir}, args...)
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\n%s\n%s", args, result.Stdout, result.Stderr))
	return result.Stdout + result.Stderr
}

// checkHistoryLeftOut migrates target, declares one more table and runs every
// command that compares. The applied plan is followed by a second `migrate
// apply`, which works only while its history is there.
func checkHistoryLeftOut(c *qt.C, target, dev string) {
	c.Helper()
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")

	plans := map[string]string{
		"compat schema apply": historyRun(c, clirun.Compat, dir, "schema", "apply", "--url", target,
			"--to", "file://second.sql", "--dev-url", dev, "--dry-run"),
		"compat schema diff": historyRun(c, clirun.Compat, dir, "schema", "diff", "--from", target,
			"--to", "file://second.sql", "--dev-url", dev),
		"schema apply": historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target,
			"--schema-file", "second.sql", "--dry-run"),
		"schema plan": historyRun(c, clirun.Ptah, dir, "schema", "plan", "--db-url", target,
			"--schema-file", "second.sql", "--output", "p.json"),
		"schema diff": historyRun(c, clirun.Ptah, dir, "schema", "diff", "--from", target, "--to", "second.sql",
			"--dev-url", dev),
		"schema compare": historyRun(c, clirun.Ptah, dir, "schema", "compare", "--db-url", target,
			"--schema-file", "second.sql"),
		"migrations plan": historyRun(c, clirun.Ptah, dir, "migrations", "plan", "--db-url", target,
			"--schema-file", "second.sql"),
	}
	for command, plan := range plans {
		c.Check(plan, qt.Matches, "(?s).*CREATE TABLE (\"public\"\\.)?[\"`]r[\"`] .*", qt.Commentf("%s", command))
		c.Check(plan, qt.Not(qt.Contains), "DROP", qt.Commentf("%s", command))
		c.Check(plan, qt.Not(qt.Contains), "atlas_schema_revisions", qt.Commentf("%s", command))
	}
	historyRun(c, clirun.Ptah, dir, "schema", "drift", "--db-url", target, "--schema-file", "first.sql")
	// The other way round, the table is not created where the database
	// is the desired side.
	reverse := historyRun(c, clirun.Compat, dir, "schema", "diff", "--from", "file://second.sql", "--to", target,
		"--dev-url", dev)
	c.Check(reverse, qt.Contains, "DROP TABLE")
	c.Check(reverse, qt.Not(qt.Contains), "atlas_schema_revisions")
	historyRun(c, clirun.Compat, dir, "migrate", "diff", "none", "--dir", "file://m", "--to", target, "--dev-url", dev)
	files, err := filepath.Glob(filepath.Join(dir, "m", "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Check(files, qt.HasLen, 1)

	historyRun(c, clirun.Compat, dir, "schema", "apply", "--url", target, "--to", "file://second.sql",
		"--dev-url", dev, "--auto-approve")

	applied := historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")
	c.Check(applied, qt.Contains, "No migration files to execute")
	historyRun(c, clirun.Ptah, dir, "schema", "drift", "--db-url", target, "--schema-file", "second.sql")
	// A saved plan is refused where the database is not the one it was
	// computed from, and the history table is no difference.
	historyRun(c, clirun.Ptah, dir, "schema", "plan", "--db-url", target, "--schema-file", "first.sql", "--output", "back.json")
	historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--plan", "back.json", "--auto-approve")
	historyRun(c, clirun.Ptah, dir, "schema", "drift", "--db-url", target, "--schema-file", "first.sql")
}

func TestSchemaCommandsLeaveTheHistoryTableOutE2E(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		c := qt.New(t)
		checkHistoryLeftOut(c, sqliteScratchURL(c), sqliteScratchURL(c))
	})
	t.Run("PostgreSQL, one schema", func(t *testing.T) {
		c := qt.New(t)
		checkHistoryLeftOut(c, historySearchPath(c, postgresScratchDevURL(c, "history")),
			historySearchPath(c, postgresScratchDevURL(c, "history_dev")))
	})
	t.Run("PostgreSQL, every schema", func(t *testing.T) {
		c := qt.New(t)
		checkHistoryLeftOut(c, postgresScratchDevURL(c, "history"), postgresScratchDevURL(c, "history_dev"))
	})
	t.Run("MySQL", func(t *testing.T) {
		c := qt.New(t)
		scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
		_, target := scratch.database(c, "history")
		_, dev := scratch.database(c, "history_dev")
		checkHistoryLeftOut(c, target, dev)
	})
}

// The plan is rehearsed on the dev database, which needs the history table for
// a view that reads it, although the comparison leaves the table out.
func TestSchemaApplyRehearsesAViewOverTheHistoryTableE2E(t *testing.T) {
	c := qt.New(t)
	target, dev := postgresScratchDevURL(c, "history"), postgresScratchDevURL(c, "history_dev")
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")
	view := historyFirst + "CREATE VIEW ran AS SELECT version FROM atlas_schema_revisions.atlas_schema_revisions;\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "view.sql"), []byte(view), 0o600), qt.IsNil)

	plan := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--schema-file", "view.sql",
		"--dev-url", dev, "--auto-approve")

	c.Assert(plan, qt.Contains, `CREATE VIEW "public"."ran"`)
	c.Assert(plan, qt.Not(qt.Contains), "DROP")
}

// A schema that declares the table asks for it, and `schema inspect` writes
// such a declaration for a database that holds the table.
func TestSchemaApplyComparesADeclaredHistoryTableE2E(t *testing.T) {
	c := qt.New(t)
	target, empty := sqliteScratchURL(c), sqliteScratchURL(c)
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")
	declared := historyRun(c, clirun.Compat, dir, "schema", "inspect", "--url", target, "--format", "{{ sql . }}")
	c.Assert(declared, qt.Contains, `CREATE TABLE "atlas_schema_revisions"`)
	c.Assert(os.WriteFile(filepath.Join(dir, "declared.sql"), []byte(declared), 0o600), qt.IsNil)

	inSync := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--schema-file", "declared.sql", "--dry-run")
	created := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", empty, "--schema-file", "declared.sql", "--dry-run")

	c.Assert(inSync, qt.Contains, "no changes to be made")
	c.Assert(created, qt.Contains, `CREATE TABLE "atlas_schema_revisions"`)
}

// A database given as the desired state holds the history of what was applied
// there. The target has its own, or none.
func TestSchemaApplyFromADatabaseLeavesItsHistoryThereE2E(t *testing.T) {
	c := qt.New(t)
	source, target := sqliteScratchURL(c), sqliteScratchURL(c)
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", source, "--dir", "file://m")

	native := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")
	compat := historyRun(c, clirun.Compat, dir, "schema", "apply", "--url", target, "--to", source, "--dry-run")

	for _, plan := range []string{native, compat} {
		c.Check(plan, qt.Contains, `CREATE TABLE "q"`)
		c.Check(plan, qt.Not(qt.Contains), "atlas_schema_revisions")
	}
}

// The table is found in what the run read, so the selector that named it while
// a plan dropped it still names something.
func TestSchemaApplyTakesAnExcludeOfTheHistoryTableE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")

	plan := historyRun(c, clirun.Compat, dir, "schema", "apply", "--url", target, "--to", "file://second.sql",
		"--dev-url", "sqlite://dev?mode=memory", "--exclude", "atlas_schema_revisions", "--dry-run")

	c.Assert(plan, qt.Contains, `CREATE TABLE "r"`)
	c.Assert(plan, qt.Not(qt.Contains), "DROP")
}

// A history table under a name of the user's choice is known to a command that
// compares schemas from ptah.yaml.
func TestSchemaCommandsReadTheHistoryTableNameFromTheProjectE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir := historyProject(c)
	c.Assert(os.WriteFile(filepath.Join(dir, "ptah.yaml"), []byte("migration:\n  revisions_table: custom_revs\n"), 0o600), qt.IsNil)
	historyRun(c, clirun.Ptah, dir, "migrations", "generate", "--db-url", target, "--schema-file", "first.sql",
		"--migrations-dir", "n", "--name", "first")
	historyRun(c, clirun.Ptah, dir, "migrations", "up", "--db-url", target, "--migrations-dir", "n")
	listed := historyRun(c, clirun.Ptah, dir, "schema", "inspect", "--db-url", target)
	c.Assert(listed, qt.Contains, `"custom_revs"`)

	for _, args := range [][]string{
		{"schema", "apply", "--db-url", target, "--schema-file", "second.sql", "--dry-run"},
		{"schema", "plan", "--db-url", target, "--schema-file", "second.sql", "--dry-run"},
		{"schema", "diff", "--from", target, "--to", "second.sql"},
		{"schema", "compare", "--db-url", target, "--schema-file", "second.sql"},
	} {
		plan := historyRun(c, clirun.Ptah, dir, args...)
		c.Check(plan, qt.Contains, "CREATE TABLE", qt.Commentf("%v", args))
		c.Check(plan, qt.Not(qt.Contains), "custom_revs", qt.Commentf("%v", args))
	}
	historyRun(c, clirun.Ptah, dir, "schema", "drift", "--db-url", target, "--schema-file", "first.sql")
	page := servedPage(c, yamlExcludeFixture{dir: dir}, "schema", "serve", "--db-url", target,
		"--schema-file", "second.sql", "--addr", "127.0.0.1:0", "--refresh", "0")
	c.Assert(page, qt.Contains, "tables_added")
	c.Assert(page, qt.Not(qt.Contains), "tables_removed")
}

// The project file also names the schema the history stands in, and a table of
// the same name in another schema is the user's.
func TestSchemaCommandsTellAHistoryTableByItsSchemaE2E(t *testing.T) {
	c := qt.New(t)
	source, target := postgresScratchDevURL(c, "history"), postgresScratchDevURL(c, "history_copy")
	dir := historyProject(c)
	project := "migration:\n  revisions_table: history\n  revisions_schema: ops\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "ptah.yaml"), []byte(project), 0o600), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(dir, "n"), 0o755), qt.IsNil)
	for name, text := range map[string]string{
		"0000000001_first.up.sql":   historyFirst + "CREATE SCHEMA app;\nCREATE TABLE app.history (id int);\n",
		"0000000001_first.down.sql": "DROP SCHEMA app CASCADE;\nDROP TABLE q;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, "n", name), []byte(text), 0o600), qt.IsNil)
	}
	historyRun(c, clirun.Ptah, dir, "migrations", "up", "--db-url", source, "--migrations-dir", "n")

	for _, args := range [][]string{
		{"schema", "apply", "--db-url", source, "--schema-file", "first.sql", "--dry-run"},
		{"schema", "diff", "--from", source, "--to", "first.sql", "--dev-url", target},
	} {
		plan := historyRun(c, clirun.Ptah, dir, args...)
		c.Check(plan, qt.Contains, `DROP TABLE "app"."history"`, qt.Commentf("%v", args))
		c.Check(plan, qt.Not(qt.Contains), `"ops"`, qt.Commentf("%v", args))
	}
	copied := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")
	c.Assert(copied, qt.Contains, `CREATE TABLE "app"."history"`)
	c.Assert(copied, qt.Not(qt.Contains), `"ops"`)
}

// The plan drops a table that has a foreign key to the history, and the key
// goes with the table.
func TestSchemaApplyDropsATableThatReferencesTheHistoryE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")
	c.Assert(os.Mkdir(filepath.Join(dir, "audit"), 0o755), qt.IsNil)
	audit := "CREATE TABLE audit (version text REFERENCES atlas_schema_revisions (version));\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "audit", "0000000001_audit.up.sql"), []byte(audit), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "audit", "0000000001_audit.down.sql"), []byte("DROP TABLE audit;\n"), 0o600), qt.IsNil)
	historyRun(c, clirun.Ptah, dir, "migrations", "up", "--db-url", target, "--migrations-dir", "audit")

	applied := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", target, "--schema-file", "first.sql", "--auto-approve")

	c.Assert(applied, qt.Contains, `DROP TABLE "audit"`)
	c.Assert(applied, qt.Not(qt.Contains), "atlas_schema_revisions")
	again := historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", target, "--dir", "file://m")
	c.Assert(again, qt.Contains, "No migration files to execute")
}

// An artifact declares what it holds, so one taken from a database would
// create the history of that database wherever it is applied.
func TestSchemaPushLeavesTheHistoryOfItsDatabaseOutE2E(t *testing.T) {
	c := qt.New(t)
	registry := requiredOCIRegistry(t)
	c.Setenv("PTAH_ATLAS_REGISTRY", registry+"/ptah")
	c.Setenv("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", "1")
	source := sqliteScratchURL(c)
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", source, "--dir", "file://m")
	name := uniqueBucketName(c)

	historyRun(c, clirun.Compat, dir, "schema", "push", name, "--tag", "latest", "--url", source, "--dev-url", sqliteScratchURL(c))

	historyRun(c, clirun.Ptah, dir, "schema", "pull", "oci://"+registry+"/ptah/"+name+":latest", "--output", "pulled.hcl", "--plain-http")
	pulled, err := os.ReadFile(filepath.Join(dir, "pulled.hcl"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(pulled), qt.Contains, `table "q"`)
	c.Assert(string(pulled), qt.Not(qt.Contains), "atlas_schema_revisions")
}

// `migrations baseline` without a shadow database compares the target with the
// Go entities, and it writes the history table it is told to use.
func TestMigrationsBaselineLeavesItsHistoryTableOutE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "entities"), 0o755), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(dir, "m"), 0o755), qt.IsNil)
	for name, text := range map[string]string{
		filepath.Join("entities", "q.go"): "package entities\n\n//ptah:schema:table name=\"q\"\ntype Q struct {\n" +
			"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int64\n}\n",
		filepath.Join("m", "0000000001_q.up.sql"):   "CREATE TABLE q (id INTEGER PRIMARY KEY NOT NULL);\n",
		filepath.Join("m", "0000000001_q.down.sql"): "DROP TABLE q;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
	history := []string{"--db-url", target, "--migrations-dir", "m", "--migrations-table", "custom_revs"}
	historyRun(c, clirun.Ptah, dir, append([]string{"migrations", "up"}, history...)...)

	out := historyRun(c, clirun.Ptah, dir, append([]string{"migrations", "baseline", "--root-dir", "entities",
		"--version", "1", "--force"}, history...)...)

	c.Assert(out, qt.Contains, "Baselined 1 migration(s)")
	c.Assert(out, qt.Not(qt.Contains), "drift detected")
}

// A whole MySQL server is compared database by database. One that holds only
// the history is no database the desired schema leaves out.
func TestSchemaApplyWholeMySQLServerKeepsAHistoryDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	scratch, serverURL := wholeServerScratch(c, dbtarget.MySQLAdmin, 0)
	users, usersURL := scratch.database(c, "history_users")
	alone, aloneURL := scratch.database(c, "history_alone")
	dir := historyProject(c)
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", usersURL, "--dir", "file://m")
	historyRun(c, clirun.Compat, dir, "migrate", "apply", "--url", aloneURL, "--dir", "file://m")
	_, err := scratch.admin.ExecContext(c.Context(), "DROP TABLE `"+alone+"`.`q`")
	c.Assert(err, qt.IsNil)
	desired := "CREATE DATABASE `" + users + "`;\nCREATE TABLE `" + users + "`.`q` (id int);\n" +
		"CREATE TABLE `" + users + "`.`r` (id int);\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "server.sql"), []byte(desired), 0o600), qt.IsNil)

	plan := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", serverURL, "--schema-file", "server.sql",
		"--schemas", users+","+alone, "--dry-run")

	c.Assert(plan, qt.Contains, "CREATE TABLE `"+users+"`.`r`")
	c.Assert(plan, qt.Not(qt.Contains), "DROP")

	// A database that holds the history beside other tables is not dropped
	// with it, although the desired schema leaves the database out.
	c.Assert(os.WriteFile(filepath.Join(dir, "none.sql"), []byte("CREATE DATABASE `"+alone+"`;\n"), 0o600), qt.IsNil)
	refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "schema", "apply", "--db-url", serverURL,
		"--schema-file", "none.sql", "--schemas", users+","+alone, "--auto-approve")
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, `cannot drop database "`+users+`": it would remove table `+users+
		".atlas_schema_revisions, which records the applied migrations")
	excluded := historyRun(c, clirun.Ptah, dir, "schema", "apply", "--db-url", serverURL,
		"--schema-file", "none.sql", "--schemas", users+","+alone, "--exclude", users, "--dry-run")
	c.Assert(excluded, qt.Not(qt.Contains), "DROP")
}
