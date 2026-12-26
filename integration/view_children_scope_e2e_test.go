//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// An index on a materialized view and an INSTEAD OF trigger on a view belong
// to a relation that is no table. These tests hold a database built from the
// file it is compared with, pass a selector, and read the index and the
// triggers back from the catalog: an unchanged schema stays as it is, whatever
// object the selector names. The selector tests of this directory have no
// materialized view and no view that owns an index or a trigger.
//
// internal/atlasfilter/view_children_test.go holds the same selections to the
// filter without a server.

// viewChildrenTables is the schema without the children of its views, and
// viewChildrenOfViews is those children.
const (
	viewChildrenTables = `CREATE TABLE users (id int PRIMARY KEY, email text);
CREATE TABLE zzz (id int);
CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER users_ins BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION f();
CREATE MATERIALIZED VIEW mv AS SELECT id FROM users;
CREATE VIEW v AS SELECT id, email FROM users;
`
	viewChildrenOfViews = `CREATE UNIQUE INDEX mv_id ON mv (id);
CREATE TRIGGER v_ins INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION f();
`
	viewChildrenReadBack = `SELECT concat_ws(',',
(SELECT string_agg(indexname, ',' ORDER BY indexname) FROM pg_indexes WHERE schemaname = 'public' AND indexname NOT LIKE '%_pkey'),
(SELECT string_agg(tgname, ',' ORDER BY tgname) FROM pg_trigger WHERE NOT tgisinternal))`
	viewChildrenAll = "mv_id,users_ins,v_ins"
)

// newViewChildrenFixture is a database built from live, compared with the
// whole schema.
func newViewChildrenFixture(c *qt.C, live string) includeChildFixture {
	c.Helper()
	fixture := includeChildFixture{database: postgresScratchDevURL(c, "ptah_view_children")}
	execPostgresFamilySQL(c, c.Context(), fixture.database, live)
	fixture.schema = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(fixture.schema, []byte(viewChildrenTables+viewChildrenOfViews), 0o600), qt.IsNil)
	return fixture
}

// viewChildrenSelections name objects of the unchanged schema.
var viewChildrenSelections = []struct {
	name  string
	flags []string
}{
	{name: "exclude a table of its own", flags: []string{"--exclude", "public.zzz"}},
	{name: "exclude the materialized view", flags: []string{"--exclude", "public.mv"}},
	{name: "exclude the view", flags: []string{"--exclude", "public.v"}},
	{name: "exclude the index", flags: []string{"--exclude", "public.mv.mv_id"}},
	{name: "exclude the trigger", flags: []string{"--exclude", "public.v.v_ins"}},
	{name: "exclude every index", flags: []string{"--exclude", "*[type=index]"}},
	{name: "exclude every function", flags: []string{"--exclude", "*[type=function]"}},
	{name: "include every relation", flags: []string{"--include", "public.users,public.v,public.mv"}},
}

// TestSelectionKeepsTheChildrenOfAnUnchangedViewE2E applies the file to the
// database built from it, through both binaries, and compares the two through
// `schema drift`. No run plans a statement.
func TestSelectionKeepsTheChildrenOfAnUnchangedViewE2E(t *testing.T) {
	for _, row := range viewChildrenSelections {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newViewChildrenFixture(c, viewChildrenTables+viewChildrenOfViews)

			applied := fixture.apply(c, row.flags...)
			compat := fixture.compatApply(c, row.flags...)
			drifted := fixture.drift(c, row.flags...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(compat.ExitCode, qt.Equals, 0, historyComment(compat))
			c.Assert(compat.Stdout, qt.Equals, "Schema is synced, no changes to be made\n")
			c.Assert(drifted.ExitCode, qt.Equals, 0, historyComment(drifted))
			c.Assert(fixture.read(c, viewChildrenReadBack), qt.Equals, viewChildrenAll)
		})
	}
}

// TestSelectionCreatesTheChildrenOfAViewE2E applies the file with its schema
// selected to a database that holds the views without their children. The run
// creates both, as a run without the selection does.
func TestSelectionCreatesTheChildrenOfAViewE2E(t *testing.T) {
	selections := []struct {
		name  string
		flags []string
	}{
		{name: "the schema", flags: []string{"--schemas", "public"}},
		{name: "the relations", flags: []string{"--include", "public.users,public.v,public.mv"}},
	}
	for _, selection := range selections {
		t.Run(selection.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newViewChildrenFixture(c, viewChildrenTables)

			applied := fixture.apply(c, selection.flags...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(fixture.read(c, viewChildrenReadBack), qt.Equals, viewChildrenAll)
		})
	}
}

// TestCompatSelectionCreatesTheChildrenOfAViewE2E is the same apply through the
// compatibility binary. It rehearses the plan on the dev database, whose guard
// runs a trigger function only where the SQL is trusted.
func TestCompatSelectionCreatesTheChildrenOfAViewE2E(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_TRUST_REPLAY_SQL", "1")
	fixture := newViewChildrenFixture(c, viewChildrenTables)

	applied := fixture.compatApply(c, "--schema", "public")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(fixture.read(c, viewChildrenReadBack), qt.Equals, viewChildrenAll)
}

// TestMigrationsGenerateKeepsTheChildrenOfAnUnchangedViewE2E generates a
// migration for the unchanged database with a selector: there is nothing to
// write.
func TestMigrationsGenerateKeepsTheChildrenOfAnUnchangedViewE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newViewChildrenFixture(c, viewChildrenTables+viewChildrenOfViews)
	dir := c.TempDir()

	generated := runPtahIn(c, "migrations", "generate", "--db-url", fixture.database, "--schema-file", fixture.schema,
		"--migrations-dir", dir, "--name", "next", "--exclude", "public.zzz")

	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	files, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 0, historyComment(generated))
}

// TestExcludeKeepsASQLiteViewTriggerE2E applies an unchanged file with a
// selector of a table the view does not read. The trigger is what takes a
// write through the view.
func TestExcludeKeepsASQLiteViewTriggerE2E(t *testing.T) {
	c := qt.New(t)
	const schema = `CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
CREATE TABLE audit (id INTEGER PRIMARY KEY);
CREATE VIEW v AS SELECT id, email FROM users;
CREATE TRIGGER v_ins INSTEAD OF INSERT ON v BEGIN INSERT INTO users (id, email) VALUES (NEW.id, NEW.email); END;
`
	dir := c.TempDir()
	path := filepath.Join(dir, "live.db")
	sqliteExec(c, path, schema)
	file := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", "sqlite://"+filepath.ToSlash(path), "--schema-file", file,
		"--auto-approve", "--exclude", "audit")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	sqliteExec(c, path, "INSERT INTO v (id, email) VALUES (7, 'x')")
	c.Assert(countIn(c, "sqlite://"+filepath.ToSlash(path), "SELECT count(*) FROM users WHERE id = 7"), qt.Equals, 1)
}

// TestExcludeKeepsASQLServerViewTriggerE2E is
// [TestExcludeKeepsASQLiteViewTriggerE2E] on SQL Server.
func TestExcludeKeepsASQLServerViewTriggerE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	db, err := sql.Open("sqlserver", database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range append([]string{"CREATE TABLE audit (id int PRIMARY KEY)"}, sqlServerViewTriggerFixture...) {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	held := sqlServerTriggerParents(c, database)
	read := runPtahIn(c, "db", "read", "--db-url", database)
	c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(read.Stdout), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve", "--exclude", "dbo.audit")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(held, qt.DeepEquals, []string{"trg_table ON t USER_TABLE AFTER", "trg_view ON v_t VIEW INSTEAD OF"})
	c.Assert(sqlServerTriggerParents(c, database), qt.DeepEquals, held)
}

// TestSchemaApplyKeepsTheIndexOfEachNamesakeViewE2E applies a database to an
// equal one, and a file to the database built from it. Two schemas hold a
// materialized view of one name with an index of one name. Taken for one index,
// the second is planned for `DROP INDEX`.
func TestSchemaApplyKeepsTheIndexOfEachNamesakeViewE2E(t *testing.T) {
	const views = `CREATE SCHEMA a; CREATE TABLE a.t (id int); CREATE MATERIALIZED VIEW a.mv AS SELECT id FROM a.t; CREATE UNIQUE INDEX mv_id ON a.mv (id);
CREATE SCHEMA b; CREATE TABLE b.t (id int); CREATE MATERIALIZED VIEW b.mv AS SELECT id FROM b.t; CREATE UNIQUE INDEX mv_id ON b.mv (id);
`
	runs := []struct {
		name string
		args func(source, file string) []string
	}{
		{name: "a database, every object of both schemas", args: func(source, _ string) []string {
			return []string{"--to", source, "--include", "a.*", "--include", "b.*"}
		}},
		{name: "a file, the second schema", args: func(_, file string) []string { return []string{"--schema-file", file, "--schemas", "b"} }},
	}
	for _, run := range runs {
		t.Run(run.name, func(t *testing.T) {
			c := qt.New(t)
			target, source := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, target, views)
			declaredSchemaExec(c, source, views)
			args := append([]string{"schema", "apply", "--db-url", target, "--auto-approve"}, run.args(source, writeDeclaredSchemaFile(c, "schema.sql", views))...)

			applied := runPtahIn(c, args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(readScopeValue(c, target, "SELECT string_agg(schemaname || '.' || indexname, ',' ORDER BY schemaname) FROM pg_indexes WHERE indexname = 'mv_id'"),
				qt.Equals, "a.mv_id,b.mv_id")
		})
	}
}
