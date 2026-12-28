//go:build integration

package partitionof_test

import (
	qt "github.com/frankban/quicktest"
	"os"
	"path/filepath"
	"testing"

	"ptah.run/internal/dbtarget"
)

func TestHistoryTablesAndChildrenE2E(t *testing.T) {
	c := qt.New(t)
	dev := newScratch(c, dbtarget.PostgreSQL)
	dev.exec(c, `CREATE TABLE schema_migrations(id int);
	ALTER TABLE schema_migrations ENABLE ROW LEVEL SECURITY;
	CREATE POLICY ro ON schema_migrations FOR SELECT USING (true);
	CREATE TRIGGER audit_revs BEFORE UPDATE ON schema_migrations FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger();
	CREATE TABLE users(id int PRIMARY KEY);`)
	out, _, err := ptahStreams("schema", "inspect", "--db-url", dev.url, "--format", "sql")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "users")
	c.Assert(out, qt.Not(qt.Contains), "schema_migrations")
	c.Assert(out, qt.Not(qt.Contains), "audit_revs")
	dev.assertSynced(c, "CREATE TABLE users(id int PRIMARY KEY);")

	dev.exec(c, "CREATE SCHEMA audit; CREATE TABLE audit.schema_seeds(id int);")
	out, err = ptah("schema", "apply", "--db-url", dev.url, "--schemas", "public,audit", "--schema-file", writeSchema(c, "CREATE TABLE audit.schema_seeds(id int);"), "--dry-run")
	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(err.Error(), qt.Contains, "bookkeeping")
	c.Assert(err.Error(), qt.Contains, "schema_seeds")
}

func TestMigrationHistoryOnlyInItsOwnSchemaE2E(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
	}{
		{"default", nil}, {"explicit", []string{"--migrations-schema", "public"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dev := newScratch(c, dbtarget.PostgreSQL)
			const desired = "CREATE SCHEMA audit; CREATE TABLE audit.history(id int PRIMARY KEY);"
			dev.exec(c, desired+" CREATE TABLE public.history(version int);")
			dir := t.TempDir()
			args := []string{"migrations", "generate", "--migrations-dir", dir, "--db-url", dev.url, "--schemas", "public,audit", "--schema-file", writeSchema(c, desired), "--migrations-table", "history"}
			out, err := ptah(append(args, test.args...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			files, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 0, qt.Commentf("%s", out))
		})
	}
}

func TestLintReadsSchemasCreatedByReplayE2E(t *testing.T) {
	c := qt.New(t)
	dev := newScratch(c, dbtarget.PostgreSQL)
	dir := t.TempDir()
	for _, file := range []struct{ name, sql string }{
		{"0000000001_init.down.sql", "DROP SCHEMA app CASCADE; DROP TABLE public.users;"},
		{"0000000002_drop.down.sql", "ALTER TABLE app.users ADD COLUMN n int NOT NULL;"},
		{"0000000003_alter.down.sql", "ALTER TABLE app.users ALTER COLUMN m TYPE int;"},
		{"0000000001_init.up.sql", `CREATE SCHEMA app;
			CREATE TABLE public.users(id int PRIMARY KEY,n int NOT NULL);
			CREATE TABLE app.users(id int PRIMARY KEY,n int NOT NULL,m int NOT NULL);
			CREATE VIEW app.v_n AS SELECT n FROM app.users;`},
		{"0000000002_drop.up.sql", "ALTER TABLE app.users DROP COLUMN n CASCADE;"},
		{"0000000003_alter.up.sql", "ALTER TABLE app.users ALTER COLUMN m TYPE bigint;"},
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, file.name), []byte(file.sql), 0o600), qt.IsNil)
	}
	out, err := ptah("migrations", "lint", "--dir", dir, "--dev-url", dev.url)
	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "dependency/drop-column-in-use")
	c.Assert(out, qt.Contains, "v_n")
	c.Assert(out, qt.Contains, "rewrite/alter-column-type")
}

func TestPolicyWithoutSwitchOnUnprotectedTableE2E(t *testing.T) {
	c := qt.New(t)
	dev := newScratch(c, dbtarget.PostgreSQL)
	const table = "CREATE TABLE t(id integer PRIMARY KEY);"
	dev.exec(c, table)
	path := writeSchema(c, table+" CREATE POLICY p ON t USING (id>0);")
	for _, args := range [][]string{{"apply", "--auto-approve"}, {"compare"}} {
		cmd := append([]string{"schema"}, args...)
		out, err := ptah(append(cmd, "--schema-file", path, "--db-url", dev.url)...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "row-level security is off", qt.Commentf("%s", args[0]))
	}
	out, err := ptah("schema", "drift", "--schema-file", path, "--db-url", dev.url)
	c.Assert(err, qt.ErrorMatches, "schema drift detected")
	c.Assert(out, qt.Contains, "row-level security is off")
}
