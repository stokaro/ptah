//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestPostgresSerialToIdentityHonorsOwningSchema(t *testing.T) {
	for _, tc := range []struct {
		name, first string
	}{
		{"both gain identity", "GENERATED ALWAYS AS IDENTITY"},
		{"one gains identity", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
				"CREATE SCHEMA a", "CREATE SCHEMA b",
				"CREATE TABLE a.t(id serial PRIMARY KEY, x int)", "CREATE TABLE b.t(id serial PRIMARY KEY, x int)",
				"INSERT INTO a.t(x) VALUES (1),(2)", "INSERT INTO b.t(x) VALUES (1),(2),(3)",
			})
			path := filepath.Join(c.TempDir(), "schema.sql")
			schema := "CREATE SCHEMA a; CREATE SCHEMA b; CREATE TABLE a.t(id int " + tc.first + " PRIMARY KEY,x int); CREATE TABLE b.t(id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,x int);"
			c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
			args := []string{"schema", "apply", "--db-url", url, "--schema-file", path, "--schemas", "a,b"}
			out := runNativeExportCommand(c, append(args, "--auto-approve")...)
			for _, name := range []string{"a", "b"} {
				c.Assert(strings.Count(out, "DROP SEQUENCE \""+name+"\".\"t_id_seq\""), qt.Equals, 1, qt.Commentf("%s", out))
			}
			namedSchemaExec(c, url, "INSERT INTO b.t(x) VALUES (4)")
			c.Assert(namedSchemaCount(c, url, "SELECT id FROM b.t WHERE x=4"), qt.Equals, 4)
			c.Assert(runNativeExportCommand(c, append(args, "--dry-run")...), qt.Contains, "Schema is synced")
		})
	}
}

func TestPostgresForeignKeysOrderPersistenceChanges(t *testing.T) {
	c := qt.New(t)
	const schema = "CREATE TABLE m(id int PRIMARY KEY); CREATE TABLE a(id int PRIMARY KEY,v int CONSTRAINT a_ref REFERENCES m(id)); CREATE TABLE z(id int PRIMARY KEY,v int CONSTRAINT z_ref REFERENCES m(id));"
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	path := filepath.Join(c.TempDir(), "schema.sql")
	args := []string{"schema", "apply", "--db-url", url, "--schema-file", path, "--auto-approve"}
	c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
	runNativeExportCommand(c, args...)
	c.Assert(os.WriteFile(path, []byte(strings.ReplaceAll(schema, "CREATE TABLE", "CREATE UNLOGGED TABLE")), 0o600), qt.IsNil)
	dir := c.TempDir()
	runNativeExportCommand(c, "migrations", "generate", "--db-url", url, "--schema-file", path, "--migrations-dir", dir, "--name", "persistence")
	runNativeExportCommand(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)
	const persisted = "SELECT count(*) FROM pg_class WHERE relname IN ('a','m','z') AND relpersistence="
	c.Assert(namedSchemaCount(c, url, persisted+"'u'"), qt.Equals, 3)
	runNativeExportCommand(c, "migrations", "down", "--db-url", url, "--migrations-dir", dir, "--target", "0", "--confirm")
	c.Assert(namedSchemaCount(c, url, persisted+"'p'"), qt.Equals, 3)
}
