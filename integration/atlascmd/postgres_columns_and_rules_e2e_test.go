//go:build integration

package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

func TestSchemaApplyRejectsInvalidColumnBeforeDroppingDefault(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
		"CREATE TABLE t(id int PRIMARY KEY, x text DEFAULT '00000000-0000-0000-0000-000000000000')",
	})
	desired := filepath.Join(c.TempDir(), "schema.yaml")
	const yaml = "tables:\n  t:\n    columns:\n      id: {type: INTEGER, primary: true}\n      x: {type: uuid, default: 00000000-0000-0000-0000-000000000000, collate: '\"C', not_null: true}\n"
	c.Assert(os.WriteFile(desired, []byte(yaml), 0o600), qt.IsNil)
	var out bytes.Buffer
	cmd := root.NewRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"schema", "apply", "--db-url", url, "--schema-file", desired, "--auto-approve"})
	c.Assert(cmd.ExecuteContext(c.Context()), qt.ErrorMatches, "(?s).*invalid collation name.*", qt.Commentf("%s", out.String()))
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_attribute WHERE attrelid='t'::regclass AND attname='x' AND atthasdef"), qt.Equals, 1)
}

func TestPostgresMultiActionRuleInMigrations(t *testing.T) {
	const body = "CREATE TABLE t(a int);\nCREATE TABLE l(a int);\n" +
		"CREATE RULE r AS ON INSERT TO t DO ALSO (INSERT INTO l VALUES (1); INSERT INTO l VALUES (2));\n" +
		"INSERT INTO t VALUES (1);\n" +
		"CREATE OR REPLACE RULE r AS ON INSERT TO t DO INSTEAD (DELETE FROM l WHERE a = 1; UPDATE l SET a=3;);\n" +
		"INSERT INTO t VALUES (2);\n"
	t.Run("native", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		dir := c.TempDir()
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_rule.up.sql"), []byte(body), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_rule.down.sql"), []byte("DROP TABLE t,l;\n"), 0o600), qt.IsNil)
		runNativeExportCommand(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)
		c.Assert(namedSchemaCount(c, url, "SELECT sum(a) FROM l"), qt.Equals, 3)
		c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM t"), qt.Equals, 1)
	})
	t.Run("compat", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		dir := writeHashedLayoutDirectory(c, "atlas", map[string]string{"20260101000000_rule.sql": body})
		out, err := runCompat(c, "migrate", "apply", "--dir", "file://"+filepath.ToSlash(dir), "--url", url)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(namedSchemaCount(c, url, "SELECT sum(a) FROM l"), qt.Equals, 3)
		c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM t"), qt.Equals, 1)
	})
}

func TestPostgresCopyFromStdinRefusedBeforeMigrations(t *testing.T) {
	const body = "CREATE TABLE copy_rows(id int);\nCOPY copy_rows FROM stdin;\n1\n2\n\\.\n"
	t.Run("native", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		dir := c.TempDir()
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_dump.up.sql"), []byte(body), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_dump.down.sql"), []byte("DROP TABLE copy_rows;\n"), 0o600), qt.IsNil)
		var out bytes.Buffer
		cmd := root.NewRootCommand()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs([]string{"migrations", "up", "--db-url", url, "--migrations-dir", dir, "--tx-mode", "none"})
		err := cmd.ExecuteContext(c.Context())
		c.Assert(err, qt.ErrorMatches, "(?s).*0000000001_dump.up.sql.*statement 2.*pg_dump --inserts.*", qt.Commentf("%s", out.String()))
		c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_class WHERE relname='copy_rows'"), qt.Equals, 0)
	})
	t.Run("compat", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		dir := writeHashedLayoutDirectory(c, "atlas", map[string]string{"20260101000000_dump.sql": body})
		out, err := runCompat(c, "migrate", "apply", "--dir", "file://"+filepath.ToSlash(dir), "--url", url, "--tx-mode", "none")
		c.Assert(err, qt.ErrorMatches, "(?s).*20260101000000_dump.sql.*statement 2.*pg_dump --inserts.*", qt.Commentf("%s", out))
		c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_class WHERE relname='copy_rows'"), qt.Equals, 0)
	})
}
