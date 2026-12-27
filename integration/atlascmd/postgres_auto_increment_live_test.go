//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestPostgresAutoIncrementKeyOnFirstApply(t *testing.T) {
	const models = "package models\n\n//ptah:schema:table name=\"t\"\ntype T struct {\n //ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\" auto_increment=\"true\"\n ID int\n}\n"
	root := t.TempDir()
	c := qt.New(t)
	c.Assert(os.WriteFile(filepath.Join(root, "model.go"), []byte(models), 0o600), qt.IsNil)
	t.Run("schema apply", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		out := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--root-dir", root, "--auto-approve")
		c.Assert(out, qt.Contains, "SERIAL")
		c.Assert(out, qt.Not(qt.Contains), "was skipped")
		checkGeneratedKey(c, url, root)
	})
	t.Run("generated migration", func(t *testing.T) {
		c := qt.New(t)
		url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
		dir := c.TempDir()
		runNativeExportCommand(c, "migrations", "generate", "--migrations-dir", dir, "--db-url", url, "--root-dir", root, "--name", "create")
		runNativeExportCommand(c, "migrations", "up", "--migrations-dir", dir, "--db-url", url)
		checkGeneratedKey(c, url, root)
	})
}

func checkGeneratedKey(c *qt.C, url, root string) {
	c.Helper()
	namedSchemaExec(c, url, "INSERT INTO t DEFAULT VALUES")
	c.Assert(namedSchemaCount(c, url, "SELECT id FROM t"), qt.Equals, 1)
	out := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--root-dir", root, "--dry-run")
	c.Assert(out, qt.Contains, "Schema is synced")
}
