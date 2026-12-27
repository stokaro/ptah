//go:build integration

package atlas_test

import (
	"bytes"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

func TestSchemaInspectSplitKeepsPostgresObjectsInTheirSchema(t *testing.T) {
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
				"CREATE SCHEMA app",
				"CREATE SCHEMA other",
				"CREATE TABLE other.shared (id integer PRIMARY KEY)",
				"CREATE TABLE app.users (id integer PRIMARY KEY, parent_id integer REFERENCES other.shared(id))",
				"CREATE INDEX users_parent ON app.users (parent_id)",
				"ALTER TABLE app.users ENABLE ROW LEVEL SECURITY",
				"CREATE POLICY pp ON app.users USING (id > 0)",
			})
			dir := c.TempDir()
			runNativeExportCommand(c, "schema", "inspect", "--db-url", url, "--schemas", "other,app", "--format", format, "--out-dir", dir, "--split", "schema")

			output := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--schemas", "app", "--schema-file", filepath.Join(dir, "app."+format), "--dry-run")

			c.Assert(output, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}

func runNativeExportCommand(c *qt.C, args ...string) string {
	c.Helper()
	var output bytes.Buffer
	cmd := root.NewRootCommand()
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs(args)
	c.Assert(cmd.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", output.String()))
	return output.String()
}
