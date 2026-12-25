//go:build integration

package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyReadsTheMigrationDirInItsDeclaredLayout takes the desired
// state from the migration directory of a project, which another migration tool
// wrote. The database already holds what those migrations create, with a row.
// A reader that takes such a file for an Atlas one also runs the statements
// that undo it, so the desired state is empty and the plan drops the table.
func TestSchemaApplyReadsTheMigrationDirInItsDeclaredLayout(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	tests := []struct {
		format string
		files  map[string]string
	}{
		{format: "goose", files: map[string]string{
			"1_a.sql": "-- +goose Up\nCREATE TABLE a (id integer);\n-- +goose Down\nDROP TABLE a;\n",
		}},
		{format: "dbmate", files: map[string]string{
			"1_a.sql": "-- migrate:up\nCREATE TABLE a (id integer);\n-- migrate:down\nDROP TABLE a;\n",
		}},
		// The runner of golang-migrate opens no transaction around a file, so
		// a file may open its own.
		{format: "golang-migrate", files: map[string]string{
			"1_a.up.sql":   "BEGIN;\nCREATE TABLE a (id integer);\nCOMMIT;\n",
			"1_a.down.sql": "DROP TABLE a;\n",
		}},
		{format: "flyway", files: map[string]string{
			"V1__a.sql": "CREATE TABLE a (id integer);\n",
			"U1__a.sql": "DROP TABLE a;\n",
		}},
		{format: "liquibase", files: map[string]string{
			"1_a.sql": "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id integer);\n--rollback DROP TABLE a;\n",
		}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, nil)
			dev := newCleanGateDatabase(c, postgres, nil)
			project := writeLayoutProject(c, url, dev, test.format, test.files)
			runLayoutProject(c, compatCommand(), project, "migrate", "hash")
			runLayoutProject(c, compatCommand(), project, "migrate", "apply")
			namedSchemaExec(c, url, "INSERT INTO a VALUES (1)")

			runLayoutProject(c, compatCommand(), project, "schema", "apply", "--to", "env://migration.dir",
				"--exclude", "atlas_schema_revisions", "--auto-approve")
			inspected := runLayoutProject(c, compatCommand(), project, "schema", "inspect", "--url", "env://migration.dir")

			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
			c.Assert(inspected, qt.Contains, `table "a"`)
		})
	}
}

// writeLayoutProject writes a project whose migration directory holds files in
// format, and returns the path of its atlas.hcl.
func writeLayoutProject(c *qt.C, url, dev, format string, files map[string]string) string {
	c.Helper()
	root := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(root, "migrations"), 0o755), qt.IsNil)
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(root, "migrations", name), []byte(body), 0o600), qt.IsNil)
	}
	project := filepath.Join(root, "atlas.hcl")
	c.Assert(os.WriteFile(project, []byte(`env "local" {
  url = `+strconv.Quote(url)+`
  dev = `+strconv.Quote(dev)+`
  migration {
    dir    = "file://migrations"
    format = `+strconv.Quote(format)+`
  }
}
`), 0o600), qt.IsNil)
	return project
}

// runLayoutProject runs command in the environment of project, requires it to
// succeed, and returns what it wrote.
func runLayoutProject(c *qt.C, command *cobra.Command, project string, args ...string) string {
	c.Helper()
	var output bytes.Buffer
	command.SetOut(&output)
	command.SetErr(&output)
	command.SetArgs(append(args, "--env", "local", "--config", "file://"+filepath.ToSlash(project)))
	c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%v:\n%s", args, output.String()))
	return output.String()
}
