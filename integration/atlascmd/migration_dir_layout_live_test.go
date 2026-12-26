//go:build integration

package atlas_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"regexp"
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

// TestSchemaApplyRefusesAMigrationDirItsLayoutDoesNotRead declares a layout
// that reads none of the files the directory holds. Read as an empty desired
// state, the directory would drop the table and its row.
func TestSchemaApplyRefusesAMigrationDirItsLayoutDoesNotRead(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	tests := []struct {
		name   string
		format string
		files  map[string]string
		unread string
	}{
		{name: "Atlas files as golang-migrate", format: "golang-migrate",
			files: map[string]string{"1_a.sql": "CREATE TABLE a (id integer);\n"}, unread: "1_a.sql"},
		{name: "golang-migrate files as flyway", format: "flyway",
			files:  map[string]string{"1_a.up.sql": "CREATE TABLE a (id integer);\n", "1_a.down.sql": "DROP TABLE a;\n"},
			unread: "1_a.down.sql, 1_a.up.sql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, []string{"CREATE TABLE a (id integer)", "INSERT INTO a VALUES (1)"})
			dev := newCleanGateDatabase(c, postgres, nil)
			project := writeLayoutProject(c, url, dev, test.format, test.files)
			command := compatCommand()
			command.SetOut(io.Discard)
			command.SetErr(io.Discard)
			command.SetArgs([]string{"schema", "apply", "--to", "env://migration.dir", "--auto-approve",
				"--env", "local", "--config", "file://" + filepath.ToSlash(project)})

			err := command.ExecuteContext(c.Context())

			c.Assert(err, qt.ErrorMatches, `.*the `+test.format+` layout reads none of them: `+regexp.QuoteMeta(test.unread)+`; .*`)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
		})
	}
}

// TestSchemaApplyRefusesAMigrationDirOfAnotherLayout declares a layout that
// reads the files of another tool and takes the markers of that tool for
// comments. Each migration then runs and is undone, and the empty schema would
// drop the table and its row.
func TestSchemaApplyRefusesAMigrationDirOfAnotherLayout(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	goose := map[string]string{
		"1_a.sql": "-- +goose Up\nCREATE TABLE a (id integer);\n-- +goose Down\nDROP TABLE a;\n",
	}
	dbmate := map[string]string{
		"1_a.sql": "-- migrate:up\nCREATE TABLE a (id integer);\n-- migrate:down\nDROP TABLE a;\n",
	}
	tests := []struct {
		name   string
		format string
		files  map[string]string
		owner  string
	}{
		{name: "goose files as atlas", format: "atlas", files: goose, owner: "goose"},
		{name: "goose files as liquibase", format: "liquibase", files: goose, owner: "goose"},
		{name: "dbmate files as atlas", format: "atlas", files: dbmate, owner: "dbmate"},
		{name: "dbmate files as goose", format: "goose", files: dbmate, owner: "dbmate"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, []string{"CREATE TABLE a (id integer)", "INSERT INTO a VALUES (1)"})
			dev := newCleanGateDatabase(c, postgres, nil)
			project := writeLayoutProject(c, url, dev, test.format, test.files)
			command := compatCommand()
			command.SetOut(io.Discard)
			command.SetErr(io.Discard)
			command.SetArgs([]string{"schema", "apply", "--to", "env://migration.dir", "--auto-approve",
				"--env", "local", "--config", "file://" + filepath.ToSlash(project)})

			err := command.ExecuteContext(c.Context())

			c.Assert(err, qt.ErrorMatches, `.*: migration file 1_a\.sql has the markers of `+test.owner+`, and the `+test.format+
				` layout runs .* set migration\.format to `+test.owner+` .*`)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
		})
	}
}

// TestMigrateRefusesTheRollbackOfAnotherTool gives `migrate apply` and `migrate
// diff` a Goose file in the Atlas layout, which is the default. The file runs
// whole, as the community binary runs it: its rollback drops the table that was
// there before, with its row, and `migrate diff` replays an empty schema and
// writes the tables again.
func TestMigrateRefusesTheRollbackOfAnotherTool(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	for _, args := range [][]string{
		{"migrate", "apply", "--allow-dirty"},
		{"migrate", "diff", "next", "--to", "file://schema.sql"},
	} {
		t.Run(args[1], func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, []string{"CREATE TABLE a (id integer)", "INSERT INTO a VALUES (1)"})
			project := writeLayoutProject(c, url, newCleanGateDatabase(c, postgres, nil), "atlas", map[string]string{
				"1_a.sql": "-- +goose Up\nCREATE TABLE IF NOT EXISTS a (id integer);\n-- +goose Down\nDROP TABLE a;\n",
			})
			root := filepath.Dir(project)
			c.Assert(os.WriteFile(filepath.Join(root, "schema.sql"), []byte("CREATE TABLE a (id integer);\n"), 0o600), qt.IsNil)
			runLayoutProject(c, compatCommand(), project, "migrate", "hash")
			c.Chdir(root)
			command := compatCommand()
			command.SetOut(io.Discard)
			command.SetErr(io.Discard)
			command.SetArgs(append(args, "--env", "local", "--config", "file://"+filepath.ToSlash(project)))

			err := command.ExecuteContext(c.Context())

			c.Assert(err, qt.ErrorMatches, `(?s).*migration file 1_a\.sql has the markers of goose, and the atlas layout runs the rollback `+
				`in it with the migration; add \?format=goose to the directory URL, or set migration\.format to goose in the project file.*`)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
			files, err := filepath.Glob(filepath.Join(root, "migrations", "*.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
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
