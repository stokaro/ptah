//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// The native commands read an atlas.hcl that --config names, and resolve the
// relative paths it declares against the directory that holds it
// (stokaro/ptah#8404). Each run here starts above that directory, where files
// of the same relative names declare something else.

func TestNativeAtlasConfigRelativePaths_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	binary := filepath.Join(t.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	tests := []struct {
		name       string
		args       []string
		wantTables []string
		absent     string
	}{
		{
			name: "schema apply reads the source beside atlas.hcl",
			args: []string{"schema", "apply", "--config", "deploy/atlas.hcl", "--env", "prod",
				"--schema-file", "env://src", "--auto-approve"},
			wantTables: []string{"declared"},
			absent:     "decoy",
		},
		{
			name:       "migrations up reads the directory beside atlas.hcl",
			args:       []string{"migrations", "up", "--config", "deploy/atlas.hcl", "--env", "prod"},
			wantTables: []string{"declared"},
			absent:     "decoy",
		},
		{
			name: "a directory typed on the command line reads the working directory",
			args: []string{"migrations", "up", "--config", "deploy/atlas.hcl", "--env", "prod",
				"--migrations-dir", "migrations"},
			wantTables: []string{"decoy"},
			absent:     "declared",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := nativeAtlasPathsProject(c, "file://migrations")

			stdout, stderr, err := runCLIProcess(ctx, root, binary, test.args...)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			tables := sqliteTableNames(c, "sqlite://"+filepath.ToSlash(filepath.Join(root, "live.db")))
			for _, table := range test.wantTables {
				c.Assert(tables, qt.Contains, table)
			}
			c.Assert(tables, qt.Not(qt.Contains), test.absent)
		})
	}

	t.Run("rows beside the schema are read from a sibling directory", func(t *testing.T) {
		c := qt.New(t)
		root := nativeAtlasPathsProject(c, "file://migrations")
		elsewhere := filepath.Join(root, "elsewhere")
		c.Assert(os.Mkdir(elsewhere, 0o700), qt.IsNil)
		writeProjectFile(c, root, "deploy/schema.hcl", `schema "main" {}
table "declared" {
  schema = schema.main
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
data {
  table = table.declared
  keys  = ["id"]
  file  = "rows.yaml"
}
`)
		writeProjectFile(c, root, "deploy/rows.yaml", "- id: 7\n")
		writeProjectFile(c, root, "deploy/rows.hcl", fmt.Sprintf(
			"env \"prod\" {\n  src = \"file://schema.hcl\"\n  url = \"sqlite://%s\"\n  dev = \"sqlite://dev?mode=memory\"\n}\n",
			filepath.ToSlash(filepath.Join(root, "live.db"))))

		stdout, stderr, err := runCLIProcess(ctx, elsewhere, binary,
			"schema", "apply", "--config", "../deploy/rows.hcl", "--env", "prod",
			"--schema-file", "env://src", "--auto-approve")

		c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
		conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://"+filepath.ToSlash(filepath.Join(root, "live.db")))
		c.Assert(err, qt.IsNil)
		defer dbschema.CloseAndWarn(conn)
		var id int
		c.Assert(conn.QueryRowContext(ctx, "SELECT id FROM declared").Scan(&id), qt.IsNil)
		c.Assert(id, qt.Equals, 7)
	})
}

// TestNativeAtlasConfigRelativePaths_FailurePathE2E refuses a directory outside
// the one that holds atlas.hcl, on every verb that reads migration.dir, before
// anything reaches the database.
func TestNativeAtlasConfigRelativePaths_FailurePathE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	binary := filepath.Join(t.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	config := []string{"--config", "deploy/atlas.hcl", "--env", "prod"}
	tests := []struct {
		name string
		dir  string
		args []string
	}{
		{name: "up", args: append([]string{"migrations", "up"}, config...)},
		{name: "status", args: append([]string{"migrations", "status"}, config...)},
		{name: "down", args: append([]string{"migrations", "down", "--target", "0", "--confirm"}, config...)},
		{name: "drift", args: append([]string{"migrations", "drift"}, config...)},
		{name: "set", args: append([]string{"migrations", "set", "--version", "1"}, config...)},
		{name: "repair", args: append([]string{"migrations", "repair", "--version", "1"}, config...)},
		{name: "validate", args: append([]string{"migrations", "validate"}, config...)},
		{name: "generate", args: append([]string{"migrations", "generate", "--schema-cmd", "true"}, config...)},
		// lint takes no --config, so it reads ./atlas.hcl.
		{name: "lint", dir: "deploy", args: []string{"migrations", "lint", "--env", "prod"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := nativeAtlasPathsProject(c, "file://../migrations")

			stdout, stderr, err := runCLIProcess(ctx, filepath.Join(root, test.dir), binary, test.args...)

			c.Assert(err, qt.IsNotNil, qt.Commentf("stdout:\n%s", stdout))
			c.Assert(stderr, qt.Contains, "atlas.hcl migration.dir")
			c.Assert(stderr, qt.Contains, "outside allowed root")
			c.Assert(sqliteTableNames(c, "sqlite://"+filepath.ToSlash(filepath.Join(root, "live.db"))), qt.HasLen, 0)
		})
	}
}

// nativeAtlasPathsProject writes a project under deploy/ whose env declares the
// table "declared" through both its schema source and its migration directory,
// and beside it in the returned root the same relative names declaring "decoy".
// dirURL is the env's migration.dir.
func nativeAtlasPathsProject(c *qt.C, dirURL string) string {
	c.Helper()
	root := c.TempDir()
	writeProjectFile(c, root, "deploy/schema.sql", "CREATE TABLE declared (id INTEGER PRIMARY KEY);\n")
	writeProjectFile(c, root, "schema.sql", "CREATE TABLE decoy (id INTEGER PRIMARY KEY);\n")
	writeProjectFile(c, root, "deploy/migrations/20240101000000_declared.sql", "CREATE TABLE declared (id INTEGER PRIMARY KEY);\n")
	writeProjectFile(c, root, "migrations/20240101000000_decoy.sql", "CREATE TABLE decoy (id INTEGER PRIMARY KEY);\n")
	writeProjectFile(c, root, "deploy/atlas.hcl", fmt.Sprintf(`env "prod" {
  src = "file://schema.sql"
  url = "sqlite://%s"
  dev = "sqlite://dev?mode=memory"
  migration {
    dir = %q
  }
}
`, filepath.ToSlash(filepath.Join(root, "live.db")), dirURL))
	return root
}

func writeProjectFile(c *qt.C, root, name, content string) {
	c.Helper()
	path := filepath.Join(root, filepath.FromSlash(name))
	c.Assert(os.MkdirAll(filepath.Dir(path), 0o700), qt.IsNil)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
}
