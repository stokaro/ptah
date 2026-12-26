//go:build integration

package atlas_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyLeavesOutTheConnectedDatabaseMySQL applies a document with a
// selector that names the database of the URL, which the read of one database
// does not list. The database holds the declared table a, without the column
// the document gives it, and the undeclared b.
func TestSchemaApplyLeavesOutTheConnectedDatabaseMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	commands := []struct {
		name    string
		command func() *cobra.Command
		url     string
		schema  string
		// source stands in front of the path of the document.
		source string
	}{
		{name: "ptah", command: root.NewRootCommand, url: "--db-url", schema: "--schema-file"},
		{name: "ptah-compat", command: compatCommand, url: "--url", schema: "--to", source: "file://"},
	}
	documents := []struct {
		file string
		body string
	}{
		{file: "schema.hcl", body: `schema "DATABASE" {}
table "a" {
  schema = schema.DATABASE
  column "id" { type = int }
  column "note" { type = int }
}
table "c" {
  schema = schema.DATABASE
  column "id" { type = int }
}
`},
		{file: "schema.sql", body: "CREATE TABLE a (id int NOT NULL, note int NOT NULL);\nCREATE TABLE c (id int NOT NULL);\n"},
	}
	selections := []struct {
		selector string
		want     string
	}{
		{selector: "DATABASE", want: "a,b"},
		{selector: "DATABASE.*", want: "a,b"},
		{selector: "DATABASE.a", want: "a,c"},
	}
	for _, binary := range commands {
		for _, document := range documents {
			for _, selection := range selections {
				t.Run(binary.name+" "+document.file+" "+selection.selector, func(t *testing.T) {
					c := qt.New(t)
					url := createSkipMySQLDatabase(c, admin, "ptah_exclude_app")
					dev := createSkipMySQLDatabase(c, admin, "ptah_exclude_dev")
					database := databaseNameOf(c, url)
					namedSchemaExec(c, url, "CREATE TABLE a (id int NOT NULL)")
					namedSchemaExec(c, url, "CREATE TABLE b (id int NOT NULL)")
					namedSchemaExec(c, url, "INSERT INTO a VALUES (1)")
					path := filepath.Join(c.TempDir(), document.file)
					body := strings.ReplaceAll(document.body, "DATABASE", database)
					c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)

					runNamedSchemaApply(c, binary.command(), binary.url, url, binary.schema, binary.source+filepath.ToSlash(path),
						"--dev-url", dev, "--exclude", strings.ReplaceAll(selection.selector, "DATABASE", database))

					c.Assert(textFrom(c, url, `SELECT group_concat(table_name ORDER BY table_name)
FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name IN ('a', 'b', 'c')`), qt.Equals, selection.want)
					c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
					c.Assert(namedSchemaCount(c, url, `SELECT count(*)
FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'a'`), qt.Equals, 1)
				})
			}
		}
	}
}

// TestSchemaApplyLeavesOutTheConnectedSchemaPostgreSQL is the other direction:
// the read of a PostgreSQL database lists public, and SQL that creates bare
// tables does not declare it. Taken out of the database's side alone, the table
// that stands there is created again, and the apply fails.
func TestSchemaApplyLeavesOutTheConnectedSchemaPostgreSQL(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	commands := []struct {
		name    string
		command func() *cobra.Command
		url     string
		schema  string
		// source stands in front of the path of the document.
		source string
	}{
		{name: "ptah", command: root.NewRootCommand, url: "--db-url", schema: "--schema-file"},
		{name: "ptah-compat", command: compatCommand, url: "--url", schema: "--to", source: "file://"},
	}
	// A URL that names the schema binds the run to it. The owner of the schema and
	// a grant on it have its name too, and are no objects in it.
	urls := []struct{ name, query string }{
		{name: "every schema"},
		{name: "one schema", query: "&search_path=public"},
	}
	for _, binary := range commands {
		for _, connection := range urls {
			t.Run(binary.name+" "+connection.name, func(t *testing.T) {
				c := qt.New(t)
				url := newCleanGateDatabase(c, postgres, []string{
					"CREATE TABLE a (id integer NOT NULL)", "CREATE TABLE b (id integer NOT NULL)", "INSERT INTO a VALUES (1)",
				})
				dev := newCleanGateDatabase(c, postgres, nil)
				url, dev = url+connection.query, dev+connection.query
				path := filepath.Join(c.TempDir(), "schema.sql")
				c.Assert(os.WriteFile(path, []byte("CREATE TABLE a (id integer NOT NULL, note text);\n"+
					"CREATE TABLE c (id integer NOT NULL);\n"), 0o600), qt.IsNil)

				runNamedSchemaApply(c, binary.command(), binary.url, url, binary.schema, binary.source+filepath.ToSlash(path),
					"--dev-url", dev, "--exclude", "public")

				c.Assert(textFrom(c, url, `SELECT string_agg(table_name, ',' ORDER BY table_name)
	FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('a', 'b', 'c')`), qt.Equals, "a,b")
				c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM a"), qt.Equals, 1)
			})
		}
	}
}

// TestSchemaApplyLeavesOutADatabaseWithAGrantMySQL names a database that a grant
// names too. The grant is no object in the database, so the selector still means
// the database, and nothing is planned.
func TestSchemaApplyLeavesOutADatabaseWithAGrantMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	url := createSkipMySQLDatabase(c, admin, "ptah_exclude_grant")
	database := databaseNameOf(c, url)
	account := "'" + database[len(database)-12:] + "'@'%'"
	server, err := dbschema.ConnectToDatabase(c.Context(), admin)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		defer dbschema.CloseAndWarn(server)
		_, dropErr := server.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+account)
		c.Check(dropErr, qt.IsNil)
	})
	for _, statement := range []string{
		"CREATE TABLE a (id int NOT NULL)", "CREATE TABLE b (id int NOT NULL)",
		"CREATE USER " + account + " IDENTIFIED BY 'Ptah-exclude-1'", "GRANT SELECT ON `" + database + "`.* TO " + account,
	} {
		namedSchemaExec(c, url, statement)
	}
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte("CREATE TABLE a (id int NOT NULL, note int);\n"), 0o600), qt.IsNil)

	runNamedSchemaApply(c, root.NewRootCommand(), "--db-url", url, "--schema-file", path, "--exclude", database)

	c.Assert(namedSchemaCount(c, url, `SELECT count(*)
FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name IN ('a', 'b')`), qt.Equals, 2)
	c.Assert(namedSchemaCount(c, url, `SELECT count(*)
FROM information_schema.columns WHERE table_schema = DATABASE() AND column_name = 'note'`), qt.Equals, 0)
}

// TestMigrateDiffKeepsAnExtensionOfAnotherSchemaPostgreSQL compares a directory
// that installs pg_trgm in extensions with a document that leaves its schema
// out. Neither excluded schema moves, drops or creates the extension.
func TestMigrateDiffKeepsAnExtensionOfAnotherSchemaPostgreSQL(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	for _, excluded := range []string{"public", "extensions"} {
		t.Run(excluded, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", excluded)
			t.Chdir(c.TempDir())
			c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)
			c.Assert(os.WriteFile("migrations/1_live.sql", []byte("CREATE SCHEMA extensions;\nCREATE EXTENSION pg_trgm SCHEMA extensions;\n"+
				"CREATE TABLE a (id integer NOT NULL);\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("schema.sql", []byte("CREATE SCHEMA extensions;\nCREATE EXTENSION pg_trgm;\nCREATE TABLE a (id integer NOT NULL);\n"), 0o600), qt.IsNil)
			dev := newCleanGateDatabase(c, postgres, nil)

			for _, args := range [][]string{
				{"migrate", "hash", "--dir", "file://migrations"},
				{"migrate", "diff", "next", "--dir", "file://migrations", "--to", "file://schema.sql", "--dev-url", dev},
			} {
				var output bytes.Buffer
				command := compatCommand()
				command.SetOut(&output)
				command.SetErr(&output)
				command.SetArgs(args)
				c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", output.String()))
			}

			written, err := filepath.Glob("migrations/*.sql")
			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.DeepEquals, []string{filepath.FromSlash("migrations/1_live.sql")})
		})
	}
}

// TestSchemaApplyExcludesWhatTheDocumentPlacesElsewherePostgreSQL excludes a
// schema that the two sides describe differently. pg_trgm is installed in
// extensions, and the document leaves its schema out, which means public. The
// document creates app.a without the schema app.
func TestSchemaApplyExcludesWhatTheDocumentPlacesElsewherePostgreSQL(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	commands := []struct {
		name    string
		command func() *cobra.Command
		url     string
		schema  string
		// source stands in front of the path of the document.
		source string
	}{
		{name: "ptah", command: root.NewRootCommand, url: "--db-url", schema: "--schema-file"},
		{name: "ptah-compat", command: compatCommand, url: "--url", schema: "--to", source: "file://"},
	}
	exclusions := []struct {
		name, exclude, document string
		wantNote                int
	}{
		{
			name: "the schema an extension is declared in", exclude: "public,app",
			document: "CREATE SCHEMA extensions;\nCREATE EXTENSION IF NOT EXISTS pg_trgm;\nCREATE TABLE users (id integer NOT NULL, note text);\n",
		},
		{
			name: "the schema an extension is installed in", exclude: "extensions,app", wantNote: 1,
			document: "CREATE EXTENSION IF NOT EXISTS pg_trgm;\nCREATE TABLE users (id integer NOT NULL, note text);\n",
		},
		{
			name: "a schema the document does not declare", exclude: "extensions,app", wantNote: 1,
			document: "CREATE TABLE app.a (id integer NOT NULL, note text);\nCREATE TABLE users (id integer NOT NULL, note text);\n",
		},
	}
	for _, binary := range commands {
		for _, exclusion := range exclusions {
			t.Run(binary.name+" "+exclusion.name, func(t *testing.T) {
				c := qt.New(t)
				url := newCleanGateDatabase(c, postgres, []string{
					"CREATE SCHEMA extensions", "CREATE EXTENSION pg_trgm SCHEMA extensions", "CREATE TABLE users (id integer NOT NULL)",
					"CREATE SCHEMA app", "CREATE TABLE app.a (id integer NOT NULL)", "INSERT INTO app.a VALUES (1)",
				})
				dev := newCleanGateDatabase(c, postgres, nil)
				path := filepath.Join(c.TempDir(), "schema.sql")
				c.Assert(os.WriteFile(path, []byte(exclusion.document), 0o600), qt.IsNil)

				runNamedSchemaApply(c, binary.command(), binary.url, url, binary.schema, binary.source+filepath.ToSlash(path),
					"--dev-url", dev, "--exclude", exclusion.exclude)

				c.Assert(textFrom(c, url, `SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
WHERE e.extname = 'pg_trgm'`), qt.Equals, "extensions")
				c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM app.a"), qt.Equals, 1)
				c.Assert(namedSchemaCount(c, url, `SELECT count(*) FROM information_schema.columns
WHERE table_schema = 'app' AND column_name = 'note'`), qt.Equals, 0)
				c.Assert(namedSchemaCount(c, url, `SELECT count(*) FROM information_schema.columns
WHERE table_schema = 'public' AND table_name = 'users' AND column_name = 'note'`), qt.Equals, exclusion.wantNote)
			})
		}
	}
}

// TestExcludePatternThatMatchesTheDevDatabaseMySQL excludes *_test with a dev
// database of such a name. The user did not choose that name for the objects, so
// the pattern means tables, in the file of migrate diff and in a diff from a file.
func TestExcludePatternThatMatchesTheDevDatabaseMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", "*_test")
	t.Chdir(c.TempDir())
	dev := createSkipMySQLDatabase(c, admin, "ptah_exclude_dev")
	server, err := dbschema.ConnectToDatabase(c.Context(), admin)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(server)
	name := databaseNameOf(c, dev) + "_test"
	_, err = server.ExecContext(c.Context(), "CREATE DATABASE `"+name+"`")
	c.Assert(err, qt.IsNil)
	defer func() {
		_, dropErr := server.ExecContext(context.WithoutCancel(c.Context()), "DROP DATABASE IF EXISTS `"+name+"`")
		c.Check(dropErr, qt.IsNil)
	}()
	dev = strings.Replace(dev, databaseNameOf(c, dev), name, 1)
	live := createSkipMySQLDatabase(c, admin, "ptah_exclude_live")
	namedSchemaExec(c, live, "CREATE TABLE orders (id int NOT NULL)")
	c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)
	c.Assert(os.WriteFile("migrations/1_live.sql", []byte("CREATE TABLE orders (id int NOT NULL);\nCREATE TABLE b_test (id int NOT NULL);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE orders (id int NOT NULL, note int);\nCREATE TABLE a_test (id int NOT NULL);\n"), 0o600), qt.IsNil)
	run := func(args ...string) string {
		var output bytes.Buffer
		command := compatCommand()
		command.SetOut(&output)
		command.SetErr(&output)
		command.SetArgs(args)
		c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", output.String()))
		return output.String()
	}
	run("migrate", "hash", "--dir", "file://migrations")

	run("migrate", "diff", "next", "--dir", "file://migrations", "--to", "file://schema.sql", "--dev-url", dev)
	printed := run("schema", "diff", "--from", "file://schema.sql", "--to", live, "--dev-url", dev, "--exclude", "*_test")

	written, err := filepath.Glob("migrations/*next.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.HasLen, 1)
	body, err := os.ReadFile(written[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Contains, "ADD COLUMN `note`")
	c.Assert(string(body), qt.Not(qt.Contains), "_test")
	c.Assert(printed, qt.Contains, "DROP COLUMN `note`")
	c.Assert(printed, qt.Not(qt.Contains), "_test")
}
