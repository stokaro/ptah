//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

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
	for _, binary := range commands {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, []string{
				"CREATE TABLE a (id integer NOT NULL)", "CREATE TABLE b (id integer NOT NULL)", "INSERT INTO a VALUES (1)",
			})
			dev := newCleanGateDatabase(c, postgres, nil)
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

// TestSchemaApplyExcludesATableNamedAsTheDatabaseMySQL names the database where
// one side has a table of that name. As in the community binary, the selector
// leaves out the table alone, on both sides, and b gets its column.
func TestSchemaApplyExcludesATableNamedAsTheDatabaseMySQL(t *testing.T) {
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
	sides := []struct {
		name, live, document string
		wantTables           int
	}{
		{name: "in the database", live: "CREATE TABLE `DATABASE` (id int NOT NULL)", document: "", wantTables: 2},
		{name: "in the document", live: "SELECT 1", document: "CREATE TABLE `DATABASE` (id int NOT NULL);\n", wantTables: 1},
	}
	for _, binary := range commands {
		for _, side := range sides {
			t.Run(binary.name+" "+side.name, func(t *testing.T) {
				c := qt.New(t)
				url := createSkipMySQLDatabase(c, admin, "ptah_exclude_name")
				dev := createSkipMySQLDatabase(c, admin, "ptah_exclude_dev")
				database := databaseNameOf(c, url)
				namedSchemaExec(c, url, "CREATE TABLE b (id int NOT NULL)")
				namedSchemaExec(c, url, "INSERT INTO b VALUES (2)")
				namedSchemaExec(c, url, strings.ReplaceAll(side.live, "DATABASE", database))
				path := filepath.Join(c.TempDir(), "schema.sql")
				c.Assert(os.WriteFile(path, []byte(strings.ReplaceAll(side.document, "DATABASE", database)+
					"CREATE TABLE b (id int NOT NULL, note int);\n"), 0o600), qt.IsNil)

				runNamedSchemaApply(c, binary.command(), binary.url, url, binary.schema, binary.source+filepath.ToSlash(path),
					"--dev-url", dev, "--exclude", database)

				c.Assert(namedSchemaCount(c, url, `SELECT count(*)
FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name IN ('b', DATABASE())`), qt.Equals, side.wantTables)
				c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM b WHERE id = 2 AND note IS NULL"), qt.Equals, 1)
			})
		}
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
