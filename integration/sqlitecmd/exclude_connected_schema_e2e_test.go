//go:build integration

package sqlitecmd_test

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
)

const (
	excludedSchemaLive = `CREATE TABLE a (id integer NOT NULL);
CREATE TABLE b (id integer NOT NULL);
INSERT INTO a VALUES (1);
INSERT INTO b VALUES (2);`
	excludedSchemaTables = `SELECT group_concat(name, ',') FROM (
  SELECT name FROM sqlite_schema WHERE name IN ('a', 'b', 'c') ORDER BY name)`
	excludedSchemaRows = `SELECT count(*) FROM a`
)

// excludedSchemaDocuments declare the table a with a column the database lacks,
// and the table c. HCL has to declare main, and SQL declares no schema. The
// read of an SQLite file reports none either.
var excludedSchemaDocuments = map[string]string{
	"schema.hcl": `schema "main" {}
table "a" {
  schema = schema.main
  column "id" { type = integer }
  column "note" {
    type = text
    null = true
  }
}
table "c" {
  schema = schema.main
  column "id" { type = integer }
}
`,
	"schema.sql": "CREATE TABLE a (id integer NOT NULL, note text);\nCREATE TABLE c (id integer NOT NULL);\n",
}

// nativeCommand is a new command tree of ptah.
func nativeCommand() *cobra.Command { return root.NewRootCommand() }

// compatCommand is a new command tree of ptah-compat.
func compatCommand() *cobra.Command { return atlas.NewCompatCommand("atlas") }

// TestSchemaApplyLeavesOutTheConnectedSchema applies a document with a selector
// that names the schema of the file, main, or tables in it. The schema has to
// leave both sides: left on the database's side alone, its tables are dropped,
// and left on the document's side alone, they are created again.
func TestSchemaApplyLeavesOutTheConnectedSchema(t *testing.T) {
	commands := []struct {
		name    string
		command func() *cobra.Command
		url     string
		schema  string
		// source stands in front of the path of the document.
		source string
	}{
		{name: "ptah", command: nativeCommand, url: "--db-url", schema: "--schema-file"},
		{name: "ptah-compat", command: compatCommand, url: "--url", schema: "--to", source: "file://"},
	}
	selections := []struct {
		selector  string
		wantFound string
	}{
		{selector: "main", wantFound: "a,b"},
		{selector: "main[type=schema]", wantFound: "a,b"},
		{selector: "main.*", wantFound: "a,b"},
		{selector: "main.a", wantFound: "a,c"},
		{selector: "a", wantFound: "a,c"},
	}
	for _, binary := range commands {
		for document, body := range excludedSchemaDocuments {
			for _, selection := range selections {
				t.Run(binary.name+" "+document+" "+selection.selector, func(t *testing.T) {
					c := qt.New(t)
					dir := c.TempDir()
					dbPath := filepath.Join(dir, "app.db")
					seedSQLite(c, dbPath, excludedSchemaLive)
					path := filepath.Join(dir, document)
					c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)

					outputOf(c, binary.command(), "schema", "apply", binary.url, atlasurl.SQLiteURLFromPath(dbPath),
						binary.schema, binary.source+filepath.ToSlash(path), "--dev-url", "sqlite://dev?mode=memory",
						"--exclude", selection.selector, "--auto-approve")

					c.Assert(sqliteText(c, dbPath, excludedSchemaTables), qt.Equals, selection.wantFound)
					c.Assert(numbersOf(c, dbPath, excludedSchemaRows), qt.DeepEquals, []int{1})
					c.Assert(sqliteText(c, dbPath, `SELECT group_concat(name, ',') FROM pragma_table_info('a')`), qt.Equals, "id")
				})
			}
		}
	}
}

// TestSchemaApplyLeavesOutTriggersOfAnExcludedRelation applies a file that
// declares a trigger without declaring its table or view. Only the database
// knows which relation the selector leaves alone.
func TestSchemaApplyLeavesOutTriggersOfAnExcludedRelation(t *testing.T) {
	tests := []struct {
		name, live, trigger, selector string
	}{
		{
			name: "table", live: "CREATE TABLE users (id INTEGER PRIMARY KEY);",
			trigger: "CREATE TRIGGER tr AFTER INSERT ON users BEGIN SELECT 1; END;", selector: "users[type=table]",
		},
		{
			name: "view", live: "CREATE VIEW users AS SELECT 1 AS id;",
			trigger: "CREATE TRIGGER tr INSTEAD OF INSERT ON users BEGIN SELECT 1; END;", selector: "users[type=view]",
		},
		{
			name: "every schema", live: "CREATE TABLE users (id INTEGER PRIMARY KEY);",
			trigger: "CREATE TRIGGER tr AFTER INSERT ON users BEGIN SELECT 1; END;", selector: "*[type=schema]",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			dbPath := filepath.Join(dir, "app.db")
			seedSQLite(c, dbPath, test.live)
			path := filepath.Join(dir, "schema.sql")
			c.Assert(os.WriteFile(path, []byte(test.trigger), 0o600), qt.IsNil)

			runNative(c, "schema", "apply", "--db-url", atlasurl.SQLiteURLFromPath(dbPath),
				"--schema-file", path, "--exclude", test.selector, "--auto-approve")

			c.Assert(numbersOf(c, dbPath, "SELECT count(*) FROM sqlite_schema WHERE name = 'users'"), qt.DeepEquals, []int{1})
			c.Assert(numbersOf(c, dbPath, "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger'"), qt.DeepEquals, []int{0})
		})
	}
}

// TestProjectExcludeLeavesOutTheConnectedSchema states the selector in the
// project of each binary.
func TestProjectExcludeLeavesOutTheConnectedSchema(t *testing.T) {
	projects := []struct {
		name   string
		file   string
		config string
		// command is the binary that reads the project.
		command func() *cobra.Command
		args    []string
	}{
		{
			name: "atlas.hcl", file: "atlas.hcl", command: compatCommand,
			config: `env "l" {
  src     = "file://schema.hcl"
  dev     = "sqlite://dev?mode=memory"
  exclude = ["main"]
}
`,
			args: []string{"--config", "file://atlas.hcl", "--env", "l", "--url"},
		},
		{
			name: "ptah.yaml", file: "ptah.yaml", command: nativeCommand,
			config: "exclude:\n  - main\n",
			args:   []string{"--config", "ptah.yaml", "--schema-file", "schema.hcl", "--db-url"},
		},
	}
	for _, project := range projects {
		t.Run(project.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			seedSQLite(c, "app.db", excludedSchemaLive)
			c.Assert(os.WriteFile("schema.hcl", []byte(excludedSchemaDocuments["schema.hcl"]), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(project.file, []byte(project.config), 0o600), qt.IsNil)

			outputOf(c, project.command(), slices.Concat(
				[]string{"schema", "apply", "--auto-approve"}, project.args, []string{"sqlite://app.db"})...)

			c.Assert(sqliteText(c, "app.db", excludedSchemaTables), qt.Equals, "a,b")
			c.Assert(numbersOf(c, "app.db", excludedSchemaRows), qt.DeepEquals, []int{1})
		})
	}
}

// TestComparisonsLeaveOutTheConnectedSchema runs every other command that
// compares the document with the file. Each reports two equal states and writes
// no migration.
func TestComparisonsLeaveOutTheConnectedSchema(t *testing.T) {
	comparisons := []struct {
		name    string
		command func() *cobra.Command
		args    []string
		// source stands in front of the name of the document.
		source string
		want   string
	}{
		{
			name: "ptah schema plan", command: nativeCommand, want: "no changes to be made",
			args: []string{"schema", "plan", "--dry-run", "--name", "x", "--dev-url", "sqlite://dev?mode=memory",
				"--db-url", "sqlite://app.db", "--schema-file"},
		},
		{
			name: "ptah schema diff", command: nativeCommand, want: "no changes to be made", source: "file://",
			args: []string{"schema", "diff", "--dev-url", "sqlite://dev?mode=memory", "--from", "sqlite://app.db", "--to"},
		},
		{
			name: "ptah schema compare", command: nativeCommand, want: "No schema differences detected",
			args: []string{"schema", "compare", "--db-url", "sqlite://app.db", "--schema-file"},
		},
		{
			name: "ptah schema drift", command: nativeCommand, want: "No schema drift detected",
			args: []string{"schema", "drift", "--db-url", "sqlite://app.db", "--schema-file"},
		},
		{
			name: "ptah migrations plan", command: nativeCommand, want: "no executable migration statements",
			args: []string{"migrations", "plan", "--db-url", "sqlite://app.db", "--schema-file"},
		},
		{
			name: "ptah migrations generate", command: nativeCommand, want: "no migration files generated",
			args: []string{"migrations", "generate", "--name", "x", "--migrations-dir", "migrations",
				"--db-url", "sqlite://app.db", "--schema-file"},
		},
		{
			name: "ptah-compat schema diff", command: compatCommand, want: "no changes to be made", source: "file://",
			args: []string{"schema", "diff", "--dev-url", "sqlite://dev?mode=memory", "--from", "sqlite://app.db", "--to"},
		},
	}
	for _, comparison := range comparisons {
		for document, body := range excludedSchemaDocuments {
			t.Run(comparison.name+" "+document, func(t *testing.T) {
				c := qt.New(t)
				t.Chdir(c.TempDir())
				seedSQLite(c, "app.db", excludedSchemaLive)
				c.Assert(os.WriteFile(document, []byte(body), 0o600), qt.IsNil)
				c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)

				output := outputOf(c, comparison.command(), slices.Concat(comparison.args,
					[]string{comparison.source + document, "--exclude", "main"})...)

				c.Assert(output, qt.Contains, comparison.want)
				written, err := os.ReadDir("migrations")
				c.Assert(err, qt.IsNil)
				c.Assert(written, qt.HasLen, 0)
			})
		}
	}
}

// TestMigrateDiffLeavesOutTheConnectedSchema compares a directory with SQL that
// declares no schema. Neither side lists main, and the exclude list names it.
func TestMigrateDiffLeavesOutTheConnectedSchema(t *testing.T) {
	c := qt.New(t)
	t.Chdir(c.TempDir())
	c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)
	c.Assert(os.WriteFile("migrations/1_live.sql", []byte("CREATE TABLE a (id integer NOT NULL);\nCREATE TABLE b (id integer NOT NULL);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte(excludedSchemaDocuments["schema.sql"]), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "l" {
  src     = "file://schema.sql"
  dev     = "sqlite://dev?mode=memory"
  exclude = ["main"]
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)
	outputOf(c, compatCommand(), "migrate", "hash", "--dir", "file://migrations")

	outputOf(c, compatCommand(), "migrate", "diff", "next", "--env", "l")

	written, err := filepath.Glob("migrations/*.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.DeepEquals, []string{filepath.FromSlash("migrations/1_live.sql")})
}

// TestExcludeRefusesANameOfTheSchemaAndATable names main where one side has a
// table of that name. The selector could mean either, so every command that
// compares refuses it, whichever side has the table, and changes nothing. With
// the type of the object it leaves out the table alone, and b gets its column.
func TestExcludeRefusesANameOfTheSchemaAndATable(t *testing.T) {
	const (
		held  = "CREATE TABLE b (id integer NOT NULL);\n"
		wants = "CREATE TABLE b (id integer NOT NULL, note text);\n"
		named = "CREATE TABLE main (id integer NOT NULL);\n"
	)
	comparisons := []struct {
		name    string
		command func() *cobra.Command
		args    []string
	}{
		{name: "ptah schema plan", command: nativeCommand, args: []string{"schema", "plan", "--dry-run", "--name", "x",
			"--dev-url", "sqlite://dev?mode=memory", "--db-url", "sqlite://app.db", "--schema-file", "schema.sql"}},
		{name: "ptah schema diff", command: nativeCommand, args: []string{"schema", "diff",
			"--dev-url", "sqlite://dev?mode=memory", "--from", "sqlite://app.db", "--to", "file://schema.sql"}},
		{name: "ptah schema compare", command: nativeCommand, args: []string{"schema", "compare", "--db-url", "sqlite://app.db", "--schema-file", "schema.sql"}},
		{name: "ptah migrations generate", command: nativeCommand, args: []string{"migrations", "generate", "--name", "x",
			"--migrations-dir", "migrations", "--db-url", "sqlite://app.db", "--schema-file", "schema.sql"}},
		{name: "ptah schema apply", command: nativeCommand, args: []string{"schema", "apply", "--auto-approve",
			"--db-url", "sqlite://app.db", "--schema-file", "schema.sql"}},
		{name: "ptah-compat schema apply", command: compatCommand, args: []string{"schema", "apply", "--auto-approve",
			"--dev-url", "sqlite://dev?mode=memory", "--url", "sqlite://app.db", "--to", "file://schema.sql"}},
	}
	sides := []struct{ name, live, document, wantTables string }{
		{name: "in the database", live: named + held, document: wants, wantTables: "b,main"},
		{name: "in the document", live: held, document: named + wants, wantTables: "b"},
	}
	for _, side := range sides {
		t.Run(side.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			seedSQLite(c, "app.db", side.live+"INSERT INTO b VALUES (2);")
			c.Assert(os.WriteFile("schema.sql", []byte(side.document), 0o600), qt.IsNil)
			c.Assert(os.Mkdir("migrations", 0o755), qt.IsNil)

			for _, comparison := range comparisons {
				var output bytes.Buffer
				command := comparison.command()
				command.SetOut(&output)
				command.SetErr(&output)
				command.SetArgs(append(slices.Clone(comparison.args), "--exclude", "main"))

				err := command.ExecuteContext(c.Context())

				c.Assert(err, qt.ErrorMatches, `(?s).*the exclude selector "main" from --exclude names the schema of the connection and a table in it: `+
					`write "main\[type=schema\]" or "main\[type=table\]".*`, qt.Commentf("%s: %s", comparison.name, output.String()))
				c.Assert(sqliteText(c, "app.db", `SELECT group_concat(name, ',') FROM pragma_table_info('b')`), qt.Equals, "id")
			}
			written, err := os.ReadDir("migrations")
			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.HasLen, 0)

			outputOf(c, nativeCommand(), "schema", "apply", "--auto-approve", "--db-url", "sqlite://app.db", "--schema-file", "schema.sql",
				"--exclude", "main[type=table]")

			c.Assert(sqliteText(c, "app.db", `SELECT group_concat(name, ',') FROM pragma_table_info('b')`), qt.Equals, "id,note")
			c.Assert(sqliteText(c, "app.db", `SELECT group_concat(name, ',') FROM (
  SELECT name FROM sqlite_schema WHERE name IN ('b', 'main') ORDER BY name)`), qt.Equals, side.wantTables)
			c.Assert(numbersOf(c, "app.db", `SELECT id FROM b`), qt.DeepEquals, []int{2})
		})
	}
}
