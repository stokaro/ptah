//go:build integration

package sqlitecmd_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
)

// An HCL document has to name a schema, and an SQLite connection knows only
// main and the files it attached. A migration that names the schema of the
// document runs on no SQLite database, so the file names none and the table
// is looked up in the database it was applied to.
func TestMigrateDiffWritesNoSchemaNameForSQLite(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	schema := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(`schema "app" {
}
table "users" {
  schema = schema.app
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
table "posts" {
  schema = schema.app
  column "user_id" {
    type = int
  }
  foreign_key "posts_user" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
  }
  index "posts_by_user" {
    columns = [column.user_id]
  }
}
`), 0o600), qt.IsNil)
	migrations := "file://" + filepath.ToSlash(filepath.Join(dir, "migrations"))
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
	dbPath := filepath.Join(dir, "app.db")

	outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "diff", "first", "--dir", migrations,
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", "sqlite://dev?mode=memory")
	outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "apply", "--dir", migrations,
		"--url", atlasurl.SQLiteURLFromPath(dbPath))

	c.Assert(sqliteText(c, dbPath, `SELECT group_concat(name, ',') FROM (
  SELECT name FROM sqlite_schema WHERE name IN ('users', 'posts', 'posts_by_user') ORDER BY name)`), qt.Equals, "posts,posts_by_user,users")
	c.Assert(sqliteText(c, dbPath, `SELECT "table" FROM pragma_foreign_key_list('posts')`), qt.Equals, "users")
}

// The schema of an SQLite file is main, and the document calls it app. A
// selector may name it either way, and it has to find the same tables in the
// document and in the migration directory. Found in the document alone, an
// excluded table reads as one that the document dropped, and the migration
// drops it with its rows. Found in the directory alone, it is created again,
// and the migration fails.
func TestMigrateDiffSelectsByEitherSchemaNameOnSQLite(t *testing.T) {
	const document = `schema "app" {
}
table "users" {
  schema = schema.app
  column "id" {
    type = int
  }
}
table "posts" {
  schema = schema.app
  column "id" {
    type = int
  }
}
`
	tests := []struct{ name, setting, want string }{
		{name: "nothing selected", want: "posts,users"},
		{name: "a table under the document's name", setting: `exclude = ["app.users"]`, want: "posts,users"},
		{name: "a table under the connection's name", setting: `exclude = ["main.users"]`, want: "posts,users"},
		{name: "a table under each name", setting: `exclude = ["app.users", "main.posts"]`, want: "users"},
		{name: "the schema of the document", setting: `exclude = ["app"]`, want: "users"},
		{name: "the schema of the connection", setting: `exclude = ["main"]`, want: "users"},
		{name: "every table of the document's schema", setting: `exclude = ["app.*"]`, want: "users"},
		{name: "every table of the connection's schema", setting: `exclude = ["main.*"]`, want: "users"},
		{name: "a schema pattern", setting: `exclude = ["a*[type=schema]"]`, want: "users"},
		{name: "a run of the document's schema", setting: `schemas = ["app"]`, want: "posts,users"},
		{name: "a run of the connection's schema", setting: `schemas = ["main"]`, want: "posts,users"},
		{name: "a run of one table of the document", setting: `include = ["app.posts"]`, want: "posts,users"},
		{name: "a run of one table of the connection", setting: `include = ["main.posts"]`, want: "posts,users"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			dbPath := filepath.Join(dir, "app.db")
			database := atlasurl.SQLiteURLFromPath(dbPath)
			project := projectOf(c, dir, document, test.setting)
			c.Assert(os.WriteFile(filepath.Join(dir, "migrations", "1_users.sql"), []byte("CREATE TABLE users (id int NOT NULL);\n"), 0o600), qt.IsNil)
			outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "hash", "--config", project, "--env", "l")
			outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "apply", "--config", project, "--env", "l", "--url", database)
			seedSQLite(c, dbPath, "INSERT INTO users VALUES (1), (2);")

			outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "diff", "next", "--config", project, "--env", "l")
			outputOf(c, atlas.NewCompatCommand("atlas"), "migrate", "apply", "--config", project, "--env", "l", "--url", database)

			c.Assert(sqliteText(c, dbPath, `SELECT group_concat(name, ',') FROM (
  SELECT name FROM sqlite_schema WHERE name IN ('users', 'posts') ORDER BY name)`), qt.Equals, test.want)
			c.Assert(numbersOf(c, dbPath, "SELECT id FROM users ORDER BY id"), qt.DeepEquals, []int{1, 2})
		})
	}
}

// projectOf writes document and an atlas.hcl whose env l plans from it, with
// setting as one more line of the env, and returns the URL of the atlas.hcl.
func projectOf(c *qt.C, dir, document, setting string) string {
	c.Helper()
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(document), 0o600), qt.IsNil)
	config := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(config, []byte(`env "l" {
  src = "file://schema.hcl"
  dev = "sqlite://dev?mode=memory"
  `+setting+`
  migration {
    dir = "file://migrations"
  }
}
`), 0o600), qt.IsNil)
	return "file://" + filepath.ToSlash(config)
}
