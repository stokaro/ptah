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
