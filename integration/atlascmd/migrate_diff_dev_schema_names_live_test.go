//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// anySchema is an HCL document that has to name a schema, although the
// migrations written from it are for any schema. Its objects refer to one
// another, by a type, by an array of it and by a foreign key.
const anySchema = `schema "public" {
}
enum "mood" {
  schema = schema.public
  values = ["sad", "ok"]
}
table "users" {
  schema = schema.public
  column "id" {
    type = integer
  }
  column "mood" {
    type    = enum.mood
    default = "ok"
  }
  column "moods" {
    type = sql("mood[]")
    null = true
  }
  primary_key {
    columns = [column.id]
  }
}
table "posts" {
  schema = schema.public
  column "id" {
    type = integer
  }
  column "user_id" {
    type = integer
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "posts_user" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
  }
  index "posts_by_user" {
    columns = [column.user_id]
  }
}
`

// addedToAnySchema is what the second migration adds to [anySchema].
const addedToAnySchema = `view "ids" {
  schema = schema.public
  as     = "SELECT id FROM users"
}
table "tags" {
  schema = schema.public
  column "user_id" {
    type = integer
  }
  foreign_key "tags_user" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
  }
}
`

// TestMigrateDiffWritesNoNameOfTheDevSchema plans two migrations from an HCL
// document on a dev URL that names one schema, and applies them to two other
// schemas of one database. A file that names the schema of the document
// creates its tables there, and the second apply fails, so each schema is
// asked for its own objects.
func TestMigrateDiffWritesNoNameOfTheDevSchema(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	dev := withCleanGateQuery(newCleanGateDatabase(c, postgres, nil), "search_path=public")
	target := newCleanGateDatabase(c, postgres, []string{"CREATE SCHEMA tenant_1", "CREATE SCHEMA tenant_2"})
	dir := c.TempDir()
	diffFromHCL(c, dir, "first", anySchema, dev)
	diffFromHCL(c, dir, "second", anySchema+addedToAnySchema, dev)

	outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", withCleanGateQuery(target, "search_path=tenant_1"))
	outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", withCleanGateQuery(target, "search_path=tenant_2"))

	c.Assert(textFrom(c, target, `SELECT string_agg(name, ' ' ORDER BY name) FROM (
  SELECT n.nspname || '.' || r.relname AS name FROM pg_class AS r JOIN pg_namespace AS n ON n.oid = r.relnamespace
  WHERE r.relkind IN ('r', 'v') AND r.relname <> 'atlas_schema_revisions' AND n.nspname IN ('public', 'tenant_1', 'tenant_2')
) AS relations`), qt.Equals,
		"tenant_1.ids tenant_1.posts tenant_1.tags tenant_1.users tenant_2.ids tenant_2.posts tenant_2.tags tenant_2.users")
	c.Assert(textFrom(c, target, `SELECT string_agg(c.conrelid::regclass || ' to ' || c.confrelid::regclass, ', ' ORDER BY c.conrelid::regclass::text)
FROM pg_constraint AS c WHERE c.contype = 'f'`), qt.Equals,
		"tenant_1.posts to tenant_1.users, tenant_1.tags to tenant_1.users, tenant_2.posts to tenant_2.users, tenant_2.tags to tenant_2.users")
	c.Assert(textFrom(c, target, `SELECT string_agg(a.attrelid::regclass || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attrelid::regclass::text, a.attnum)
FROM pg_attribute AS a WHERE a.attname IN ('mood', 'moods')`), qt.Equals,
		"tenant_1.users.mood tenant_1.mood, tenant_1.users.moods tenant_1.mood[], tenant_2.users.mood tenant_2.mood, tenant_2.users.moods tenant_2.mood[]")
}

// TestMigrateDiffWritesNoNameOfTheDevSchemaBack reads the file that undoes a
// migration. It runs in the schema the other one ran in, so it names none
// either.
func TestMigrateDiffWritesNoNameOfTheDevSchemaBack(t *testing.T) {
	c := qt.New(t)
	dev := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	dir := c.TempDir()

	diffFromHCL(c, dir, "first", anySchema+addedToAnySchema, withCleanGateQuery(dev, "search_path=public"), "--dir-format", "golang-migrate")

	down := readMigration(c, dir, "*_first.down.sql")
	c.Assert(down, qt.Contains, `DROP TABLE "tags"`)
	c.Assert(down, qt.Contains, `DROP VIEW "ids"`)
	c.Assert(down, qt.Contains, `DROP TYPE "mood"`)
	c.Assert(down, qt.Not(qt.Contains), "public")
}

// TestMigrateDiffWritesNoNameAnSQLSourceStates plans from SQL that names the
// schema of the dev URL. Atlas CE v1.3.0 writes the same two statements.
func TestMigrateDiffWritesNoNameAnSQLSourceStates(t *testing.T) {
	c := qt.New(t)
	dev := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	dir := c.TempDir()
	schema := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(`CREATE TYPE public.mood AS ENUM ('sad', 'ok');
CREATE TABLE public.users (id integer NOT NULL, mood public.mood NOT NULL);
`), 0o600), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)

	outputOf(c, compatCommand(), "migrate", "diff", "first", "--dir", migrationsIn(dir),
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", withCleanGateQuery(dev, "search_path=public"))

	c.Assert(readMigration(c, dir, "*_first.sql"), qt.Equals, `-- Create enum type "mood"
CREATE TYPE "mood" AS ENUM ('sad', 'ok');
-- Create "users" table
CREATE TABLE "users" ("id" integer NOT NULL, "mood" "mood" NOT NULL);
`)
}

// TestMigrateDiffKeepsTheNamesOfADevDatabase plans on a dev URL that names no
// schema. The run covers every schema of the database, so a file has to say
// which one an object is in.
func TestMigrateDiffKeepsTheNamesOfADevDatabase(t *testing.T) {
	c := qt.New(t)
	dev := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	dir := c.TempDir()

	diffFromHCL(c, dir, "first", anySchema, dev)

	up := readMigration(c, dir, "*_first.sql")
	c.Assert(up, qt.Contains, `CREATE TABLE "public"."users"`)
	c.Assert(up, qt.Contains, `REFERENCES "public"."users"`)
}

// TestMigrateDiffWritesNoNameOfTheDevDatabaseMySQL is the same where a schema
// is a database of the server. The document may call it by any name, and no
// database of that name exists on the server.
func TestMigrateDiffWritesNoNameOfTheDevDatabaseMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	dev := createSkipMySQLDatabase(c, admin, "ptah8411_dev")
	target := createSkipMySQLDatabase(c, admin, "ptah8411_target")
	dir := c.TempDir()
	const document = `schema "ptah8411_document" {
}
table "users" {
  schema = schema.ptah8411_document
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
table "posts" {
  schema = schema.ptah8411_document
  column "user_id" {
    type = int
  }
  foreign_key "posts_user" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
  }
}
`
	diffFromHCL(c, dir, "first", document, dev)

	outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", target)

	c.Assert(textFrom(c, target, `SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_name <> 'atlas_schema_revisions'`), qt.Equals, "posts,users")
	c.Assert(textFrom(c, target, `SELECT CONCAT(constraint_name, ' ', unique_constraint_schema = DATABASE())
FROM information_schema.referential_constraints WHERE constraint_schema = DATABASE()`), qt.Equals, "posts_user 1")
}

// migrationsIn is the URL of the migration directory of dir.
func migrationsIn(dir string) string {
	return "file://" + filepath.ToSlash(filepath.Join(dir, "migrations"))
}

// diffFromHCL runs `migrate diff` with the HCL document as the desired state.
func diffFromHCL(c *qt.C, dir, name, document, dev string, args ...string) {
	c.Helper()
	schema := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(document), 0o600), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
	outputOf(c, compatCommand(), append([]string{"migrate", "diff", name, "--dir", migrationsIn(dir),
		"--to", "file://" + filepath.ToSlash(schema), "--dev-url", dev}, args...)...)
}

// readMigration is the one migration file of dir whose name matches pattern.
func readMigration(c *qt.C, dir, pattern string) string {
	c.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "migrations", pattern))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	content, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	return string(content)
}
