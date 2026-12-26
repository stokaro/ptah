//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestMigrateDiffKeepsTheNameOfASecondDatabaseMySQL plans SQL that declares one
// database and also creates a table outside it. The declared database is then a
// second one, not another name of the dev database, and a file that leaves its
// name out creates its table in the target database.
func TestMigrateDiffKeepsTheNameOfASecondDatabaseMySQL(t *testing.T) {
	tests := []struct{ name, schema, tables, references string }{
		{
			name: "a table beside it",
			schema: `CREATE DATABASE {audit};
CREATE TABLE {audit}.log (id int PRIMARY KEY);
CREATE TABLE orders (id int PRIMARY KEY);
`,
			tables: "{audit}.log,{shop}.orders",
		},
		{
			name: "one name in both",
			schema: `CREATE DATABASE {audit};
CREATE TABLE {audit}.log (id int PRIMARY KEY);
CREATE TABLE log (id int PRIMARY KEY);
`,
			tables: "{audit}.log,{shop}.log",
		},
		{
			name: "a foreign key into it",
			schema: `CREATE DATABASE {audit};
CREATE TABLE {audit}.log (id int PRIMARY KEY);
CREATE TABLE orders (id int PRIMARY KEY, log_id int, CONSTRAINT to_log FOREIGN KEY (log_id) REFERENCES {audit}.log (id));
`,
			tables: "{audit}.log,{shop}.orders", references: "{audit}.log",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
			dev := createSkipMySQLDatabase(c, admin, "ptah8411_dev")
			// The target is dropped first: its table can refer to the other one.
			audit := createSkipMySQLDatabase(c, admin, "ptah8411_audit")
			target := createSkipMySQLDatabase(c, admin, "ptah8411_shop")
			names := strings.NewReplacer("{audit}", databaseNameOf(c, audit), "{shop}", databaseNameOf(c, target))
			dir := c.TempDir()

			diffFromSQL(c, dir, "first", names.Replace(test.schema), dev)
			outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", target)

			c.Assert(textFrom(c, target, names.Replace(`SELECT GROUP_CONCAT(table_schema, '.', table_name ORDER BY table_schema, table_name)
FROM information_schema.tables WHERE table_schema IN ('{audit}', '{shop}') AND table_name <> 'atlas_schema_revisions'`)),
				qt.Equals, names.Replace(test.tables))
			c.Assert(textFrom(c, target, `SELECT COALESCE(GROUP_CONCAT(unique_constraint_schema, '.', referenced_table_name), '')
FROM information_schema.referential_constraints WHERE constraint_schema = DATABASE()`), qt.Equals, names.Replace(test.references))
		})
	}
}

// TestMigrateDiffSelectsByEitherDatabaseNameMySQL excludes a table that the
// migration directory creates and the desired state declares, by itself or with
// its schema. The desired state can call the schema by another name than the dev
// database has, and either name finds the table on both sides, so the migration
// leaves it and its rows.
func TestMigrateDiffSelectsByEitherDatabaseNameMySQL(t *testing.T) {
	const document = `schema "{source}" {
}
table "users" {
  schema = schema.{source}
  column "id" {
    type = int
  }
}
table "posts" {
  schema = schema.{source}
  column "id" {
    type = int
  }
}
`
	const twoDatabases = `CREATE DATABASE {dev};
CREATE DATABASE {source};
CREATE TABLE {dev}.users (id int NOT NULL);
CREATE TABLE {dev}.posts (id int NOT NULL);
`
	tests := []struct{ name, source, exclude, tables string }{
		{name: "the document's name", source: "schema.hcl", exclude: "{source}.users", tables: "posts,users"},
		{name: "the dev database's name", source: "schema.hcl", exclude: "{dev}.users", tables: "posts,users"},
		{name: "the document's schema", source: "schema.hcl", exclude: "{source}", tables: "users"},
		{name: "the dev database", source: "schema.hcl", exclude: "{dev}", tables: "users"},
		{name: "the name of a source database", source: "database", exclude: "{source}.users", tables: "posts,users"},
		{name: "the dev database's name beside a source database", source: "database", exclude: "{dev}.users", tables: "posts,users"},
		{name: "a table of one of two declared databases", source: "schema.sql", exclude: "{dev}.users", tables: "posts,users"},
		{name: "one of two declared databases", source: "schema.sql", exclude: "{dev}", tables: "users"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
			dev := createSkipMySQLDatabase(c, admin, "ptah8411_dev")
			target := createSkipMySQLDatabase(c, admin, "ptah8411_target")
			source := createSkipMySQLDatabase(c, admin, "ptah8411_source")
			namedSchemaExec(c, source, "CREATE TABLE users (id int NOT NULL)")
			namedSchemaExec(c, source, "CREATE TABLE posts (id int NOT NULL)")
			names := strings.NewReplacer("{source}", databaseNameOf(c, source), "{dev}", databaseNameOf(c, dev))
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(names.Replace(document)), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(names.Replace(twoDatabases)), 0o600), qt.IsNil)
			sources := map[string]string{
				"schema.hcl": "file://" + filepath.ToSlash(dir) + "/schema.hcl",
				"schema.sql": "file://" + filepath.ToSlash(dir) + "/schema.sql",
				"database":   source,
			}
			c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "migrations", "1_users.sql"), []byte("CREATE TABLE users (id int NOT NULL);\n"), 0o600), qt.IsNil)
			outputOf(c, compatCommand(), "migrate", "hash", "--dir", migrationsIn(dir))
			outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", target)
			namedSchemaExec(c, target, "INSERT INTO users VALUES (1), (2)")

			c.Setenv("PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", names.Replace(test.exclude))
			outputOf(c, compatCommand(), "migrate", "diff", "next", "--dir", migrationsIn(dir), "--to", sources[test.source], "--dev-url", dev)
			outputOf(c, compatCommand(), "migrate", "apply", "--dir", migrationsIn(dir), "--url", target)

			c.Assert(namedSchemaCount(c, target, "SELECT count(*) FROM users"), qt.Equals, 2)
			c.Assert(textFrom(c, target, `SELECT GROUP_CONCAT(table_name ORDER BY table_name)
FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name IN ('posts', 'users')`), qt.Equals, test.tables)
		})
	}
}

// databaseNameOf is the name of the database that a MySQL URL connects to.
func databaseNameOf(c *qt.C, url string) string {
	c.Helper()
	return textFrom(c, url, "SELECT DATABASE()")
}
