//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
)

// SQLite names the index behind a UNIQUE nobody named, sqlite_autoindex_t_1,
// and that name cannot be written back. These tests describe a database with
// such keys, apply the description to it, squash its history and roll a key
// back, and read the result from SQLite.

// unnamedUniqueShapes are tables whose keys were declared without a name, or
// with one beside them.
var unnamedUniqueShapes = []struct {
	name string
	sql  string
}{
	{name: "one column", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE);"},
	{name: "several columns", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT NOT NULL UNIQUE, c INT DEFAULT 1 UNIQUE);"},
	{name: "a table key over one column", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, UNIQUE (a));"},
	{name: "a key over two columns", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, UNIQUE (a, b));"},
	{name: "two keys over the same columns", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT UNIQUE, UNIQUE (a, b), UNIQUE (b, a));"},
	{name: "a named key beside them", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT, CONSTRAINT t_b UNIQUE (b), CONSTRAINT t_ab UNIQUE (a, b));"},
	{name: "a collated column", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE UNIQUE);"},
	{name: "a unique index beside the key", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE); CREATE UNIQUE INDEX t_a ON t (a);"},
	{name: "a referenced key", sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE); CREATE TABLE c (id INTEGER PRIMARY KEY, a TEXT REFERENCES t (a));"},
	{name: "a table Django writes", sql: `CREATE TABLE "t" ("id" integer NOT NULL PRIMARY KEY AUTOINCREMENT, "password" varchar(128) NOT NULL, "last_login" datetime NULL, "is_superuser" bool NOT NULL, "username" varchar(150) NOT NULL UNIQUE);`},
}

// sqliteUniqueKeysQuery lists the keys and unique indexes of every table: the
// table, whether a constraint declares the key, and its columns with their
// collations.
const sqliteUniqueKeysQuery = `SELECT group_concat(line, char(10)) FROM (
	SELECT m.name || ' ' || il.origin || ' ' || (
		SELECT group_concat(x.name || ':' || x.coll) FROM pragma_index_xinfo(il.name) AS x WHERE x.key = 1) AS line
	FROM sqlite_schema AS m JOIN pragma_index_list(m.name) AS il
	WHERE m.type = 'table' AND il."unique" = 1 AND m.name NOT LIKE 'schema_migrations%' ORDER BY line)`

// sqliteUniqueKeys reads [sqliteUniqueKeysQuery] from db.
func sqliteUniqueKeys(c *qt.C, db *sql.DB) string {
	c.Helper()
	var keys string
	c.Assert(db.QueryRowContext(c.Context(), sqliteUniqueKeysQuery).Scan(&keys), qt.IsNil)
	return keys
}

// TestSchemaApplyOfAnInspectedUnnamedUnique_HappyPathE2E applies what an
// inspection wrote to the database it was read from. The key is stated once,
// so nothing is planned; stated on the column and as a constraint of its own,
// it is one key more than the database holds, and every apply rebuilds the
// table.
func TestSchemaApplyOfAnInspectedUnnamedUnique_HappyPathE2E(t *testing.T) {
	inspections := []struct {
		name   string
		target clirun.Target
		file   string
		args   []string
	}{
		{name: "ptah sql", target: clirun.Ptah, file: "schema.sql", args: []string{"schema", "inspect", "--format", "sql", "--db-url"}},
		{name: "ptah hcl", target: clirun.Ptah, file: "schema.hcl", args: []string{"schema", "inspect", "--format", "hcl", "--db-url"}},
		{name: "ptah-compat sql", target: clirun.Compat, file: "schema.sql", args: []string{"schema", "inspect", "--format", "{{ sql . }}", "--url"}},
		{name: "ptah-compat hcl", target: clirun.Compat, file: "schema.hcl", args: []string{"schema", "inspect", "--url"}},
	}
	for _, shape := range unnamedUniqueShapes {
		for _, inspection := range inspections {
			t.Run(shape.name+"/"+inspection.name, func(t *testing.T) {
				c := qt.New(t)
				root := c.TempDir()
				_, url := sqliteCollationDatabase(c, root, shape.sql)
				inspected := clirun.Run(c, inspection.target, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())},
					append(inspection.args, url)...)
				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				file := filepath.Join(root, inspection.file)
				c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)

				plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--dry-run")

				c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
				c.Assert(plan.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n",
					qt.Commentf("plan:\n%s\ninspected:\n%s", plan.Stdout, inspected.Stdout))
			})
		}
	}
}

// TestCheckpointOfAnUnnamedUnique_HappyPathE2E squashes a history that
// declares the keys and builds a new database from the checkpoint, which
// holds the same keys.
func TestCheckpointOfAnUnnamedUnique_HappyPathE2E(t *testing.T) {
	for _, shape := range unnamedUniqueShapes {
		t.Run(shape.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			source, _ := sqliteCollationDatabase(c, root, shape.sql)
			directory := filepath.Join(root, "migrations")
			c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(directory, "0000000001_init.up.sql"), []byte(shape.sql), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(directory, "0000000001_init.down.sql"), []byte("DROP TABLE t;"), 0o600), qt.IsNil)
			built := filepath.Join(root, "built")
			c.Assert(os.Mkdir(built, 0o700), qt.IsNil)

			checkpoint := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", directory,
				"--shadow-db", atlasurl.SQLiteURLFromPath(filepath.Join(root, "shadow.db")))

			c.Assert(checkpoint.ExitCode, qt.Equals, 0, historyComment(checkpoint))
			files, err := filepath.Glob(filepath.Join(directory, "*.checkpoint.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			body, err := os.ReadFile(files[0])
			c.Assert(err, qt.IsNil)
			copied, _ := sqliteCollationDatabase(c, built, string(body))
			c.Assert(sqliteUniqueKeys(c, copied), qt.Equals, sqliteUniqueKeys(c, source), qt.Commentf("checkpoint:\n%s", body))
		})
	}
}

// TestMigrationOfAnUnnamedConstraint_HappyPathE2E generates the migration
// between a table with an unnamed constraint and one without it, applies it
// and rolls it back. SQLite changes a constraint by a rebuild of the table,
// so the rollback needs no name, and it keeps the rows. A change to
// STRICT or WITHOUT ROWID needs the same rebuild in both directions.
func TestMigrationOfAnUnnamedConstraint_HappyPathE2E(t *testing.T) {
	const table = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, b INT"
	tests := []struct {
		name     string
		from, to string
	}{
		{name: "a key over two columns is added", from: table + ");", to: table + ", UNIQUE (a, b));"},
		{name: "two keys are added", from: table + ");", to: table + ", UNIQUE (a, b), UNIQUE (b, a));"},
		{name: "a key is removed", from: table + ", UNIQUE (a, b));", to: table + ");"},
		{name: "a key is replaced", from: table + ", UNIQUE (a, b));", to: table + ", UNIQUE (b, a));"},
		{name: "strict added", from: table + ");", to: table + ") STRICT;"},
		{name: "strict removed", from: table + ") STRICT;", to: table + ");"},
		{name: "without rowid added", from: table + ");", to: table + ") WITHOUT ROWID;"},
		{name: "without rowid removed", from: table + ") WITHOUT ROWID;", to: table + ");"},
		{name: "a key comes with a column", from: table + ");", to: table + ", c TEXT, UNIQUE (a, b));"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			db, url := sqliteCollationDatabase(c, root, test.from+"INSERT INTO t (id, a, b) VALUES (1, 1, 2), (2, 3, 4);")
			directory := filepath.Join(root, "migrations")
			c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
			from, to := filepath.Join(root, "from.sql"), filepath.Join(root, "to.sql")
			c.Assert(os.WriteFile(from, []byte(test.from), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(to, []byte(test.to), 0o600), qt.IsNil)

			generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", to, "--migrations-dir", directory)
			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", directory)
			forward := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", to, "--dry-run")
			down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", directory, "--target", "0", "--confirm")
			back := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", from, "--dry-run")

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(forward.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(forward))
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(back.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(back))
			c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM t WHERE (id, a, b) IN ((1, 1, 2), (2, 3, 4))"), qt.Equals, 2)
		})
	}
}

// TestIntrospectOfAnUnnamedUnique_HappyPathE2E writes Go models from the
// database. The field carries the key, and no constraint repeats it.
func TestIntrospectOfAnUnnamedUnique_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	_, url := sqliteCollationDatabase(c, root, "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE);")

	written := runPtahIn(c, "introspect", "--db-url", url, "--output", filepath.Join(root, "models"), "--single-file")

	c.Assert(written.ExitCode, qt.Equals, 0, historyComment(written))
	models, err := os.ReadFile(filepath.Join(root, "models", "schema.go"))
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Count(string(models), `unique="true"`), qt.Equals, 1, qt.Commentf("models:\n%s", models))
	c.Assert(string(models), qt.Not(qt.Contains), "schema:constraint")
}
