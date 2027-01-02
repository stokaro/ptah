//go:build integration

package integration_test

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

const (
	tidbTables = `CREATE TABLE users (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  email VARCHAR(255) NOT NULL,
  name VARCHAR(100) DEFAULT 'it''s \\ x',
  score INT NOT NULL DEFAULT 0,
  weight DECIMAL(10,4),
  token VARBINARY(16) NOT NULL DEFAULT 'ab',
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_email UNIQUE (email),
  KEY idx_name (name),
  KEY idx_lower ((LOWER(email))),
  KEY idx_sum ((score + 1), name)
) COMMENT='people';
CREATE TABLE orders (
  id BIGINT NOT NULL PRIMARY KEY,
  user_id BIGINT NOT NULL,
  kind ENUM('a','b') NOT NULL DEFAULT 'a',
  total DECIMAL(10,2) NOT NULL,
  doubled DECIMAL(11,2) GENERATED ALWAYS AS (total * 2) VIRTUAL,
  KEY idx_user (user_id, kind),
  CONSTRAINT fk_orders_user FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
);
CREATE VIEW active_orders AS SELECT id, user_id FROM orders WHERE total > 0;
CREATE VIEW order_counts AS SELECT user_id, COUNT(*) AS orders FROM orders GROUP BY user_id;
`
	tidbTablesChanged = `CREATE TABLE users (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  email VARCHAR(255) NOT NULL,
  name VARCHAR(120) DEFAULT 'it''s \\ x',
  nick VARCHAR(20),
  weight DECIMAL(10,2),
  token VARBINARY(16) NOT NULL DEFAULT 'a''b',
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_email UNIQUE (email),
  KEY idx_name (nick, name),
  KEY idx_lower ((LOWER(email)))
) COMMENT='people';
CREATE TABLE orders (
  id BIGINT NOT NULL PRIMARY KEY,
  user_id BIGINT NOT NULL,
  kind ENUM('a','b') NOT NULL DEFAULT 'a',
  total DECIMAL(10,2) NOT NULL,
  KEY idx_user (user_id, kind)
);
CREATE VIEW active_orders AS SELECT id, user_id, kind FROM orders WHERE total > 1;
`
)

// tidbRun runs the built binaries over databases of the TiDB server.
type tidbRun struct {
	dir string
	env []string
}

func newTiDBRun(c *qt.C) tidbRun {
	c.Helper()
	return tidbRun{dir: c.TempDir(), env: clirun.WithoutPtahVariables(os.Environ())}
}

func (r tidbRun) file(c *qt.C, name, text string) string {
	c.Helper()
	path := filepath.Join(r.dir, name)
	c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	return path
}

// tidbDatabases creates two databases on the TiDB server, one for the test and
// one a run may empty.
func tidbDatabases(c *qt.C) (database, dev string) {
	c.Helper()
	server := dbtarget.URL(c, dbtarget.TiDB)
	const drop = "DROP DATABASE IF EXISTS %s"
	return createdDevDialectDatabase(c, server, drop, renameInPath), createdDevDialectDatabase(c, server, drop, renameInPath)
}

// tidbRows reads the single text column of query.
func tidbRows(c *qt.C, conn *dbschema.DatabaseConnection, query string) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var read []string
	for rows.Next() {
		var text string
		c.Assert(rows.Scan(&text), qt.IsNil)
		read = append(read, text)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return read
}

// succeed runs target and returns its standard output.
func (r tidbRun) succeed(c *qt.C, target clirun.Target, args ...string) string {
	c.Helper()
	result := clirun.Run(c, target, clirun.Options{Dir: r.dir, Env: r.env}, args...)
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, result.Stdout, result.Stderr))
	return result.Stdout
}

// TestTiDBSchemaE2E creates a schema on TiDB, reads it back with an empty second
// plan, changes each kind of object in it and removes it. An index that keeps
// its name is dropped and created in two statements, since TiDB refuses the pair
// in one.
func TestTiDBSchemaE2E(t *testing.T) {
	for _, binary := range []struct {
		name    string
		target  clirun.Target
		apply   func(url, dev, file string) []string
		inspect func(url string) []string
		clean   func(url string) []string
		synced  string
	}{
		{
			name: "ptah", target: clirun.Ptah,
			apply: func(url, dev, file string) []string {
				return []string{"schema", "apply", "--db-url", url, "--schema-file", file, "--dev-url", dev, "--auto-approve"}
			},
			inspect: func(url string) []string {
				return []string{"schema", "inspect", "--db-url", url, "--format", "sql"}
			},
			clean: func(url string) []string {
				return []string{"db", "drop-all", "--db-url", url, "--auto-approve"}
			},
			synced: "Schema is synced, no changes to be made.",
		},
		{
			name: "ptah-compat", target: clirun.Compat,
			apply: func(url, dev, file string) []string {
				return []string{"schema", "apply", "-u", url, "--to", "file://" + file, "--dev-url", dev, "--auto-approve"}
			},
			inspect: func(url string) []string {
				return []string{"schema", "inspect", "-u", url, "--format", "{{ sql . }}"}
			},
			clean: func(url string) []string {
				return []string{"schema", "clean", "-u", url, "--auto-approve"}
			},
			synced: "Schema is synced, no changes to be made",
		},
	} {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			run := newTiDBRun(c)
			database, dev := tidbDatabases(c)
			conn := connectDevDialect(c, database)
			for _, schema := range []string{tidbTables, tidbTablesChanged} {
				file := run.file(c, "schema.sql", schema)
				run.succeed(c, binary.target, binary.apply(database, dev, file)...)
				c.Assert(run.succeed(c, binary.target, binary.apply(database, dev, file)...), qt.Contains, binary.synced)

				// The inspected schema is the schema the server holds.
				inspected := run.file(c, "inspected.sql", run.succeed(c, binary.target, binary.inspect(database)...))
				c.Assert(run.succeed(c, binary.target, binary.apply(database, dev, inspected)...), qt.Contains, binary.synced)
			}
			c.Assert(tidbRows(c, conn, "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS "+
				"WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME = 'idx_name'"), qt.DeepEquals, []string{"nick,name"})

			run.succeed(c, binary.target, binary.clean(database)...)
			c.Assert(tidbRows(c, conn, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"),
				qt.DeepEquals, []string{"0"})
		})
	}
}

// TestTiDBMigrationsE2E runs a migration directory on TiDB with a second
// database as the dev and shadow database, which every command below empties
// before and after it uses it.
//
// The second migration makes a DECIMAL smaller, so Ptah writes a check of the
// stored values before it, which runs in an ordinary transaction: TiDB has no
// read-only one.
func TestTiDBMigrationsE2E(t *testing.T) {
	c := qt.New(t)
	run := newTiDBRun(c)
	database, dev := tidbDatabases(c)
	migrations := filepath.Join(run.dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o755), qt.IsNil)
	first, second := run.file(c, "first.sql", tidbTables), run.file(c, "second.sql", tidbTablesChanged)

	run.succeed(c, clirun.Ptah, "migrations", "generate", "--name", "first", "--schema-file", first, "--db-url", database,
		"--shadow-db", dev, "--migrations-dir", migrations)
	run.succeed(c, clirun.Ptah, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)
	run.succeed(c, clirun.Ptah, "migrations", "lint", "--migrations-dir", migrations, "--dialect", "mysql", "--dev-url", dev)
	run.succeed(c, clirun.Ptah, "migrations", "generate", "--name", "second", "--schema-file", second, "--dev-url", dev, "--replay",
		"--migrations-dir", migrations)
	run.succeed(c, clirun.Ptah, "migrations", "up", "--db-url", database, "--migrations-dir", migrations,
		"--check-drift", "--shadow-db", dev, "--allow-destructive")
	c.Assert(run.succeed(c, clirun.Ptah, "schema", "drift", "--db-url", database, "--schema-file", second),
		qt.Contains, "No schema drift detected.")
	c.Assert(run.succeed(c, clirun.Ptah, "migrations", "drift", "--db-url", database, "--migrations-dir", migrations, "--shadow-db", dev),
		qt.Contains, "No drift: the database matches the schema its 2 applied migrations produce.")

	run.succeed(c, clirun.Ptah, "migrations", "down", "--limit", "1", "--db-url", database, "--migrations-dir", migrations, "--confirm")
	c.Assert(run.succeed(c, clirun.Ptah, "schema", "drift", "--db-url", database, "--schema-file", first),
		qt.Contains, "No schema drift detected.")
}

// TestTiDBCheckKeepsSequencesE2E refuses a check that moves a sequence before
// it runs: TiDB has no read-only transaction, and a rollback does not take the
// sequence back.
func TestTiDBCheckKeepsSequencesE2E(t *testing.T) {
	c := qt.New(t)
	run := newTiDBRun(c)
	database, _ := tidbDatabases(c)
	conn := connectDevDialect(c, database)
	rebuildExec(c, conn, "CREATE SEQUENCE s NOCACHE")
	migrations := filepath.Join(run.dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o755), qt.IsNil)
	run.file(c, "migrations/0000000001_t.down.sql", "DROP TABLE t;\n")
	for _, assertion := range []string{"NEXTVAL(s) > 0", "1 /*T! + NEXTVAL(s) */ > 0", "1 /*!99999 + NEXTVAL(s) */ > 0"} {
		run.file(c, "migrations/0000000001_t.up.sql",
			"-- +ptah check name=\"moves\" assert=\"SELECT "+assertion+"\"\nCREATE TABLE t (id INT PRIMARY KEY);\n")
		run.succeed(c, clirun.Ptah, "migrations", "hash", "--migrations-dir", migrations)

		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: run.dir, Env: run.env},
			"migrations", "up", "--db-url", database, "--migrations-dir", migrations)

		c.Assert(result.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", assertion))
		c.Assert(result.Stderr, qt.Contains, "check assertion must not move a TiDB sequence")
	}
	c.Assert(tidbRows(c, conn, "SELECT CAST(NEXTVAL(s) AS CHAR)"), qt.DeepEquals, []string{"1"})
}

// TestTiDBCheckConstraintsE2E holds Ptah to what the server does with a CHECK,
// which a global variable decides. With tidb_enable_check_constraint off, the
// default, TiDB drops the clause, and Ptah leaves it out and says so. With the
// variable on, Ptah creates the constraint, reads it back and changes it.
func TestTiDBCheckConstraintsE2E(t *testing.T) {
	c := qt.New(t)
	run := newTiDBRun(c)
	database, _ := tidbDatabases(c)
	conn := connectDevDialect(c, database)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.Background(), "SET GLOBAL tidb_enable_check_constraint = 0")
		c.Check(err, qt.IsNil)
	})
	checks := func() []string {
		return tidbRows(c, conn, "SELECT CONCAT(CONSTRAINT_NAME, ' ', CHECK_CLAUSE) FROM information_schema.CHECK_CONSTRAINTS "+
			"WHERE CONSTRAINT_SCHEMA = DATABASE()")
	}
	apply := func(check string) string {
		file := run.file(c, "schema.sql", "CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(9), CONSTRAINT ck CHECK "+check+");")
		return run.succeed(c, clirun.Ptah, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
	}

	rebuildExec(c, conn, "SET GLOBAL tidb_enable_check_constraint = 0")
	c.Assert(apply("(a <> 'x')"), qt.Contains, "CHECK constraint ck skipped - the target parses but does not enforce CHECK constraints "+
		"(MySQL < 8.0.16, or TiDB with tidb_enable_check_constraint off)")
	c.Assert(checks(), qt.HasLen, 0)

	rebuildExec(c, conn, "SET GLOBAL tidb_enable_check_constraint = 1")
	for _, step := range []struct{ check, stored string }{
		{check: `(a <> 'it''s \\')`, stored: "ck (`a` != _utf8mb4'it''s \\\\')"},
		{check: "(id > 3)", stored: "ck (`id` > 3)"},
		{check: "(id > 4) NOT ENFORCED", stored: "ck (`id` > 4)"},
	} {
		apply(step.check)
		c.Assert(checks(), qt.DeepEquals, []string{step.stored})
		c.Assert(apply(step.check), qt.Contains, "Schema is synced, no changes to be made.")
	}
}

// TestTiDBAccountOfOneDatabaseE2E reads a database with an account that holds
// SELECT on it alone: TiDB has no triggers and no routines, so the read asks for
// no privilege on them.
func TestTiDBAccountOfOneDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	run := newTiDBRun(c)
	database, _ := tidbDatabases(c)
	conn := connectDevDialect(c, database)
	account := "ptah_" + devDialectScratchName()
	rebuildExec(c, conn, "CREATE TABLE t (id INT PRIMARY KEY)", "CREATE USER "+account+" IDENTIFIED BY 'pw'",
		"GRANT SELECT, SHOW VIEW ON "+databaseNameOf(c, database)+".* TO "+account)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.Background(), "DROP USER "+account)
		c.Check(err, qt.IsNil)
	})
	limited, err := url.Parse(database)
	c.Assert(err, qt.IsNil)
	limited.User = url.UserPassword(account, "pw")

	c.Assert(run.succeed(c, clirun.Ptah, "schema", "inspect", "--db-url", limited.String(), "--format", "sql"), qt.Contains, "CREATE TABLE `t`")
}

// TestTiDBOwnOptionsAreReportedE2E holds a read to what it leaves out: an option
// only TiDB has, and a sequence, are named in a note.
func TestTiDBOwnOptionsAreReportedE2E(t *testing.T) {
	c := qt.New(t)
	run := newTiDBRun(c)
	database, _ := tidbDatabases(c)
	rebuildExec(c, connectDevDialect(c, database),
		"CREATE TABLE r (id BIGINT PRIMARY KEY AUTO_RANDOM(5), a INT)",
		"CREATE TABLE e (id INT PRIMARY KEY, at DATETIME) TTL = at + INTERVAL 3 MONTH",
		"CREATE SEQUENCE s")

	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: run.dir, Env: run.env}, "schema", "inspect", "--db-url", database)
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stderr, qt.Contains, `TiDB options of table "r" in the database (Ptah does not model them, so nothing compares or plans AUTO_RANDOM(5))`)
	c.Assert(inspected.Stderr, qt.Contains, "TTL=`at` + INTERVAL 3 MONTH")
	c.Assert(inspected.Stderr, qt.Contains, `sequence "s" in the database`)
}
