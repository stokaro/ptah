//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// The constraints each engine holds, as table, name and type: p for a primary key,
// u for a UNIQUE, c for a CHECK, and the letter of a foreign key.
const (
	postgresFamilyConstraints = `SELECT c.relname || ' ' || k.conname || ' ' || k.contype::text FROM pg_constraint k
JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND k.contype IN ('p', 'u', 'c', 'f') ORDER BY 1`
	sqlServerConstraints = `SELECT LOWER(OBJECT_NAME(parent_object_id) + ' ' + name + ' ' +
CASE type WHEN 'PK' THEN 'p' WHEN 'UQ' THEN 'u' WHEN 'C' THEN 'c' ELSE 'f' END)
FROM sys.objects WHERE type IN ('PK', 'UQ', 'C', 'F') ORDER BY 1`
	oracleConstraints = `SELECT LOWER(table_name || ' ' || constraint_name || ' ' || DECODE(constraint_type, 'R', 'F', constraint_type)) FROM user_constraints
WHERE generated = 'USER NAME' ORDER BY 1`
)

// keyRename is a pair of documents between which a primary key takes a name that
// another constraint gives up, and the constraints the server holds for each.
type keyRename struct {
	name, held, declared string
	before, after        []string
}

// keyRenamesOverFreedNames are the pairs every engine runs both ways.
func keyRenamesOverFreedNames() []keyRename {
	return []keyRename{
		{
			name:     "a UNIQUE of the table gives the name",
			held:     "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT k1 PRIMARY KEY (id), CONSTRAINT q1 UNIQUE (u));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT q1 PRIMARY KEY (id));\n",
			before:   []string{"a k1 p", "a q1 u"}, after: []string{"a q1 p"},
		},
		{
			name:     "a CHECK of the table gives the name",
			held:     "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT k1 PRIMARY KEY (id), CONSTRAINT q1 CHECK (u > 0));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT q1 PRIMARY KEY (id));\n",
			before:   []string{"a k1 p", "a q1 c"}, after: []string{"a q1 p"},
		},
		{
			name:     "a created index takes the name the key gives up",
			held:     "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT q1 PRIMARY KEY (id));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, u INT, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE INDEX q1 ON a (u);\n",
			before:   []string{"a q1 p"}, after: []string{"a k1 p"},
		},
		{
			name: "the key of another table gives the name",
			held: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE TABLE b (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n" +
				"CREATE TABLE b (id INT NOT NULL, CONSTRAINT k3 PRIMARY KEY (id));\n",
			before: []string{"a k1 p", "b k2 p"}, after: []string{"a k2 p", "b k3 p"},
		},
	}
}

// keyRenamesOverDroppedTables are the pairs in which a table takes its constraints
// along, or comes with them. SQL Server refuses them as it refuses any plan that
// creates and drops a constraint under one name.
func keyRenamesOverDroppedTables() []keyRename {
	return []keyRename{
		{
			name:     "a dropped table gives the name",
			held:     "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE TABLE b (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n",
			before:   []string{"a k1 p", "b k2 p"}, after: []string{"a k2 p"},
		},
		{
			name: "a created table takes the name the key gives up, which is the end of a chain",
			held: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\nCREATE TABLE b (id INT NOT NULL, CONSTRAINT k3 PRIMARY KEY (id));\n",
			declared: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE TABLE b (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n" +
				"CREATE TABLE c (id INT NOT NULL, CONSTRAINT k3 PRIMARY KEY (id));\n",
			before: []string{"a k2 p", "b k3 p"}, after: []string{"a k1 p", "b k2 p", "c k3 p"},
		},
		{
			name: "a created table with a UNIQUE and a foreign key takes the name the key gives up",
			held: "CREATE TABLE b (id INT NOT NULL, CONSTRAINT k1 PRIMARY KEY (id));\n",
			declared: "CREATE TABLE b (id INT NOT NULL, CONSTRAINT k2 PRIMARY KEY (id));\n" +
				"CREATE TABLE a (id INT NOT NULL, u INT, v INT, CONSTRAINT k1 PRIMARY KEY (id), CONSTRAINT q1 UNIQUE (u), CONSTRAINT f1 FOREIGN KEY (v) REFERENCES b (id));\n",
			before: []string{"b k1 p"}, after: []string{"a f1 f", "a k1 p", "a q1 u", "b k2 p"},
		},
	}
}

// runKeyRename writes the migration between the two documents of rename, runs it up
// and down, and reads the constraints after each step. A dry run after each finds
// nothing left to change.
func runKeyRename(c *qt.C, dbURL string, conn *dbschema.DatabaseConnection, constraints string, rename keyRename) {
	c.Helper()
	held, declared := writeDeclaredSchema(c, rename.held), writeDeclaredSchema(c, rename.declared)
	migrations := c.TempDir()
	run := func(args ...string) string {
		result := runPtahIn(c, args...)
		c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
		return result.Stdout
	}
	synced := func(schema string) {
		c.Assert(run("schema", "apply", "--db-url", dbURL, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
	}

	run("migrations", "generate", "--db-url", dbURL, "--schema-file", declared, "--migrations-dir", migrations, "--name", "rename")
	run("migrations", "up", "--db-url", dbURL, "--migrations-dir", migrations, "--allow-destructive")
	c.Assert(renamedConstraints(c, conn, constraints), qt.DeepEquals, rename.after)
	synced(declared)
	run("migrations", "down", "--db-url", dbURL, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(renamedConstraints(c, conn, constraints), qt.DeepEquals, rename.before)
	synced(held)
}

// renamedConstraints is the constraints of the tables a, b and c, without the ones
// of Ptah's own tables.
func renamedConstraints(c *qt.C, conn *dbschema.DatabaseConnection, query string) []string {
	c.Helper()
	var held []string
	for _, constraint := range accountNames(c, c.Context(), conn, query) {
		if strings.HasPrefix(constraint, "a ") || strings.HasPrefix(constraint, "b ") || strings.HasPrefix(constraint, "c ") {
			held = append(held, constraint)
		}
	}
	return held
}

// A key that takes the name another constraint gives up is renamed once the name is
// free, on the way up and on the way down. The server refuses each statement that
// comes too early, `relation "k2" already exists`, and each drop of a name the
// rename has freed, SQLSTATE 42704.
func TestKeyRenameOverAFreedNameRollsBackE2E(t *testing.T) {
	servers := []identityServer{
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL}, {name: "CockroachDB", engine: dbtarget.CockroachDB}, {name: "YugabyteDB", engine: dbtarget.YugabyteDB},
	}
	for _, server := range servers {
		for _, rename := range append(keyRenamesOverFreedNames(), keyRenamesOverDroppedTables()...) {
			t.Run(server.name+"/"+rename.name, func(t *testing.T) {
				c := qt.New(t)
				dbURL := dbtarget.Scratch(c, server.engine)
				conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
				_, err = conn.ExecContext(c.Context(), rename.held)
				c.Assert(err, qt.IsNil)

				runKeyRename(c, dbURL, conn, postgresFamilyConstraints, rename)
			})
		}
	}
}

// SQL Server keeps every constraint name once in a schema, and answers a drop of a
// name the rename has freed with Msg 3728.
func TestSQLServerKeyRenameOverAFreedNameRollsBackE2E(t *testing.T) {
	for _, rename := range keyRenamesOverFreedNames() {
		t.Run(rename.name, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerKeyRenameDatabase(c, []string{rename.held}, rename.declared)

			runKeyRename(c, database, connectDevDialect(c, database), sqlServerConstraints, rename)
		})
	}
}

// Oracle commits each statement by itself, so a plan that stops in the middle leaves
// the rename behind. It names the index of a key after the key and leaves it at a
// rename, so a rollback that builds another index under that name needs the key's
// index renamed too, or stops with ORA-00955.
func TestOracleKeyRenameOverAFreedNameRollsBackE2E(t *testing.T) {
	renames := append(keyRenamesOverFreedNames(), keyRenamesOverDroppedTables()...)
	renames = append(renames, keyRename{
		name: "a UNIQUE a foreign key references gives the name",
		held: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE TABLE b (u INT, CONSTRAINT q1 UNIQUE (u));\n" +
			"CREATE TABLE c (u INT, CONSTRAINT c1 FOREIGN KEY (u) REFERENCES b (u));\n",
		declared: "CREATE TABLE a (id INT NOT NULL, CONSTRAINT q1 PRIMARY KEY (id));\nCREATE TABLE b (u INT);\nCREATE TABLE c (u INT);\n",
		before:   []string{"a k1 p", "b q1 u", "c c1 f"}, after: []string{"a q1 p"},
	})
	for _, rename := range renames {
		t.Run(rename.name, func(t *testing.T) {
			c := qt.New(t)
			_, dbURL, conn := oracleCaseSensitiveAccount(c, c.Context())
			rename.held, rename.declared = oracleNumbers(rename.held), oracleNumbers(rename.declared)
			runAsAccount(c, c.Context(), conn, strings.Split(strings.TrimSuffix(rename.held, ";\n"), ";\n"))

			runKeyRename(c, dbURL, conn, oracleConstraints, rename)
		})
	}
}

// oracleNumbers writes the columns of a document the way Oracle stores them. A key
// makes its column NOT NULL, and Oracle keeps a NOT NULL written beside it as a
// CHECK of its own.
func oracleNumbers(document string) string {
	return strings.ReplaceAll(strings.ReplaceAll(document, " INT NOT NULL", " INT"), " INT", " NUMBER(10)")
}

// A CHECK shares names with the key of its table on the PostgreSQL family. It leaves
// after the index that takes the key's old name is built, so the rename has no
// place, and nothing of the plan runs.
func TestKeyRenameOverACheckOfItsTableIsRefusedE2E(t *testing.T) {
	for _, server := range []identityServer{{name: "PostgreSQL", engine: dbtarget.PostgreSQL}, {name: "CockroachDB", engine: dbtarget.CockroachDB}} {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL := dbtarget.Scratch(c, server.engine)
			conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			_, err = conn.ExecContext(c.Context(), "CREATE TABLE a (id INT NOT NULL, v INT, CONSTRAINT k1 PRIMARY KEY (id), CONSTRAINT k2 CHECK (v > 0))")
			c.Assert(err, qt.IsNil)

			refused := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--auto-approve", "--schema-file", writeDeclaredSchema(c,
				"CREATE TABLE a (id INT NOT NULL, v INT, CONSTRAINT k2 PRIMARY KEY (id));\nCREATE INDEX k1 ON a (v);\n"))

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, "make the change in two migrations")
			c.Assert(renamedConstraints(c, conn, postgresFamilyConstraints), qt.DeepEquals, []string{"a k1 p", "a k2 c"})
		})
	}
}

// Two keys that trade names have no order on YugabyteDB, where a key's name is taken
// once in a schema, and the plan is refused before a statement runs.
func TestKeysThatTradeNamesAreRefusedE2E(t *testing.T) {
	c := qt.New(t)
	dbURL := dbtarget.Scratch(c, dbtarget.YugabyteDB)
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	_, err = conn.ExecContext(c.Context(), `CREATE TABLE a (id INT, CONSTRAINT k1 PRIMARY KEY (id));
CREATE TABLE b (id INT, CONSTRAINT k2 PRIMARY KEY (id));`)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "ALTER TABLE a RENAME CONSTRAINT k1 TO k2")
	c.Assert(err, qt.ErrorMatches, `(?s).*relation "k2" already exists.*`)

	refused := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--auto-approve", "--schema-file", writeDeclaredSchema(c,
		"CREATE TABLE a (id INT, n INT, CONSTRAINT k2 PRIMARY KEY (id));\nCREATE TABLE b (id INT, CONSTRAINT k1 PRIMARY KEY (id));\n"))

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, "part of a name cycle; rename one key to an unused name in a separate migration first")
	c.Assert(renamedConstraints(c, conn, postgresFamilyConstraints), qt.DeepEquals, []string{"a k1 p", "b k2 p"})
}
