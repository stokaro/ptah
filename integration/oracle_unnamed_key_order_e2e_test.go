//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// oracleKeyOrderQuery lists the primary keys of the account, each with its
// table and its columns in key order.
const oracleKeyOrderQuery = `SELECT c.table_name || ' ' || LISTAGG(cc.column_name, ',') WITHIN GROUP (ORDER BY cc.position)
	FROM user_constraints c JOIN user_cons_columns cc ON cc.constraint_name = c.constraint_name
	WHERE c.constraint_type = 'P' AND c.table_name IN ('GK', 'GT', 'QK', 'QN') GROUP BY c.table_name ORDER BY 1`

// TestOracleUnnamedCompositeKeyKeepsItsOrder_HappyPathE2E holds a composite key
// Oracle named in an order other than the table's. The table's own description
// compares equal to it and builds it again, a migration that drops the keys of
// gk, qk and qn and the table gt takes them all away, and its rollback adds
// each back over its columns in key order. The index behind a key in the
// table's order begins with another column, so a query that searches by the
// key's first column alone loses it. qk and qn hold the key over a column created
// in quotes, whose name is another one without them.
func TestOracleUnnamedCompositeKeyKeepsItsOrder_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{
		`CREATE TABLE gk (a NUMBER(10), b NUMBER(10), c NUMBER(10), PRIMARY KEY (b, a))`,
		`CREATE TABLE gt (a NUMBER(10), b NUMBER(10), PRIMARY KEY (b, a))`,
		`CREATE TABLE qk (a NUMBER(10), "b" NUMBER(10), PRIMARY KEY ("b", a))`,
		`CREATE TABLE qn (a NUMBER(10), "b" NUMBER(10), CONSTRAINT qn_pk PRIMARY KEY ("b", a))`,
	})
	held := []string{"GK B,A", "GT B,A", "QK b,A", "QN b,A"}
	c.Assert(accountNames(c, ctx, conn, oracleKeyOrderQuery), qt.DeepEquals, held)

	described := runPtahIn(c, "schema", "inspect", "--db-url", dbURL, "--format", "sql")
	c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))
	unchanged := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--schema-file", writeDeclaredSchema(c, described.Stdout), "--dry-run")
	c.Assert(unchanged.ExitCode, qt.Equals, 0, historyComment(unchanged))
	c.Assert(unchanged.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(unchanged))

	// A key that loses a column to the selection is out of the plan whole.
	excluded := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--schema-file", writeDeclaredSchema(c, described.Stdout),
		"--exclude", "GK.B[type=column]", "--exclude", "QK.b[type=column]", "--exclude", "QN.b[type=column]", "--dry-run")
	c.Assert(excluded.ExitCode, qt.Equals, 0, historyComment(excluded))
	c.Assert(excluded.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(excluded))

	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	generated := runPtahIn(c, "migrations", "generate", "--db-url", dbURL, "--migrations-dir", dir, "--name", "keys",
		"--schema-file", writeDeclaredSchema(c, "CREATE TABLE gk (a NUMBER(10), b NUMBER(10), c NUMBER(10));\n"+
			"CREATE TABLE qk (a NUMBER(10), \"b\" NUMBER(10));\nCREATE TABLE qn (a NUMBER(10), \"b\" NUMBER(10));\n"))
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	up := runPtahIn(c, "migrations", "up", "--db-url", dbURL, "--migrations-dir", dir, "--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(accountNames(c, ctx, conn, oracleKeyOrderQuery), qt.HasLen, 0)

	down := runPtahIn(c, "migrations", "down", "--db-url", dbURL, "--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	c.Assert(accountNames(c, ctx, conn, oracleKeyOrderQuery), qt.DeepEquals, held)
}

// TestOracleUnnamedKeyLeavesAfterItsForeignKey_HappyPathE2E drops a primary key
// that Oracle named together with the foreign key that references it, and moves
// another such key under a foreign key that leaves. Oracle answers the drop of a
// referenced key with ORA-02273. The rollback adds the keys back before the
// foreign keys that need them.
func TestOracleUnnamedKeyLeavesAfterItsForeignKey_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	const columns = " (a NUMBER(10) NOT NULL, b NUMBER(10) NOT NULL, c NUMBER(10) NOT NULL"
	runAsAccount(c, ctx, conn, []string{
		"CREATE TABLE gk" + columns + ", PRIMARY KEY (b, a))",
		"CREATE TABLE gt" + columns + ", PRIMARY KEY (b, a))",
		"CREATE TABLE fk1 (x NUMBER(10), y NUMBER(10), CONSTRAINT f1 FOREIGN KEY (x, y) REFERENCES gk (b, a))",
		"CREATE TABLE fk2 (x NUMBER(10), y NUMBER(10), CONSTRAINT f2 FOREIGN KEY (x, y) REFERENCES gt (b, a))",
	})
	const foreignKeys = "SELECT constraint_name FROM user_constraints WHERE constraint_type = 'R' ORDER BY 1"
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	generated := runPtahIn(c, "migrations", "generate", "--db-url", dbURL, "--migrations-dir", dir, "--name", "keys",
		"--schema-file", writeDeclaredSchema(c, "CREATE TABLE gk"+columns+");\nCREATE TABLE gt"+columns+", PRIMARY KEY (c));\n"+
			"CREATE TABLE fk1 (x NUMBER(10), y NUMBER(10));\nCREATE TABLE fk2 (x NUMBER(10), y NUMBER(10));\n"))
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))

	up := runPtahIn(c, "migrations", "up", "--db-url", dbURL, "--migrations-dir", dir, "--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(accountNames(c, ctx, conn, oracleKeyOrderQuery), qt.DeepEquals, []string{"GT C"})
	c.Assert(accountNames(c, ctx, conn, foreignKeys), qt.HasLen, 0)

	down := runPtahIn(c, "migrations", "down", "--db-url", dbURL, "--migrations-dir", dir, "--target", "0", "--confirm")
	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	c.Assert(accountNames(c, ctx, conn, oracleKeyOrderQuery), qt.DeepEquals, []string{"GK B,A", "GT B,A"})
	c.Assert(accountNames(c, ctx, conn, foreignKeys), qt.DeepEquals, []string{"F1", "F2"})
}
