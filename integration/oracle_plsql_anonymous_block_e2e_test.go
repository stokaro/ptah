//go:build integration

package integration_test

import (
	"context"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestMigrationsOracleAnonymousBlocksAndInlineCodeE2E applies anonymous
// blocks, one ended by a `/` line and one with a declaration section ended by
// its semicolon, each followed by a table, and in a second migration an
// inline MLE function whose JavaScript holds semicolons and an apostrophe.
// Cut at every semicolon, the blocks were refused as statements that control
// transaction state, and the function was created from its code's first line
// while the rest failed as SQL. Applied whole, the blocks insert their rows,
// the table after them exists, and the server compiles the function from all
// of its code: the slim image, which has no MLE, reports ORA-00439 for it and
// no PLS-00881 for a missing closing delimiter. On that image the function is
// INVALID and the second migration fails, as one that leaves any unit INVALID
// does, so the test asserts what holds on either image: the function exists,
// and no error of its is a PL/SQL one.
func TestMigrationsOracleAnonymousBlocksAndInlineCodeE2E(t *testing.T) {
	c := qt.New(t)
	// Oracle 23: CREATE MLE is a privilege 19c and 21 do not have, and the
	// grant answers ORA-00990 there.
	account := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE PROCEDURE, CREATE MLE")
	grantOracleJavaScript(c, dbtarget.OracleAdmin23, account.name)
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_blocks.up.sql", `CREATE TABLE plu_anon (id NUMBER);
BEGIN
  INSERT INTO plu_anon VALUES (1);
  INSERT INTO plu_anon VALUES (2);
END;
/
<<payload>>
DECLARE
  n NUMBER := 3;
BEGIN
  INSERT INTO plu_anon VALUES (payload.n);
END payload;
CREATE TABLE after_anon (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_blocks.down.sql", "DROP TABLE after_anon;\nDROP TABLE plu_anon;\n")
	writeRoutineMigration(c, dir, "1700000001_mle.up.sql",
		"CREATE OR REPLACE FUNCTION plu_mle RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ let a = 1; /* it's */ return a; }};\n")
	writeRoutineMigration(c, dir, "1700000001_mle.down.sql", "DROP FUNCTION plu_mle;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(id) FROM plu_anon ORDER BY id"), qt.DeepEquals, []string{"1", "2", "3"},
		qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT table_name FROM user_tables WHERE table_name LIKE 'AFTER%' ORDER BY 1"),
		qt.DeepEquals, []string{"AFTER_ANON"})
	c.Assert(oracleTexts(c, account.owner, "SELECT object_name FROM user_objects WHERE object_name = 'PLU_MLE'"),
		qt.DeepEquals, []string{"PLU_MLE"})
	c.Assert(oracleTexts(c, account.owner, "SELECT COUNT(*) FROM user_errors WHERE name = 'PLU_MLE' AND text LIKE 'PLS-%'"),
		qt.DeepEquals, []string{"0"})
	c.Assert(up.Stderr, qt.Not(qt.Contains), "PLS-00881")
}

// TestMigrationsOracleRefusesABlockThatCommitsE2E applies an anonymous block
// that commits. Sent whole, it would commit the transaction the migrator
// holds; the run is refused before its first statement, and the table before
// the block does not exist.
func TestMigrationsOracleRefusesABlockThatCommitsE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_commit.up.sql", `CREATE TABLE before_commit (id NUMBER);
<<committing_block>>
BEGIN
  INSERT INTO before_commit VALUES (1);
  COMMIT;
END committing_block;
`)
	writeRoutineMigration(c, dir, "1700000000_commit.down.sql", "DROP TABLE before_commit;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(up.Stderr, qt.Contains, "controls transaction state")
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
}

// TestMigrationsOracleRefusesABlockThatCommitsThroughAPackageOrALiteralE2E
// applies blocks that end the transaction without a COMMIT statement of their
// own: through DBMS_TRANSACTION, and through a q-quoted literal EXECUTE
// IMMEDIATE runs. The last one commits after a label. Each run is refused before its first statement, and the
// table before the block does not exist.
func TestMigrationsOracleRefusesABlockThatCommitsThroughAPackageOrALiteralE2E(t *testing.T) {
	tests := []struct {
		name  string
		block string
	}{
		{name: "DBMS_TRANSACTION.COMMIT", block: "BEGIN\n  INSERT INTO before_commit VALUES (1);\n  DBMS_TRANSACTION.COMMIT;\nEND;\n"},
		{name: "a q-quoted COMMIT", block: "BEGIN\n  INSERT INTO before_commit VALUES (1);\n  EXECUTE IMMEDIATE q'[COMMIT]';\nEND;\n"},
		{name: "a block a literal holds", block: "BEGIN\n  EXECUTE IMMEDIATE 'BEGIN DBMS_TRANSACTION.ROLLBACK; END;';\nEND;\n"},
		{name: "a labeled block", block: "<<main>>\nBEGIN\n  INSERT INTO before_commit VALUES (1);\n  COMMIT;\nEND main;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
			dir := c.TempDir()
			writeRoutineMigration(c, dir, "1700000000_commit.up.sql", "CREATE TABLE before_commit (id NUMBER);\n"+test.block)
			writeRoutineMigration(c, dir, "1700000000_commit.down.sql", "DROP TABLE before_commit;\n")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(up.Stderr, qt.Contains, "controls transaction state")
			c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
		})
	}
}

// TestMigrationsOracleRefusesABlockThatRunsComputedSQLE2E applies blocks
// whose dynamic SQL is computed when they run: a concatenated EXECUTE
// IMMEDIATE and DBMS_SQL. Whether such text commits cannot be read from the
// file, so a tx-mode run is refused before its first statement, the error
// names the construct and the directive, and the table before the block does
// not exist.
func TestMigrationsOracleRefusesABlockThatRunsComputedSQLE2E(t *testing.T) {
	tests := []struct {
		name      string
		block     string
		construct string
	}{
		{name: "an EXECUTE IMMEDIATE of a word cut by a variable", construct: "EXECUTE IMMEDIATE of a computed string",
			block: "DECLARE\n  s VARCHAR2(9) := 'MIT';\nBEGIN\n  INSERT INTO before_commit VALUES (1);\n  EXECUTE IMMEDIATE 'COM' || s;\nEND;\n"},
		{name: "DBMS_SQL", construct: "DBMS_SQL",
			block: "DECLARE\n  c INTEGER := DBMS_SQL.OPEN_CURSOR;\nBEGIN\n  DBMS_SQL.PARSE(c, 'COMMIT', DBMS_SQL.NATIVE);\n  DBMS_SQL.CLOSE_CURSOR(c);\nEND;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
			dir := c.TempDir()
			writeRoutineMigration(c, dir, "1700000000_commit.up.sql", "CREATE TABLE before_commit (id NUMBER);\n"+test.block)
			writeRoutineMigration(c, dir, "1700000000_commit.down.sql", "DROP TABLE before_commit;\n")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(up.Stderr, qt.Contains, "because its "+test.construct+" runs SQL that Ptah cannot read")
			c.Assert(up.Stderr, qt.Contains, "-- atlas:txmode none")
			c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
		})
	}
}

// TestMigrationsOracleRunsComputedSQLWithoutATransactionE2E is the control
// for the refusal above: the same computed EXECUTE IMMEDIATE in a file that
// runs without a transaction is applied, and its row exists.
func TestMigrationsOracleRunsComputedSQLWithoutATransactionE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_commit.up.sql", `-- atlas:txmode none
CREATE TABLE before_commit (id NUMBER);
DECLARE
  s VARCHAR2(9) := 'MIT';
BEGIN
  INSERT INTO before_commit VALUES (1);
  EXECUTE IMMEDIATE 'COM' || s;
END;
`)
	writeRoutineMigration(c, dir, "1700000000_commit.down.sql", "DROP TABLE before_commit;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(id) FROM before_commit"), qt.DeepEquals, []string{"1"})
}

// TestMigrationsOracleRunsABlockALiteralHoldsE2E applies a block whose
// EXECUTE IMMEDIATE runs an anonymous block that controls nothing. Read with
// the predicate for a plain statement, the literal's BEGIN counted as
// transaction control and the run was refused; read as a block, it runs and
// its row exists.
func TestMigrationsOracleRunsABlockALiteralHoldsE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_literal.up.sql", `CREATE TABLE plu_literal (id NUMBER);
BEGIN
  EXECUTE IMMEDIATE 'BEGIN INSERT INTO plu_literal VALUES (7); END;';
END;
CREATE TABLE after_literal (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_literal.down.sql", "DROP TABLE plu_literal;\nDROP TABLE after_literal;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(id) FROM plu_literal"), qt.DeepEquals, []string{"7"})
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{"AFTER_LITERAL TABLE VALID", "PLU_LITERAL TABLE VALID"})
}

// grantOracleJavaScript lets account create inline MLE code, which needs the
// EXECUTE privilege on the JAVASCRIPT language beside CREATE MLE: without it
// CREATE FUNCTION fails with ORA-01031.
func grantOracleJavaScript(c *qt.C, engine dbtarget.Engine, account string) {
	c.Helper()
	admin, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, engine))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(admin)
	execOracle(context.Background(), c, admin, "GRANT EXECUTE ON JAVASCRIPT TO "+account)
}

// TestMigrationsOracleRunsALabeledBlockE2E applies a block with a label and a
// declaration the label qualifies. Cut at its first semicolon, the block loses
// the declaration, and the server refuses the pieces.
func TestMigrationsOracleRunsALabeledBlockE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_labeled.up.sql", `CREATE TABLE plu_labeled (id NUMBER, n NUMBER);
<<main>>
DECLARE
  x NUMBER := 5;
BEGIN
  INSERT INTO plu_labeled VALUES (1, main.x);
  UPDATE plu_labeled SET n = n + main.x;
END main;
/
CREATE TABLE after_labeled (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_labeled.down.sql", "DROP TABLE after_labeled;\nDROP TABLE plu_labeled;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT id || ',' || n FROM plu_labeled"), qt.DeepEquals, []string{"1,10"})
	c.Assert(oracleTexts(c, account.owner, "SELECT COUNT(*) FROM after_labeled"), qt.DeepEquals, []string{"0"})
}
