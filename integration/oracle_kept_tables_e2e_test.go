//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// oracleKeptTables creates the tables Oracle keeps for another object: the
// storage of a nested table column, a materialized view log, the overflow
// segment and the mapping table of an index-organized table, the container of a
// materialized view, and the update log of one created FOR UPDATE. PRE is a user's table a materialized view was made
// of. The storage sorts after its parent, as the parent of a plan's drop does.
var oracleKeptTables = []string{
	"CREATE TYPE tags_t AS TABLE OF VARCHAR2(30)",
	"CREATE TABLE a_docs (id NUMBER(10) PRIMARY KEY, tags tags_t) NESTED TABLE tags STORE AS z_tags",
	"CREATE MATERIALIZED VIEW LOG ON a_docs WITH PRIMARY KEY",
	"CREATE TABLE iot (id NUMBER(10) PRIMARY KEY, a VARCHAR2(20), b VARCHAR2(2000)) ORGANIZATION INDEX INCLUDING a OVERFLOW",
	"CREATE TABLE iotm (id NUMBER(10) PRIMARY KEY, a VARCHAR2(20)) ORGANIZATION INDEX MAPPING TABLE",
	"CREATE TABLE plain (id NUMBER(10) PRIMARY KEY)",
	// PLAIN has no log, so this is a user table even on a server that
	// creates a RUPD$_ table for each primary key log.
	"CREATE GLOBAL TEMPORARY TABLE rupd$_plain (id NUMBER(10))",
	"CREATE TABLE pre (id NUMBER(10))",
	"CREATE MATERIALIZED VIEW pre ON PREBUILT TABLE AS SELECT id FROM plain",
	"CREATE MATERIALIZED VIEW mvd AS SELECT id FROM plain",
	"CREATE MATERIALIZED VIEW mvu FOR UPDATE AS SELECT id FROM plain",
	"CREATE SEQUENCE s_last",
}

// TestDropAllOracleKeptTablesE2E empties an account that holds tables Oracle
// keeps for another object. Each goes with the object it belongs to, so the
// cleanup lists none of them, and the table a materialized view was made of
// is dropped after the view. Listed on their own, the DROP TABLE of the first
// that is gone answers ORA-00942, and what follows it stays.
func TestDropAllOracleKeptTablesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE TYPE, CREATE SEQUENCE, CREATE MATERIALIZED VIEW")
	runOracleStatements(c, account, oracleKeptTables)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	dropped := clirun.Run(c, clirun.Ptah, options, "db", "drop-all", "--db-url", account.url, "--auto-approve")

	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(dropped.Stdout, qt.Not(qt.Contains), `DROP TABLE "RUPD$_A_DOCS"`)
	c.Assert(dropped.Stdout, qt.Contains, `DROP TABLE "RUPD$_PLAIN"`)
	c.Assert(oracleTexts(c, account.owner, "SELECT object_type || ' ' || object_name FROM user_objects ORDER BY 1"), qt.HasLen, 0)
}

// TestSchemaApplyOracleKeptTablesE2E reads an account that holds tables Oracle
// keeps for another object. A plan for a file that declares the tables the
// user made names none of the others. A file that declares a kept table too, as
// one an older read wrote does, plans the same with a warning, and on a database
// that does not hold the table it is refused before its first statement.
func TestSchemaApplyOracleKeptTablesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE MATERIALIZED VIEW")
	runOracleStatements(c, account, []string{
		"CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, n NUMBER(10))",
		"CREATE MATERIALIZED VIEW LOG ON docs WITH PRIMARY KEY",
		"GRANT SELECT ON MLOG$_DOCS TO " + account.role,
	})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	const docs = "CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, n NUMBER(10));\n"
	declared := writeDeclaredSchema(c, docs)

	planned := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--dry-run")
	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql")

	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CREATE TABLE MLOG$")

	older := writeDeclaredSchema(c, docs+"CREATE TABLE MLOG$_DOCS (id NUMBER(10), XID$$ NUMBER);\nCOMMENT ON TABLE MLOG$_DOCS IS 'snapshot log';\n"+
		"CREATE INDEX I_MLOG$_DOCS ON MLOG$_DOCS (XID$$);\n")
	leftOut := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--auto-approve", "--schema-file", older)
	c.Assert(leftOut.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", leftOut.Stdout, leftOut.Stderr))
	c.Assert(leftOut.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(leftOut.Stderr, qt.Contains, "MLOG$_DOCS; the server keeps such a table for another object")

	empty := newOracleRoutineAccountWithPrivileges(c, "CREATE MATERIALIZED VIEW")
	refused := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", empty.url, "--auto-approve", "--schema-file", older)
	c.Assert(refused.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s", refused.Stdout))
	c.Assert(refused.Stderr, qt.Contains, "create the log with CREATE MATERIALIZED VIEW LOG ON DOCS")
	c.Assert(oracleTexts(c, empty.owner, "SELECT table_name FROM user_tables WHERE table_name IN ('DOCS', 'MLOG$_DOCS')"), qt.HasLen, 0)
}

// TestSchemaApplyOracleVectorIndexTablesE2E reads an account whose vector
// index keeps its data in tables of its own, which the catalog marks in no
// column and lists beside the user's.
func TestSchemaApplyOracleVectorIndexTablesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE SEQUENCE")
	runOracleStatements(c, account, []string{
		"CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, v VECTOR(3, FLOAT32))",
		"CREATE VECTOR INDEX docs_v ON docs (v) ORGANIZATION NEIGHBOR PARTITIONS DISTANCE COSINE",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT COUNT(*) FROM user_tables WHERE table_name LIKE 'VECTOR$DOCS_V$%'"), qt.DeepEquals, []string{"2"})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	planned := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
		writeDeclaredSchema(c, "CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, v VECTOR(3, FLOAT32));\n"), "--dry-run")
	dropped := clirun.Run(c, clirun.Ptah, options, "db", "drop-all", "--db-url", account.url, "--auto-approve")

	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Not(qt.Contains), "VECTOR$")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT object_name FROM user_objects"), qt.HasLen, 0)
}

// runOracleStatements runs statements in a session of the account.
func runOracleStatements(c *qt.C, account oracleRoutineAccount, statements []string) {
	c.Helper()
	for _, statement := range statements {
		_, err := account.owner.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
}
