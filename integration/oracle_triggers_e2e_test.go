//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
)

// oracleTriggerTable is the table every declaration in these tests holds.
const oracleTriggerTable = "CREATE TABLE orders (\n  id NUMBER(10) PRIMARY KEY,\n  amount NUMBER(10),\n  note VARCHAR2(100)\n);\n"

// oracleTriggersV1 declares a row trigger ended by the slash line SQL*Plus
// reads, a row trigger with an UPDATE OF list in an order other than the
// stored one, row aliases, a WHEN condition and a block holding an END IF, a
// statement trigger, and a trigger created disabled.
const oracleTriggersV1 = oracleTriggerTable + `
CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW
BEGIN
  :NEW.note := 'new';
END;
/

CREATE OR REPLACE TRIGGER orders_bu BEFORE UPDATE OF note, amount ON orders
REFERENCING OLD AS o NEW AS n
FOR EACH ROW WHEN (n.amount > 0)
DECLARE
  v NUMBER;
BEGIN
  IF :n.amount > 10 THEN
    :n.note := 'big';
  END IF;
END;
/

CREATE TRIGGER orders_as AFTER INSERT OR DELETE ON orders
BEGIN
  NULL;
END;
/

CREATE TRIGGER orders_ad AFTER DELETE ON orders FOR EACH ROW DISABLE
BEGIN
  NULL;
END;
`

// oracleTriggersV2 changes the body of orders_bi, enables orders_ad and
// leaves orders_as out.
const oracleTriggersV2 = oracleTriggerTable + `
CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW
BEGIN
  :NEW.note := 'newer';
END;
/

CREATE OR REPLACE TRIGGER orders_bu BEFORE UPDATE OF note, amount ON orders
REFERENCING OLD AS o NEW AS n
FOR EACH ROW WHEN (n.amount > 0)
DECLARE
  v NUMBER;
BEGIN
  IF :n.amount > 10 THEN
    :n.note := 'big';
  END IF;
END;
/

CREATE TRIGGER orders_ad AFTER DELETE ON orders FOR EACH ROW ENABLE
BEGIN
  NULL;
END;
`

// oracleTriggersV3 disables orders_bi and changes nothing else.
const oracleTriggersV3 = oracleTriggerTable + `
CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW DISABLE
BEGIN
  :NEW.note := 'newer';
END;
/

CREATE OR REPLACE TRIGGER orders_bu BEFORE UPDATE OF note, amount ON orders
REFERENCING OLD AS o NEW AS n
FOR EACH ROW WHEN (n.amount > 0)
DECLARE
  v NUMBER;
BEGIN
  IF :n.amount > 10 THEN
    :n.note := 'big';
  END IF;
END;
/

CREATE TRIGGER orders_ad AFTER DELETE ON orders FOR EACH ROW
BEGIN
  NULL;
END;
`

// TestOracleTriggersE2E_Lifecycle applies a declaration of triggers to an
// account of its own, then a body change, a removal and a status change, and
// reads each result back from USER_TRIGGERS and USER_OBJECTS. After every
// apply a second one plans nothing: without the trigger read every declared
// trigger is planned again and fails with ORA-04081, and a removed trigger
// stays. The read of the account round-trips through the SQL reader, and the
// replaced trigger fires with its new body.
func TestOracleTriggersE2E_Lifecycle(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)

	steps := []struct {
		name     string
		declared string
		// planned is each statement the plan prints, in order.
		planned []string
		// absent is a statement the plan must not print.
		absent []string
		// triggers is each trigger as name, type, status and validity.
		triggers []string
	}{
		{
			name:     "create",
			declared: oracleTriggersV1,
			planned: []string{
				"CREATE TRIGGER orders_ad AFTER DELETE ON orders\nFOR EACH ROW\nDISABLE\n",
				"CREATE TRIGGER orders_as AFTER INSERT OR DELETE ON orders\nBEGIN",
				"CREATE TRIGGER orders_bu BEFORE UPDATE OF note, amount ON orders\nREFERENCING OLD AS o NEW AS n\nFOR EACH ROW\nWHEN (n.amount > 0)\nDECLARE",
			},
			triggers: []string{
				"ORDERS_AD AFTER EACH ROW DISABLED VALID",
				"ORDERS_AS AFTER STATEMENT ENABLED VALID",
				"ORDERS_BI BEFORE EACH ROW ENABLED VALID",
				"ORDERS_BU BEFORE EACH ROW ENABLED VALID",
			},
		},
		{
			name:     "replace a body, drop a trigger and enable another",
			declared: oracleTriggersV2,
			planned: []string{
				"ALTER TRIGGER orders_ad ENABLE;",
				"CREATE OR REPLACE TRIGGER orders_bi BEFORE INSERT ON orders\nFOR EACH ROW\nBEGIN\n  :NEW.note := 'newer';\nEND;",
				"DROP TRIGGER ORDERS_AS;",
			},
			absent: []string{"orders_bu", "CREATE OR REPLACE TRIGGER orders_ad"},
			triggers: []string{
				"ORDERS_AD AFTER EACH ROW ENABLED VALID",
				"ORDERS_BI BEFORE EACH ROW ENABLED VALID",
				"ORDERS_BU BEFORE EACH ROW ENABLED VALID",
			},
		},
		{
			name:     "disable in place",
			declared: oracleTriggersV3,
			planned:  []string{"ALTER TRIGGER orders_bi DISABLE;"},
			absent:   []string{"CREATE OR REPLACE TRIGGER", "DROP TRIGGER", "orders_ad", "orders_bu"},
			triggers: []string{
				"ORDERS_AD AFTER EACH ROW ENABLED VALID",
				"ORDERS_BI BEFORE EACH ROW DISABLED VALID",
				"ORDERS_BU BEFORE EACH ROW ENABLED VALID",
			},
		},
	}
	for _, step := range steps {
		schemaPath := writeDeclaredSchema(c, step.declared)
		stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
			"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

		comment := qt.Commentf("step %s\nstdout:\n%s\nstderr:\n%s", step.name, stdout, stderr)
		c.Assert(err, qt.IsNil, comment)
		for _, statement := range step.planned {
			c.Assert(stdout, qt.Contains, statement, comment)
		}
		for _, statement := range step.absent {
			c.Assert(stdout, qt.Not(qt.Contains), statement, comment)
		}
		c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, step.triggers, comment)

		again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
			"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--dry-run")
		c.Assert(err, qt.IsNil, qt.Commentf("step %s\nstdout:\n%s\nstderr:\n%s", step.name, again, againStderr))
		c.Assert(again, qt.Contains, "Schema is synced", qt.Commentf("step %s\nstdout:\n%s", step.name, again))
	}

	// The account read back as SQL is the account: applied, it plans nothing.
	read, readStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "db", "read", "--db-url", dbURL)
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", readStderr))
	c.Assert(read, qt.Contains, "CREATE TRIGGER ORDERS_BU BEFORE UPDATE OF NOTE, AMOUNT ON ORDERS\nREFERENCING OLD AS O NEW AS N\nFOR EACH ROW\nWHEN (n.amount > 0)\n")
	c.Assert(read, qt.Contains, "CREATE TRIGGER ORDERS_BI BEFORE INSERT ON ORDERS\nFOR EACH ROW\nDISABLE\n")
	readPath := filepath.Join(c.TempDir(), "read.sql")
	c.Assert(os.WriteFile(readPath, []byte(read), 0o600), qt.IsNil)
	replayed, replayedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", readPath, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", replayed, replayedStderr))
	c.Assert(replayed, qt.Contains, "Schema is synced")

	// The replaced body fires once the trigger is enabled again.
	runAsAccount(c, ctx, conn, []string{"ALTER TRIGGER orders_bi ENABLE", "INSERT INTO orders (id, amount) VALUES (1, 5)"})
	var note string
	c.Assert(conn.QueryRowContext(ctx, "SELECT note FROM orders WHERE id = 1").Scan(&note), qt.IsNil)
	c.Assert(note, qt.Equals, "newer")
}

// TestOracleTriggersE2E_ReadLeavesOutWhatItDoesNotModel holds a compound
// trigger and a DDL trigger on the schema beside a declared table. The read
// names both as left out, so the apply neither drops them nor reports a
// comparison it did not make, and both stay.
func TestOracleTriggersE2E_ReadLeavesOutWhatItDoesNotModel(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{
		"CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, amount NUMBER(10), note VARCHAR2(100))",
		"CREATE TRIGGER orders_comp FOR INSERT ON orders COMPOUND TRIGGER\n" +
			"  BEFORE EACH ROW IS BEGIN :NEW.note := 'c'; END BEFORE EACH ROW;\nEND orders_comp;",
		"CREATE TRIGGER ddl_watch AFTER DDL ON SCHEMA BEGIN NULL; END;",
	})
	schemaPath := writeDeclaredSchema(c, oracleTriggerTable)

	stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Contains, "Schema is synced")
	c.Assert(stderr, qt.Contains, `compound trigger "ORDERS_COMP" in the database (Ptah does not model compound triggers)`)
	c.Assert(stderr, qt.Contains, `schema trigger "DDL_WATCH" in the database (it fires on a schema event, and Ptah models triggers on a table or a view)`)
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, []string{
		"DDL_WATCH AFTER EVENT ENABLED VALID",
		"ORDERS_COMP COMPOUND ENABLED VALID",
	})
}

// oracleStatusTrigger declares orders_bi enabled, and oracleStatusTriggerOff
// the same trigger disabled.
const (
	oracleStatusTrigger = oracleTriggerTable + "CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW\n" +
		"BEGIN\n  :NEW.note := 'new';\nEND;\n/\n"
	oracleStatusTriggerOff = oracleTriggerTable + "CREATE TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW DISABLE\n" +
		"BEGIN\n  :NEW.note := 'new';\nEND;\n/\n"
)

// TestOracleTriggersE2E_ReadsBackAStatusMigration generates the migration for a
// change of a trigger's status alone and reads its files back as schema files
// over the declarations they change. The up file over the enabled declaration
// is the disabled one: applied, it disables the trigger, and the disabled
// declaration then plans nothing. The down file over the disabled declaration
// plans the trigger enabled again. A reader without ALTER TRIGGER refuses both
// files with "unsupported ALTER target: TRIGGER".
func TestOracleTriggersE2E_ReadsBackAStatusMigration(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	enabled := writeDeclaredSchema(c, oracleStatusTrigger)
	disabled := writeDeclaredSchema(c, oracleStatusTriggerOff)
	created, createdStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", enabled, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", created, createdStderr))
	migrations := c.TempDir()
	generated, generatedStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "generate",
		"--db-url", dbURL, "--schema-file", disabled, "--migrations-dir", migrations, "--name", "disable")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated, generatedStderr))
	up := migrationFile(c, migrations, "*_disable.up.sql")
	down := migrationFile(c, migrations, "*_disable.down.sql")
	c.Assert(readText(c, up), qt.Contains, "\nALTER TRIGGER orders_bi DISABLE;")
	c.Assert(readText(c, down), qt.Contains, "\nALTER TRIGGER ORDERS_BI ENABLE;")

	applied, appliedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", enabled, "--schema-file", up, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied, appliedStderr))
	c.Assert(applied, qt.Contains, "Planned schema changes:\nALTER TRIGGER orders_bi DISABLE;\n")
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, []string{"ORDERS_BI BEFORE EACH ROW DISABLED VALID"})
	synced, syncedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", disabled, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced, syncedStderr))
	c.Assert(synced, qt.Contains, "Schema is synced")
	reverted, revertedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", disabled, "--schema-file", down, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", reverted, revertedStderr))
	c.Assert(reverted, qt.Contains, "Planned schema changes:\nALTER TRIGGER orders_bi ENABLE;\n")
}

// migrationFile is the one file of dir whose name matches pattern.
func migrationFile(c *qt.C, dir, pattern string) string {
	c.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, pattern))
	c.Assert(err, qt.IsNil)
	c.Assert(matches, qt.HasLen, 1)
	return matches[0]
}

// readText is the content of the file at path.
func readText(c *qt.C, path string) string {
	c.Helper()
	content, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	return string(content)
}

// TestOracleTriggersE2E_UndeclaredTriggerIsKeptByExclusion holds a trigger an
// operator created by hand beside a declared table, and a schema that does not
// declare it. The plan drops it, and the DROP is rated destructive: schema
// apply names it and asks for YES, and cancels on any other answer, and
// migrations up refuses a migration holding it without --allow-destructive.
// The trigger survives both. Excluded by its table and its name, it is left
// out of both plans, so the apply plans nothing and the trigger stays without
// being declared.
func TestOracleTriggersE2E_UndeclaredTriggerIsKeptByExclusion(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{
		"CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, amount NUMBER(10), note VARCHAR2(100))",
		"CREATE TRIGGER orders_audit BEFORE INSERT ON orders FOR EACH ROW BEGIN :NEW.note := 'audited'; END;",
	})
	schemaPath := writeDeclaredSchema(c, oracleTriggerTable)
	kept := []string{"ORDERS_AUDIT BEFORE EACH ROW ENABLED VALID"}

	prompted, promptedStderr, err := runCLIProcessAnswering(ctx, c.TempDir(), binary, "no\n",
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", prompted, promptedStderr))
	c.Assert(prompted, qt.Contains, "Planned schema changes:\nDROP TRIGGER ORDERS_AUDIT;\n")
	c.Assert(prompted, qt.Contains, "Plan rating: destructive\n"+
		"Statement 1 of 1, destructive: DROP TRIGGER removes executable behavior from every write to its table\n"+
		"  DROP TRIGGER ORDERS_AUDIT\n")
	c.Assert(prompted, qt.Contains, "Schema apply canceled.")
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, kept)

	migrations := c.TempDir()
	generated, generatedStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "generate",
		"--db-url", dbURL, "--schema-file", schemaPath, "--migrations-dir", migrations, "--name", "drop_audit")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated, generatedStderr))
	up, upStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "up",
		"--db-url", dbURL, "--migrations-dir", migrations)
	c.Assert(err, qt.IsNotNil, qt.Commentf("stdout:\n%s", up))
	c.Assert(upStderr, qt.Matches, `(?s).*pending migrations contain destructive statements; rerun with --allow-destructive after review:\n`+
		`- [^\n]*_drop_audit\.up\.sql:5 destructive/drop-object .*`)
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, kept)

	excluded := "ORDERS.ORDERS_AUDIT[type=trigger]"
	applied, appliedStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "schema", "apply",
		"--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve", "--exclude", excluded)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied, appliedStderr))
	c.Assert(applied, qt.Contains, "Schema is synced")
	c.Assert(applied, qt.Not(qt.Contains), "DROP TRIGGER")
	unchanged := c.TempDir()
	regenerated, regeneratedStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "migrations", "generate",
		"--db-url", dbURL, "--schema-file", schemaPath, "--migrations-dir", unchanged, "--exclude", excluded)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", regenerated, regeneratedStderr))
	c.Assert(regenerated, qt.Contains, "no migration files generated")
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, kept)
}

// runCLIProcessAnswering runs the binary as runCLIProcess does, with answer
// on its standard input, as a person typing at a prompt would.
func runCLIProcessAnswering(
	ctx context.Context,
	dir,
	binaryPath,
	answer string,
	args ...string,
) (stdoutText, stderrText string, err error) {
	cmd := exec.CommandContext(ctx, binaryPath, args...)
	cmd.Dir = dir
	cmd.Env = clirun.WithoutPtahVariables(os.Environ())
	cmd.Stdin = strings.NewReader(answer)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	return stdout.String(), stderr.String(), err
}

// oracleWhenCondition is a WHEN condition of 174 comparisons joined by OR,
// 3996 bytes long with pad 0, and pad bytes longer with more spaces after its
// first column name. Oracle stores the condition as written.
func oracleWhenCondition(pad int) string {
	terms := make([]string, 174)
	for i := range terms {
		terms[i] = fmt.Sprintf("n.note = 'v%05d'", i)
	}
	terms[0] = "n.note" + strings.Repeat(" ", 1+pad) + "= 'v00000'"
	return strings.Join(terms, "\n  OR ")
}

// oracleLongTriggerBody is a PL/SQL block of 1000 numbered statements, 46948
// bytes long, which no 32 KB buffer holds.
func oracleLongTriggerBody() string {
	lines := make([]string, 1000)
	for i := range lines {
		lines[i] = fmt.Sprintf("  v := v + %d; -- step %05d of the long body", i, i)
	}
	return "DECLARE\n  v NUMBER := 0;\nBEGIN\n" + strings.Join(lines, "\n") + "\n  :n.note := 'long';\nEND;"
}

// oracleWideTrigger declares a table of 33 columns and a trigger whose UPDATE
// OF list names all but the key. With last columns long, its ALL_TRIGGERS
// DESCRIPTION, as Oracle writes it for the statement Ptah renders, is
// 3940+last bytes long.
func oracleWideTrigger(last int) string {
	columns := make([]string, 30, 32)
	for i := range columns {
		columns[i] = fmt.Sprintf("c%03d_%s", i, strings.Repeat("x", 120))
	}
	columns = append(columns, "y81_"+strings.Repeat("z", 77), fmt.Sprintf("w%d_%s", last, strings.Repeat("v", last-4)))
	definitions := make([]string, len(columns))
	for i, column := range columns {
		definitions[i] = column + " NUMBER(10)"
	}
	return "CREATE TABLE wide (\n  id NUMBER(10) PRIMARY KEY,\n  " + strings.Join(definitions, ",\n  ") + "\n);\n" +
		"CREATE TRIGGER wide_bu BEFORE UPDATE OF " + strings.Join(columns, ", ") + " ON wide FOR EACH ROW\n" +
		"BEGIN\n  NULL;\nEND;\n/\n"
}

// oracleLongTrigger declares a row trigger whose WHEN condition is
// oracleWhenCondition(pad) and whose body is oracleLongTriggerBody.
func oracleLongTrigger(pad int) string {
	return "CREATE TRIGGER orders_bu BEFORE UPDATE ON orders REFERENCING NEW AS n FOR EACH ROW\n" +
		"WHEN (" + oracleWhenCondition(pad) + ")\n" + oracleLongTriggerBody() + "\n/\n"
}

// TestOracleTriggersE2E_LongestTextsReadBack declares the longest trigger texts
// Oracle stores: a WHEN condition of 4000 bytes and a description of 4000
// bytes, the size of ALL_TRIGGERS.WHEN_CLAUSE and DESCRIPTION, and a body of
// 46948 bytes in the TRIGGER_BODY LONG. Applied, a second apply plans nothing:
// each column holds the whole text, and the read takes it whole.
//
// A longer WHEN condition or description cannot be declared, so a cut value
// cannot be read: Oracle 21.3 and 23.26.4 refuse a WHEN condition of 4001
// bytes with ORA-04096 and a description of 4001 bytes with ORA-04086, counted
// in bytes, which TestOracleTriggersE2E_FailurePath pins.
func TestOracleTriggersE2E_LongestTextsReadBack(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	schemaPath := writeDeclaredSchema(c, oracleTriggerTable+oracleLongTrigger(4)+oracleWideTrigger(60))

	applied, appliedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied, appliedStderr))
	lengths := accountNames(c, ctx, conn,
		"SELECT trigger_name || ' ' || NVL(LENGTHB(when_clause), 0) || ' ' || LENGTHB(description) FROM user_triggers "+
			"WHERE trigger_name = 'ORDERS_BU' OR trigger_name = 'WIDE_BU' ORDER BY trigger_name")
	again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", again, againStderr))
	read, readStderr, err := runCLIProcess(ctx, c.TempDir(), binary, "db", "read", "--db-url", dbURL)
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", readStderr))

	c.Assert(lengths[1], qt.Equals, "WIDE_BU 0 4000")
	c.Assert(lengths[0], qt.Matches, `ORDERS_BU 4000 \d+`)
	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(read, qt.Contains, "WHEN ("+oracleWhenCondition(4)+")\n")
	c.Assert(read, qt.Contains, "  v := v + 999; -- step 00999 of the long body\n  :n.note := 'long';\nEND;")
	c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, []string{
		"ORDERS_BU BEFORE EACH ROW ENABLED VALID",
		"WIDE_BU BEFORE EACH ROW ENABLED VALID",
	})
}

// TestOracleTriggersE2E_FailurePath refuses a declared trigger Ptah does not
// model before it changes the account, and refuses to report as applied a
// trigger the server created INVALID.
func TestOracleTriggersE2E_FailurePath(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	tests := []struct {
		name     string
		declared string
		wantErr  string
		// triggers is each trigger the account holds after the refusal, as
		// name, type, status and validity.
		triggers []string
	}{
		{
			name: "a compound trigger",
			declared: oracleTriggerTable + "CREATE TRIGGER orders_comp FOR INSERT ON orders COMPOUND TRIGGER\n" +
				"  BEFORE EACH ROW IS BEGIN :NEW.note := 'c'; END BEFORE EACH ROW;\nEND orders_comp;\n/\n",
			wantErr:  "trigger orders_comp is a compound trigger, which Ptah does not model; keep it out of the schema",
			triggers: make([]string, 0),
		},
		{
			name:     "a DDL trigger on the schema",
			declared: oracleTriggerTable + "CREATE TRIGGER ddl_watch AFTER DDL ON SCHEMA BEGIN NULL; END;\n/\n",
			wantErr:  "trigger ddl_watch fires on the DDL event of a schema or a database, and Ptah models triggers on a table or a view",
			triggers: make([]string, 0),
		},
		{
			name:     "a WHEN condition of 4001 bytes, which Oracle refuses",
			declared: oracleTriggerTable + oracleLongTrigger(5),
			wantErr:  "ORA-04096: trigger 'ORDERS_BU' has a WHEN clause which is too large, limit 2K",
			triggers: make([]string, 0),
		},
		{
			name:     "a description of 4001 bytes, which Oracle refuses",
			declared: oracleWideTrigger(61),
			wantErr:  "ORA-04086: trigger description too long, move comments into triggering code",
			triggers: make([]string, 0),
		},
		{
			name: "a WHEN condition on an INSTEAD OF trigger, which Oracle refuses with ORA-25004",
			declared: oracleTriggerTable + "CREATE VIEW orders_v AS SELECT id, note FROM orders;\n" +
				"CREATE TRIGGER orders_vi INSTEAD OF INSERT ON orders_v FOR EACH ROW WHEN (NEW.id > 0)\nBEGIN\n  NULL;\nEND;\n/\n",
			wantErr:  "trigger orders_vi fires INSTEAD OF and has a WHEN condition; Oracle takes a WHEN only on a BEFORE or AFTER trigger",
			triggers: make([]string, 0),
		},
		{
			name: "a body that does not compile",
			declared: oracleTriggerTable + "CREATE TRIGGER orders_bad BEFORE INSERT ON orders FOR EACH ROW\n" +
				"BEGIN\n  :NEW.missing := 1;\nEND;\n/\n",
			wantErr:  "TRIGGER ORDERS_BAD was created with compilation errors and is INVALID\n  line 2, column 3: PLS-00049: bad bind variable 'NEW.MISSING'",
			triggers: []string{"ORDERS_BAD BEFORE EACH ROW ENABLED INVALID"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
			schemaPath := writeDeclaredSchema(c, test.declared)

			stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
				"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

			c.Assert(err, qt.IsNotNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stderr, qt.Contains, test.wantErr, qt.Commentf("stdout:\n%s", stdout))
			c.Assert(stdout, qt.Not(qt.Contains), "Schema apply completed successfully")
			c.Assert(oracleAccountTriggers(c, ctx, conn), qt.DeepEquals, test.triggers)
		})
	}
}

// oracleQuotedAliasTrigger declares a trigger whose NEW row is named by alias,
// as REFERENCING writes it, and read by the WHEN condition.
func oracleQuotedAliasTrigger(alias string) string {
	return oracleTriggerTable + "CREATE TRIGGER orders_bi BEFORE INSERT ON orders REFERENCING NEW AS " + alias +
		" FOR EACH ROW WHEN (" + alias + ".amount > 0)\nBEGIN\n  NULL;\nEND;\n/\n"
}

// TestOracleTriggersE2E_QuotedRowAlias declares a NEW row alias quoted in
// lower case. USER_TRIGGERS stores it as REFERENCING NEW AS n, without the
// quotes, and stores a bare n as N. A second apply plans nothing, and a bare n
// declared against it is a different alias, which the plan replaces. Compared
// without regard to quotes and case, the quoted alias reads as changed on
// every apply, and the bare one as the same alias.
func TestOracleTriggersE2E_QuotedRowAlias(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	quoted := writeDeclaredSchema(c, oracleQuotedAliasTrigger(`"n"`))
	bare := writeDeclaredSchema(c, oracleQuotedAliasTrigger("n"))

	applied, appliedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", quoted, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied, appliedStderr))
	again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", quoted, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", againStderr))
	renamed, renamedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", bare, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", renamedStderr))
	var referencing string
	c.Assert(conn.QueryRowContext(ctx, "SELECT referencing_names FROM user_triggers WHERE trigger_name = 'ORDERS_BI'").
		Scan(&referencing), qt.IsNil)

	c.Assert(referencing, qt.Equals, "REFERENCING NEW AS n OLD AS OLD")
	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(renamed, qt.Contains, "REFERENCING NEW AS n\n", qt.Commentf("stdout:\n%s", renamed))
}

// oracleUpdateOfTrigger declares a table with a column "note" and a column
// NOTE beside it, and a trigger that fires on an update of column.
func oracleUpdateOfTrigger(column string) string {
	return "CREATE TABLE orders (\n  id NUMBER(10) PRIMARY KEY,\n  \"note\" VARCHAR2(100),\n  NOTE VARCHAR2(100)\n);\n" +
		"CREATE TRIGGER orders_bu BEFORE UPDATE OF " + column + " ON orders FOR EACH ROW\nBEGIN\n  NULL;\nEND;\n/\n"
}

// TestOracleTriggersE2E_QuotedUpdateOfColumn declares a trigger on an update
// of the column "note", quoted in lower case, beside a column NOTE. A second
// apply plans nothing, and the trigger declared on a bare note, which names
// NOTE, fires on another column, which the plan replaces. Folded to lower case
// before they are compared, both columns are note, and the plan reports the
// moved trigger as synced (stokaro/ptah#7272).
func TestOracleTriggersE2E_QuotedUpdateOfColumn(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	quoted := writeDeclaredSchema(c, oracleUpdateOfTrigger(`"note"`))
	bare := writeDeclaredSchema(c, oracleUpdateOfTrigger("note"))

	applied, appliedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", quoted, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied, appliedStderr))
	again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", quoted, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", againStderr))
	moved, movedStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
		"schema", "apply", "--db-url", dbURL, "--schema-file", bare, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", movedStderr))
	var column string
	c.Assert(conn.QueryRowContext(ctx, "SELECT column_name FROM user_trigger_cols WHERE trigger_name = 'ORDERS_BU'").
		Scan(&column), qt.IsNil)

	c.Assert(column, qt.Equals, "note")
	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(moved, qt.Contains, "BEFORE UPDATE OF note ON orders", qt.Commentf("stdout:\n%s", moved))
}

// oracleAccountTriggers lists the account's triggers as name, type, status and
// validity: USER_TRIGGERS.STATUS says ENABLED of a trigger that did not
// compile, so USER_OBJECTS.STATUS is read beside it.
func oracleAccountTriggers(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	return accountNames(c, ctx, conn,
		"SELECT t.trigger_name || ' ' || t.trigger_type || ' ' || t.status || ' ' || o.status "+
			"FROM user_triggers t JOIN user_objects o ON o.object_name = t.trigger_name AND o.object_type = 'TRIGGER' "+
			"ORDER BY t.trigger_name")
}
