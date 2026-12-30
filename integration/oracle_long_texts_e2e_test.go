//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// oracleLongTexts declares a view whose query is about 45 KB long and a CHECK
// of more than 4000 bytes, some of it in two-byte letters.
func oracleLongTexts() string {
	columns := make([]string, 0, 500)
	for i := range 500 {
		columns = append(columns, fmt.Sprintf("CASE WHEN id = %d THEN 'répété numéro %d' ELSE 'another value of the column' END AS c%d", i, i, i))
	}
	values := make([]string, 0, 300)
	for i := range 300 {
		values = append(values, fmt.Sprintf("'été numéro %d'", i))
	}
	return "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a VARCHAR2(100), CONSTRAINT t_ck CHECK (a IN (" + strings.Join(values, ", ") + ")));\n" +
		"CREATE VIEW long_v AS SELECT " + strings.Join(columns, ",\n  ") + "\nFROM t;\n"
}

// TestSchemaApplyOracleLongTextsE2E applies a view and a CHECK whose texts are
// longer than the 4000 bytes Oracle keeps of each in a VARCHAR2 column. Read
// from that column, the view is replaced and the CHECK dropped and added on
// every run, and an inspected file ends in the middle of the select list. The
// file `schema inspect` writes applies to a second account.
func TestSchemaApplyOracleLongTextsE2E(t *testing.T) {
	c := qt.New(t)
	source := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	target := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	declared := writeDeclaredSchema(c, oracleLongTexts())

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", source.url, "--schema-file", declared, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", source.url, "--schema-file", declared, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", source.url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	replayed := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target.url, "--schema-file",
		writeDeclaredSchema(c, inspected.Stdout), "--auto-approve")
	c.Assert(replayed.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", replayed.Stderr))
	lengths := "SELECT text_length FROM user_views UNION ALL SELECT LENGTH(search_condition_vc) FROM user_constraints WHERE constraint_name = 'T_CK'"
	c.Assert(oracleTexts(c, target.owner, lengths), qt.DeepEquals, oracleTexts(c, source.owner, lengths))
}

// TestSchemaApplyOracleLongUnnamedCheckE2E changes one of two unnamed CHECKs
// whose conditions are longer than 4000 bytes. The plan finds the one to drop
// by its whole condition, since the server named both, and the other stays.
func TestSchemaApplyOracleLongUnnamedCheckE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	list := func(column string, count int) string {
		values := make([]string, 0, count)
		for i := range count {
			values = append(values, fmt.Sprintf("'it''s number %d'", i))
		}
		return "CHECK (" + column + " IN (" + strings.Join(values, ", ") + "))"
	}

	for _, count := range []int{300, 301} {
		schemaFile := writeDeclaredSchema(c, "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a VARCHAR2(40), b VARCHAR2(40), "+
			list("a", 300)+", "+list("b", count)+");\n")
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
		c.Assert(oracleTexts(c, account.owner, "SELECT COUNT(*) FROM user_constraints WHERE table_name = 'T' AND constraint_type = 'C'"),
			qt.DeepEquals, []string{"2"})
		again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	}
}
