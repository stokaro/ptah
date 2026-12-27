//go:build integration

package integration_test

import (
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleViewColumnNamesE2E reads views the author created with a
// column list. ALL_VIEWS holds the query without the list, so the names come
// from the columns of the view. A file with the same statements plans nothing,
// one with other names replaces the view, and SQL written from the read creates
// views with the same columns.
func TestSchemaApplyOracleViewColumnNamesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	statements := []string{
		"CREATE TABLE t (id NUMBER, b VARCHAR2(10))",
		"CREATE VIEW v (x, y) AS SELECT id, b FROM t",
		"CREATE VIEW total (n) AS SELECT SUM(id) FROM t",
		`CREATE VIEW quoted ("Q q") AS SELECT id FROM t`,
		"CREATE VIEW same (id, b) AS SELECT id, b FROM t",
		"CREATE VIEW star AS SELECT * FROM t",
		"CREATE VIEW checked (z) AS SELECT id FROM t WHERE id > 0 WITH CHECK OPTION",
	}
	runOracleStatements(c, account, statements)
	declared := strings.Join(statements, ";\n") + ";\n"
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: environmentWithoutPtahVariables()}
	const columns = "SELECT c.table_name || ' ' || c.column_name FROM user_tab_columns c JOIN user_views v ON v.view_name = c.table_name ORDER BY c.table_name, c.column_id"
	created := oracleTexts(c, account.owner, columns)

	same := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", writeDeclaredSchema(c, declared), "--exit-code")
	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql")
	renamed := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--auto-approve",
		"--schema-file", writeDeclaredSchema(c, strings.Replace(declared, "(x, y)", "(x, z)", 1)))
	afterRename := oracleTexts(c, account.owner, columns)

	c.Assert(same.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", same.Stdout, same.Stderr))
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(renamed.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", renamed.Stderr))
	c.Assert(afterRename, qt.DeepEquals, []string{
		"CHECKED Z", "QUOTED Q q", "SAME ID", "SAME B", "STAR ID", "STAR B", "TOTAL N", "V X", "V Z",
	})

	other := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	restored := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", other.url, "--auto-approve",
		"--schema-file", writeDeclaredSchema(c, inspected.Stdout))
	c.Assert(restored.ExitCode, qt.Equals, 0, qt.Commentf("schema:\n%s\nstderr:\n%s", inspected.Stdout, restored.Stderr))
	c.Assert(oracleTexts(c, other.owner, columns), qt.DeepEquals, created)
}
