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
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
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

// TestSchemaApplyOracleUnnamedViewColumnsE2E applies a file that states the
// query of a view without its column list, as one written from ALL_VIEWS alone
// does. Oracle refuses the statement for its expression, so the plan is refused
// before the table ahead of the view is created.
func TestSchemaApplyOracleUnnamedViewColumnsE2E(t *testing.T) {
	const table = "CREATE TABLE t (id NUMBER, b VARCHAR2(10));\n"
	tests := []struct {
		name string
		view string
		want string
	}{
		{name: "an expression", view: "CREATE VIEW total AS SELECT SUM(id) FROM t;\n", want: "view total: column 1 of its query, SUM(id), has no name, and the server answers ORA-00998"},
		{name: "one name twice", view: "CREATE MATERIALIZED VIEW twin AS SELECT id, b id FROM t;\n", want: "materialized view twin: columns 1 and 2 of its query are both named ID, and the server answers ORA-00957"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW, CREATE MATERIALIZED VIEW")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--auto-approve",
				"--schema-file", writeDeclaredSchema(c, table+test.view))

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s", applied.Stdout))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(applied.Stderr, qt.Contains, "state the column list of the view")
			c.Assert(oracleTexts(c, account.owner, "SELECT table_name FROM user_tables WHERE table_name = 'T'"), qt.HasLen, 0)
		})
	}
}

// TestSchemaCompareOracleMaterializedViewNamesE2E applies materialized views
// whose expressions have no alias and compares them again. Oracle names each
// such column itself, by the text of the expression, so the name is not one the
// file left out.
func TestSchemaCompareOracleMaterializedViewNamesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE MATERIALIZED VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	schema := writeDeclaredSchema(c, "CREATE TABLE t (id NUMBER, b VARCHAR2(10));\n"+
		"CREATE MATERIALIZED VIEW m1 AS SELECT COUNT(*) FROM t;\n"+
		"CREATE MATERIALIZED VIEW m2 AS SELECT (id), id + 1, NVL(b, 'a text that is longer than the name of a column'), b other FROM t;\n"+
		"CREATE MATERIALIZED VIEW m3 AS SELECT NVL(b, 'q \"x\" y'), CASE WHEN id = 1 THEN 1 END FROM t;\n")

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schema, "--auto-approve")
	compared := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", schema, "--exit-code")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
}

// TestSchemaCompareOracleUnusualViewNamesE2E applies views and materialized
// views whose queries name their columns in ways a reader of the text may not
// know: a # in a name, letters outside ASCII, an alias right behind an
// expression, SELECT UNIQUE. The catalog holds each name in its own case. None
// is planned again.
func TestSchemaCompareOracleUnusualViewNamesE2E(t *testing.T) {
	queries := []string{
		"SELECT id, x#y, t.x$y FROM t",
		`SELECT höhe, имя AS straße, id "Größe" FROM t`,
		`SELECT COUNT(*)n, COUNT(*)"M", 1o FROM t`,
		"SELECT UNIQUE(id) FROM t",
		"SELECT UNIQUE höhe, x#y + 1 é FROM t",
		"SELECT CONNECT_BY_ROOT id r, höhe FROM t CONNECT BY PRIOR id = x#y",
	}
	for _, kind := range []string{"VIEW", "MATERIALIZED VIEW"} {
		t.Run(kind, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW, CREATE MATERIALIZED VIEW")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			var file strings.Builder
			file.WriteString("CREATE TABLE t (id NUMBER, x#y NUMBER, x$y NUMBER, höhe NUMBER, имя NUMBER);\n")
			for position, query := range queries {
				fmt.Fprintf(&file, "CREATE %s v%d AS %s;\n", kind, position, query)
			}
			schema := writeDeclaredSchema(c, file.String())

			applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schema, "--auto-approve")
			compared := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", schema, "--exit-code")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
			c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
			c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")
		})
	}
}
