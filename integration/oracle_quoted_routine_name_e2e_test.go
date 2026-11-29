//go:build integration

package integration_test

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleQuotedRoutineNameE2E creates, changes and drops a
// procedure whose name is stored as "MixedCase". Written bare, the name folds
// to MIXEDCASE: the CREATE makes a second procedure, and the DROP answers
// ORA-04043. Quoted, each statement reaches the declared procedure, nothing
// named MIXEDCASE appears, and every second plan is empty.
func TestSchemaApplyOracleQuotedRoutineNameE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccount(c)
	procedure := func(body string) string {
		return "procedure \"\\\"MixedCase\\\"\" {\n  lang = \"plsql\"\n  security = \"DEFINER\"\n" +
			"  volatility = \"VOLATILE\"\n  as = \"" + body + "\"\n}\n"
	}
	steps := []struct {
		name, schema, statement string
		want                    []string
	}{
		{name: "create", schema: procedure("BEGIN NULL; END;"), statement: `CREATE OR REPLACE PROCEDURE "MixedCase"`,
			want: []string{"MixedCase PROCEDURE BEGIN NULL; END;"}},
		{name: "change", schema: procedure("BEGIN RETURN; END;"), statement: `CREATE OR REPLACE PROCEDURE "MixedCase"`,
			want: []string{"MixedCase PROCEDURE BEGIN RETURN; END;"}},
		{name: "drop", schema: "", statement: `DROP PROCEDURE "MixedCase";`},
	}
	for _, step := range steps {
		file := writeDeclaredSchemaFile(c, step.name+".hcl", step.schema)
		apply := func(args ...string) clirun.Result {
			return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute},
				append([]string{"schema", "apply", "--db-url", account.url, "--schema-file", file}, args...)...)
		}

		applied := apply("--auto-approve")
		settled := apply("--dry-run")

		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", step.name, applied.Stdout, applied.Stderr))
		c.Assert(applied.Stdout, qt.Contains, step.statement, qt.Commentf("%s", step.name))
		c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", step.name, settled.Stdout, settled.Stderr))
		c.Assert(settled.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("%s", step.name))
		c.Assert(oracleRoutinesOf(c, account.owner), qt.DeepEquals, step.want, qt.Commentf("%s", step.name))
	}
}

// oracleRoutinesOf is each procedure and function the session's account owns,
// as its stored name, its type and its source on one line, in name order.
func oracleRoutinesOf(c *qt.C, owner *sql.DB) []string {
	c.Helper()
	rows, err := owner.QueryContext(c.Context(),
		"SELECT o.object_name, o.object_type, LISTAGG(s.text) WITHIN GROUP (ORDER BY s.line) "+
			"FROM user_objects o JOIN user_source s ON s.name = o.object_name AND s.type = o.object_type "+
			"WHERE o.object_type IN ('PROCEDURE', 'FUNCTION') GROUP BY o.object_name, o.object_type ORDER BY o.object_name")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var routines []string
	for rows.Next() {
		var name, kind, source string
		c.Assert(rows.Scan(&name, &kind, &source), qt.IsNil)
		_, body, _ := strings.Cut(source, "IS\n")
		routines = append(routines, name+" "+kind+" "+strings.TrimSpace(body))
	}
	c.Assert(rows.Err(), qt.IsNil)
	return routines
}
