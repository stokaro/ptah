//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleTypesOfOneSizeE2E changes a column between two types
// that hold the same size: VARCHAR2 and NVARCHAR2, which holds the national
// character set, and TIMESTAMP and its form with a local time zone, which
// holds an instant. Each change reaches the server both ways, and the plan
// after it is empty. Compared by size, each pair read as one type and the
// column kept the one nobody declared.
func TestSchemaApplyOracleTypesOfOneSizeE2E(t *testing.T) {
	tests := []struct {
		name   string
		first  string
		second string
	}{
		{name: "the national character set", first: "VARCHAR2(10)", second: "NVARCHAR2(10)"},
		{name: "a local time zone", first: "TIMESTAMP(6)", second: "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
		{name: "a local time zone after a zone of its own", first: "TIMESTAMP(3) WITH TIME ZONE", second: "TIMESTAMP(3) WITH LOCAL TIME ZONE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			for _, declared := range []string{test.first, test.second, test.first} {
				schemaFile := writeDeclaredSchema(c, fmt.Sprintf("CREATE TABLE t (id NUMBER(10) PRIMARY KEY, c %s);\n", declared))

				applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(oracleTexts(c, account.owner, "SELECT data_type || CASE WHEN data_type LIKE '%VARCHAR2' THEN '(' || char_length || ')' END "+
					"FROM user_tab_cols WHERE table_name = 'T' AND column_name = 'C'"), qt.DeepEquals, []string{declared})
				again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
				c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
				c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			}
		})
	}
}
