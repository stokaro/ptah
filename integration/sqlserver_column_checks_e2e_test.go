//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyRefusesTwoSQLServerChecksOnOneColumn_FailurePath applies a
// SQL file whose column carries two inline CHECKs. SQL Server refuses that
// statement with error 8148, named or not, so the file is refused before the
// plan runs and the database is left empty. Read as two table CHECKs, the
// file would apply a table the statement it states could never create
// (stokaro/ptah#7434).
func TestSchemaApplyRefusesTwoSQLServerChecksOnOneColumn_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "unnamed",
			statement: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0) CHECK (n < 100))",
		},
		{
			name:      "named",
			statement: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CONSTRAINT a CHECK (n > 0) CONSTRAINT b CHECK (n < 100))",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			empty := sqlServerTableOf(c)
			_, refused := connectDevDialect(c, empty).ExecContext(c.Context(), test.statement)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", empty,
				"--schema-file", sqlServerSchemaFile(c, test.statement+";\n"), "--auto-approve")

			c.Assert(refused, qt.ErrorMatches, `(?s).*More than one column CHECK constraint specified for column 'n'.*`)
			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", applied.Stdout))
			c.Assert(applied.Stderr, qt.Contains, "column n carries a second CHECK: SQL Server accepts one CHECK on a column")
			c.Assert(sqlServerCheckRows(c, empty), qt.HasLen, 0)
		})
	}
}
