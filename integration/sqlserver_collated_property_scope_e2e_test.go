//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A selection keeps an extended property with the table it hangs off, and the
// declaration may spell that table in another case than the table block does.
// The tests below ask whether `ptah schema apply --schemas b` reads the
// property's table as the database collation does (stokaro/ptah#7071).

// tableFlag lists the extended property flag of each table, as table=value,
// in binary order.
const tableFlag = `SELECT t.name + '=' + CAST(p.value AS nvarchar(40))
	FROM sys.extended_properties p
	JOIN sys.tables t ON t.object_id = p.major_id AND p.minor_id = 0
	WHERE p.name = 'flag'
	ORDER BY t.name COLLATE Latin1_General_BIN`

// inspectedWithPropertyOn inspects schema b of database and writes it to a
// file, with the property's table spelled table and its value set to value.
func inspectedWithPropertyOn(c *qt.C, database, table, value string) string {
	c.Helper()
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "inspect", "--db-url", database, "--schemas", "b", "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, `table = "t"`)
	c.Assert(inspected.Stdout, qt.Contains, `value = "on"`)
	respelled := strings.NewReplacer(`table = "t"`, `table = "`+table+`"`, `value = "on"`, `value = "`+value+`"`).Replace(inspected.Stdout)
	schema := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(respelled), 0o600), qt.IsNil)
	return schema
}

// TestSQLServerCaseInsensitivePropertyTableKeptByScopeE2E applies, under
// --schemas b, a declaration whose extended property names the table [T]
// to a case-insensitive database holding the property on [b].[t]. The
// collation reads [T] as [t], so the scope keeps the declared property with
// the table: the same value plans nothing, and a changed value updates the
// property the database holds. Matched as written, the declared property is
// left out and the plan drops the held one.
func TestSQLServerCaseInsensitivePropertyTableKeptByScopeE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, "Latin1_General_CI_AS")
	declaredSQLServerExec(c, db, "CREATE SCHEMA [b]", "CREATE TABLE [b].[t] (id INT)",
		"EXEC sp_addextendedproperty 'flag', 'on', 'SCHEMA', 'b', 'TABLE', 't'")
	same := inspectedWithPropertyOn(c, database, "T", "on")
	changed := inspectedWithPropertyOn(c, database, "T", "off")

	synced := collatedApply(c, database, "b", same, "--dry-run")
	collatedApply(c, database, "b", changed, "--auto-approve")
	again := collatedApply(c, database, "b", changed, "--dry-run")

	c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(sqlServerSpacedRows(c, db, tableFlag), qt.DeepEquals, []string{"t=off"})
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// TestSQLServerCaseSensitivePropertyTableStaysInScopeE2E applies the same
// declaration to a case-sensitive database. There [T] is another table, which
// neither side holds, so the plan adds the declared property on [T] and drops
// the one on [t], as a run without a selection does, and the server refuses
// the property on a table that does not exist (Msg 15135). The plan says what
// the declaration asks for rather than dropping the held property alone, and
// the refusal leaves the held property in place.
func TestSQLServerCaseSensitivePropertyTableStaysInScopeE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, "Latin1_General_CS_AS")
	declaredSQLServerExec(c, db, "CREATE SCHEMA [b]", "CREATE TABLE [b].[t] (id INT)",
		"EXEC sp_addextendedproperty 'flag', 'on', 'SCHEMA', 'b', 'TABLE', 't'")
	schema := inspectedWithPropertyOn(c, database, "T", "on")

	planned := collatedApply(c, database, "b", schema, "--dry-run")
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "apply", "--db-url", database, "--schemas", "b", "--schema-file", schema, "--auto-approve")

	c.Assert(planned.Stdout, qt.Contains, "EXEC sp_addextendedproperty @name = N'flag', @value = N'on', @level0type = N'SCHEMA', "+
		"@level0name = N'b', @level1type = N'TABLE', @level1name = N'T';")
	c.Assert(planned.Stdout, qt.Contains, "EXEC sp_dropextendedproperty @name = N'flag', @level0type = N'SCHEMA', "+
		"@level0name = N'b', @level1type = N'TABLE', @level1name = N't';")
	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "(15135)")
	c.Assert(sqlServerSpacedRows(c, db, tableFlag), qt.DeepEquals, []string{"t=on"})
}
