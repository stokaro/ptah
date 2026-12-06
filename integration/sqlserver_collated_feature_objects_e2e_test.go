//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// Under a case-sensitive collation [B] and [b] are two schemas on SQL Server,
// and under a case-insensitive one they are one. The tests below hold
// synonyms and extended properties whose names differ only in case and ask
// whether `ptah schema inspect` and `ptah schema apply` pair them as the
// database collation does (stokaro/ptah#6633). Each database is created with
// its collation, so the server's own collation does not decide the outcome.

// collatedSQLServerDatabase creates a scratch database with collation and
// returns its URL and a connection to it.
func collatedSQLServerDatabase(c *qt.C, collation string) (string, *sql.DB) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.SQLServer)
	admin := connectDevDialect(c, adminURL)
	name := devDialectScratchName()
	_, err := admin.ExecContext(c.Context(), "CREATE DATABASE "+name+" COLLATE "+collation)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(),
			fmt.Sprintf("ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", name))
		c.Check(dropErr, qt.IsNil)
	})
	target := replaceSQLServerDatabase(c, adminURL, name)
	db, err := sql.Open("sqlserver", target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Assert(db.Close(), qt.IsNil) })
	return target, db
}

// collatedApply runs `ptah schema apply` over schemas with the schema file and
// asserts it exits 0.
func collatedApply(c *qt.C, database, schemas, schema string, extra ...string) clirun.Result {
	c.Helper()
	args := append([]string{"schema", "apply", "--db-url", database, "--schemas", schemas, "--schema-file", schema}, extra...)
	result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
	return result
}

// caseSensitivePropertiesAndSynonyms lists the extended property flag of each
// table t and the synonyms, as [schema] value, in binary order so the order
// does not depend on the collation.
const caseSensitivePropertiesAndSynonyms = `SELECT v FROM (
	SELECT '[' + s.name + '] flag=' + CAST(p.value AS nvarchar(40))
	FROM sys.extended_properties p
	JOIN sys.tables t ON t.object_id = p.major_id AND p.minor_id = 0
	JOIN sys.schemas s ON s.schema_id = t.schema_id
	WHERE p.name = 'flag'
	UNION ALL
	SELECT '[' + s.name + '] syn=' + y.base_object_name
	FROM sys.synonyms y JOIN sys.schemas s ON s.schema_id = y.schema_id
) AS r(v) ORDER BY v COLLATE Latin1_General_BIN`

// TestSQLServerCaseSensitiveSchemaPropertiesAndSynonymsE2E inspects a
// case-sensitive database holding an extended property and a synonym of one
// name in [B] and in [b], and applies the description back: nothing is
// planned, because each object pairs with its own. A changed description of
// the [b] objects then changes those alone. Keyed without case, the two of
// each kind were one identity, and the read refused the database as a
// duplicate feature identity.
func TestSQLServerCaseSensitiveSchemaPropertiesAndSynonymsE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, "Latin1_General_CS_AS")
	declaredSQLServerExec(c, db,
		"CREATE SCHEMA [B]", "CREATE SCHEMA [b]",
		"CREATE TABLE [B].[t] (id INT)", "CREATE TABLE [b].[t] (id INT)",
		"EXEC sp_addextendedproperty 'flag', 'upper', 'SCHEMA', 'B', 'TABLE', 't'",
		"EXEC sp_addextendedproperty 'flag', 'lower', 'SCHEMA', 'b', 'TABLE', 't'",
		"CREATE SYNONYM [B].[syn] FOR [dbo].[x]", "CREATE SYNONYM [b].[syn] FOR [dbo].[y]")
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "inspect", "--db-url", database, "--schemas", "B,b", "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
	dir := c.TempDir()
	same := filepath.Join(dir, "same.hcl")
	c.Assert(os.WriteFile(same, []byte(inspected.Stdout), 0o600), qt.IsNil)
	changed := filepath.Join(dir, "changed.hcl")
	c.Assert(os.WriteFile(changed, []byte(strings.NewReplacer(`value = "lower"`, `value = "changed"`,
		`target = "dbo.y"`, `target = "dbo.z"`).Replace(inspected.Stdout)), 0o600), qt.IsNil)

	synced := collatedApply(c, database, "B,b", same, "--dry-run")

	c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.")

	collatedApply(c, database, "B,b", changed, "--auto-approve")

	c.Assert(sqlServerSpacedRows(c, db, caseSensitivePropertiesAndSynonyms), qt.DeepEquals, []string{
		"[B] flag=upper", "[B] syn=[dbo].[x]", "[b] flag=changed", "[b] syn=[dbo].[z]",
	})

	again := collatedApply(c, database, "B,b", changed, "--dry-run")

	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// TestSQLServerCaseInsensitiveFeatureObjectsPairAcrossSpellingsE2E applies,
// to a case-insensitive database holding the synonym [b].[syn] and the
// extended property flag on [b].[t], a description that spells the synonym
// SYN and the property FLAG. The server reads each pair of spellings as one
// name, so nothing is planned. Keyed by spelling, the plan drops the held
// synonym and property and creates the declared ones.
func TestSQLServerCaseInsensitiveFeatureObjectsPairAcrossSpellingsE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, "Latin1_General_CI_AS")
	declaredSQLServerExec(c, db,
		"CREATE SCHEMA [b]", "CREATE TABLE [b].[t] (id INT)",
		"EXEC sp_addextendedproperty 'flag', 'on', 'SCHEMA', 'b', 'TABLE', 't'",
		"CREATE SYNONYM [b].[syn] FOR [dbo].[y]")
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "inspect", "--db-url", database, "--schemas", "b", "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
	respelled := strings.NewReplacer(`synonym "syn"`, `synonym "SYN"`, `extended_property "flag"`, `extended_property "FLAG"`).
		Replace(inspected.Stdout)
	c.Assert(respelled, qt.Contains, `synonym "SYN"`)
	c.Assert(respelled, qt.Contains, `extended_property "FLAG"`)
	schema := filepath.Join(c.TempDir(), "respelled.hcl")
	c.Assert(os.WriteFile(schema, []byte(respelled), 0o600), qt.IsNil)

	synced := collatedApply(c, database, "b", schema, "--dry-run")

	c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
