//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// Under an accent-insensitive collation SQL Server has `Café` and `Cafe` as one
// table. The comparison asks the server and pairs the two spellings, and the
// change that follows has to work on that one table.

// accentInsensitive ignores letter case and accents.
const accentInsensitive = "Latin1_General_CI_AI"

// TestSQLServerPropertyOnATableSpelledWithoutItsAccent_HappyPathE2E changes the
// value of an extended property on `Café` from a schema that spells the table
// `Cafe`. The held property is updated in place.
func TestSQLServerPropertyOnATableSpelledWithoutItsAccent_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, accentInsensitive)
	declaredSQLServerExec(c, db, "CREATE TABLE [dbo].[Café] (id INT)",
		"EXEC sp_addextendedproperty N'owner', N'a', N'SCHEMA', N'dbo', N'TABLE', N'Café'")
	schema := sqlServerSchemaFile(c, "CREATE TABLE dbo.Cafe (id INT);\n"+
		"EXEC sp_addextendedproperty @name = N'owner', @value = N'b', @level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N'Cafe';\n")

	applied := collatedApply(c, database, "dbo", schema, "--auto-approve")
	again := collatedApply(c, database, "dbo", schema, "--dry-run")

	c.Assert(applied.Stdout, qt.Contains, "EXEC sp_updateextendedproperty @name = N'owner', @value = N'b'")
	c.Assert(sqlServerColumnTexts(c, database, `SELECT CONCAT(OBJECT_NAME(major_id), '.', name, '=', CAST(value AS nvarchar(20)))
		FROM sys.extended_properties ORDER BY 1`), qt.DeepEquals, []string{"Café.owner=b"})
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// policyOnCafe declares the table Cafe and a policy that filters it by column.
func policyOnCafe(column string) string {
	return `package t

//ptah:schema:table name="Cafe" schema="dbo"
//ptah:schema:rls:policy name="rls.p" table="Cafe" using="rls.fn(` + column + `)" dialects="sqlserver"
type Cafe struct {
	//ptah:schema:field name="n" type="INT"
	N int
	//ptah:schema:field name="m" type="INT"
	M int
}
`
}

// TestSQLServerPolicyOnATableSpelledWithoutItsAccent_HappyPathE2E changes the
// argument of a filter on `Café` from a schema that spells the table `Cafe`.
// The held predicate is dropped and the declared one added, each in a statement
// of its own: SQL Server refuses both in one with Msg 33262, since they are one
// slot of the policy.
func TestSQLServerPolicyOnATableSpelledWithoutItsAccent_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	database, db := collatedSQLServerDatabase(c, accentInsensitive)
	declaredSQLServerExec(c, db, "CREATE TABLE [dbo].[Café] (n INT, m INT)", "CREATE SCHEMA rls",
		"CREATE FUNCTION rls.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0",
		"CREATE SECURITY POLICY rls.p ADD FILTER PREDICATE rls.fn(n) ON dbo.[Café] WITH (STATE = ON)")
	args := append([]string{"schema", "apply", "--db-url", database, "--schemas", "dbo,rls", "--exclude", "rls.*[type=function]", "--auto-approve"},
		sqlServerSources(c, "", policyOnCafe("m"))...)

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerPolicyBindings(c, database), qt.DeepEquals, []string{"rls.p -> dbo.Café ([rls].[fn]([m]))"})
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
}

// TestSQLServerPolicyMovedToAnotherTable_HappyPathE2E moves a filter from
// invoices to orders in a plan that also adds a filegroup. SQL Server refuses to
// add a filegroup in a transaction, so the plan runs with --tx-mode none, which
// it takes while the move is one statement.
func TestSQLServerPolicyMovedToAnotherTable_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.orders (n INT)", "CREATE TABLE dbo.invoices (n INT)", "EXEC('CREATE SCHEMA rls')",
		"EXEC('CREATE FUNCTION rls.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0')",
		"EXEC('CREATE SECURITY POLICY rls.p ADD FILTER PREDICATE rls.fn(n) ON dbo.invoices WITH (STATE = ON)')")
	args := append([]string{"schema", "apply", "--db-url", database, "--schemas", "dbo,rls", "--exclude", "rls.*[type=function]", "--auto-approve", "--tx-mode", "none"},
		sqlServerSources(c, "", `package t

//ptah:schema:filegroup name="fg_hot" files="fg_hot_1"
type HotFilegroup struct{}

//ptah:schema:table name="orders" schema="dbo"
//ptah:schema:rls:policy name="rls.p" table="orders" using="rls.fn(n)" dialects="sqlserver"
type Order struct {
	//ptah:schema:field name="n" type="INT"
	N int
}

//ptah:schema:table name="invoices" schema="dbo"
type Invoice struct {
	//ptah:schema:field name="n" type="INT"
	N int
}
`)...)

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerPolicyBindings(c, database), qt.DeepEquals, []string{"rls.p -> dbo.orders ([rls].[fn]([n]))"})
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
}

// TestSQLServerPolicyChangeBesideAnUnchangedPredicate_HappyPathE2E adds a block
// predicate to a policy whose filter casts its argument, and changes nothing
// else. SQL Server stores the cast as CONVERT([int],[n])+(0), so only the server
// can tell that the filter stays. Asked, it does, and the change is rated by
// what it does: it narrows access, and nothing about it is unknown.
func TestSQLServerPolicyChangeBesideAnUnchangedPredicate_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.orders (n INT)", "EXEC('CREATE SCHEMA rls')",
		"EXEC('CREATE FUNCTION rls.fn(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0')",
		"EXEC('CREATE SECURITY POLICY rls.p ADD FILTER PREDICATE rls.fn(CAST(n AS int) + 0) ON dbo.orders WITH (STATE = ON)')")
	source := sqlServerSources(c, "", `package t

//ptah:schema:table name="orders" schema="dbo"
//ptah:schema:rls:policy name="rls.p" table="orders" using="rls.fn(CAST(n AS int) + 0)" with_check="rls.fn(n)" dialects="sqlserver"
type Order struct {
	//ptah:schema:field name="n" type="INT"
	N int
}
`)
	flags := append([]string{"--db-url", database, "--schemas", "dbo,rls", "--exclude", "rls.*[type=function]"}, source...)

	plan := runPtahIn(c, append([]string{"migrations", "plan"}, flags...)...)
	applied := runPtahIn(c, append([]string{"schema", "apply", "--auto-approve"}, flags...)...)
	again := runPtahIn(c, append([]string{"schema", "apply", "--dry-run"}, flags...)...)

	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "access narrows: a BLOCK predicate on [dbo].[orders] is added")
	c.Assert(plan.Stdout, qt.Not(qt.Contains), "unknown")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerPolicyBindings(c, database), qt.DeepEquals, []string{
		"rls.p -> dbo.orders ([rls].[fn]([n]))", "rls.p -> dbo.orders ([rls].[fn](CONVERT([int],[n])+(0)))",
	})
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
}
