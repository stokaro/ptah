//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaInspectReadsASQLServerSchemaBoundFunctionLiveE2E inspects a
// database that holds a schema-bound function, which every security policy
// needs. Inspect hands the function's options to the report batch, and with
// no report for them it refused the whole inspection with `no reporting for
// "desired"/"ptah.run/mssql/routine-options"` in HCL and SQL. The SQL format
// writes the option back, and HCL, which has no place for it, names the loss.
func TestSchemaInspectReadsASQLServerSchemaBoundFunctionLiveE2E(t *testing.T) {
	c := qt.New(t)
	url, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db,
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int)",
		"CREATE FUNCTION dbo.f(@n int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS ok WHERE @n > 0",
	)

	sqlOut, sqlErr := runPtahNativeWithError("schema", "inspect", "--db-url", url, "--format", "sql")
	hclOut, hclErr := runPtahNativeWithError("schema", "inspect", "--db-url", url, "--format", "hcl")

	c.Assert(sqlErr, qt.IsNil, qt.Commentf("%s", sqlOut))
	c.Assert(sqlOut, qt.Contains, "CREATE OR ALTER FUNCTION [dbo].[f](@n int)\nRETURNS table\nWITH SCHEMABINDING\nAS\n")
	c.Assert(hclErr, qt.IsNil, qt.Commentf("%s", hclOut))
	c.Assert(hclOut, qt.Contains, `function "f" {`)
	c.Assert(hclOut, qt.Contains, "feature facet ptah.run/mssql/routine-options is not represented in HCL")
}

// TestSchemaInspectReadsAPostgreSQLStrictFunctionLiveE2E inspects a database
// that holds a STRICT function, whose properties facet had no report either
// and refused the inspection the same way. Both formats write the property.
func TestSchemaInspectReadsAPostgreSQLStrictFunctionLiveE2E(t *testing.T) {
	c := qt.New(t)
	url, db := pgDumpTargetDatabase(c, c.Context(), "strict_function")
	_, err := db.ExecContext(c.Context(), "CREATE FUNCTION strict_echo(a int) RETURNS int LANGUAGE sql STRICT IMMUTABLE AS 'SELECT a'")
	c.Assert(err, qt.IsNil)

	sqlOut, sqlErr := runPtahNativeWithError("schema", "inspect", "--db-url", url, "--format", "sql")
	hclOut, hclErr := runPtahNativeWithError("schema", "inspect", "--db-url", url, "--format", "hcl")

	c.Assert(sqlErr, qt.IsNil, qt.Commentf("%s", sqlOut))
	c.Assert(sqlOut, qt.Contains, "LANGUAGE sql SECURITY INVOKER IMMUTABLE STRICT;")
	c.Assert(hclErr, qt.IsNil, qt.Commentf("%s", hclOut))
	c.Assert(hclOut, qt.Contains, "strict = true")
}
