package sqlserverexec_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// policyStatement is a security policy on a table written without a schema,
// split where the schema goes, with a quote in an argument.
var policyStatement = sqlserverexec.ResolvedSchemaStatement{Table: "t", Parts: []string{
	"CREATE SECURITY POLICY ", ".[p] ADD FILTER PREDICATE [dbo].[fn](N'it''s') ON ", ".[t];",
}}

// TestResolvedSchemaStatement_HappyPath pins the batch a statement that
// names a table written without a schema in two parts renders as, the
// statement it runs for a schema, and that the batch reads back into the
// table and the parts.
func TestResolvedSchemaStatement_HappyPath(t *testing.T) {
	c := qt.New(t)

	stmt := policyStatement.Statement()
	read, ok := sqlserverexec.ReadResolvedSchemaStatement(stmt)

	c.Assert(stmt, qt.Equals, "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[t]'')); "+
		"DECLARE @ptah_statement nvarchar(max) = CONCAT(CONVERT(nvarchar(max), N''''), N''CREATE SECURITY POLICY '', QUOTENAME(@ptah_schema), "+
		"N''.[p] ADD FILTER PREDICATE [dbo].[fn](N''''it''''''''s'''') ON '', QUOTENAME(@ptah_schema), N''.[t];''); "+
		"EXEC sp_executesql @ptah_statement;';")
	c.Assert(policyStatement.With("app"), qt.Equals,
		"CREATE SECURITY POLICY [app].[p] ADD FILTER PREDICATE [dbo].[fn](N'it''s') ON [app].[t];")
	c.Assert(ok, qt.IsTrue)
	c.Assert(read, qt.DeepEquals, policyStatement)
}

// TestReadResolvedSchemaStatement_FailurePath reads statements that are not
// the batch: a comment call in the same declaration, a statement with no
// place for the schema, one that runs a variable the batch did not build, and
// one that runs something after the statement.
func TestReadResolvedSchemaStatement_FailurePath(t *testing.T) {
	single := sqlserverexec.ResolvedSchemaCall{Table: "t", Call: "DECLARE @ptah_statement nvarchar(max) = CONCAT(CONVERT(nvarchar(max), N''), " +
		"N'DROP TABLE [t];'); EXEC sp_executesql @ptah_statement;"}.Statement()
	other := sqlserverexec.ResolvedSchemaCall{Table: "t", Call: "DECLARE @ptah_statement nvarchar(max) = CONCAT(CONVERT(nvarchar(max), N''), " +
		"N'DROP TABLE ', QUOTENAME(@ptah_schema), N'.[t];'); EXEC sp_executesql @other;"}.Statement()
	trailing := sqlserverexec.ResolvedSchemaCall{Table: "t", Call: "DECLARE @ptah_statement nvarchar(max) = CONCAT(CONVERT(nvarchar(max), N''), " +
		"N'DROP TABLE ', QUOTENAME(@ptah_schema), N'.[t];'); EXEC sp_executesql @ptah_statement; DROP TABLE [u];"}.Statement()
	tests := []struct {
		name string
		stmt string
	}{
		{name: "a comment call", stmt: sqlserverexec.ResolvedSchemaCall{Table: "u", Call: commentCall}.Statement()},
		{name: "no place for the schema", stmt: single},
		{name: "another variable", stmt: other},
		{name: "a statement after it", stmt: trailing},
		{name: "a plain statement", stmt: policyStatement.With("dbo")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read, ok := sqlserverexec.ReadResolvedSchemaStatement(test.stmt)
			c.Assert(ok, qt.IsFalse)
			c.Assert(read, qt.DeepEquals, sqlserverexec.ResolvedSchemaStatement{})
		})
	}
}
