package sqlserverexec_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// commentCall is a comment call that passes the resolved schema.
const commentCall = "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'it''s', " +
	"@level0type = N'SCHEMA', @level0name = @ptah_schema, @level1type = N'TABLE', @level1name = N'u';"

// TestResolvedSchemaCall_HappyPath pins the batch a comment on a table
// written without a schema renders as, and that the batch reads back into the
// table and the call, a quote in the name or the call included.
func TestResolvedSchemaCall_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		call sqlserverexec.ResolvedSchemaCall
		want string
	}{
		{
			name: "a plain name",
			call: sqlserverexec.ResolvedSchemaCall{Table: "u", Call: commentCall},
			want: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[u]'')); " +
				"EXEC sp_addextendedproperty @name = N''MS_Description'', @value = N''it''''s'', " +
				"@level0type = N''SCHEMA'', @level0name = @ptah_schema, @level1type = N''TABLE'', @level1name = N''u'';';",
		},
		{
			name: "a name with a quote and a bracket",
			call: sqlserverexec.ResolvedSchemaCall{Table: "it's]u", Call: commentCall},
			want: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[it''''s]]u]'')); " +
				"EXEC sp_addextendedproperty @name = N''MS_Description'', @value = N''it''''s'', " +
				"@level0type = N''SCHEMA'', @level0name = @ptah_schema, @level1type = N''TABLE'', @level1name = N''u'';';",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := test.call.Statement()
			read, ok := sqlserverexec.ReadResolvedSchemaCall(got)

			c.Assert(got, qt.Equals, test.want)
			c.Assert(ok, qt.IsTrue)
			c.Assert(read, qt.Equals, test.call)
		})
	}
}

// TestReadResolvedSchemaCall_FailurePath pins the statements that are not
// the batch: another procedure than sp_executesql, a declaration of another
// variable or from another function, a name of two parts, a name out of
// brackets, and a parameter list after the batch.
func TestReadResolvedSchemaCall_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		stmt string
	}{
		{name: "another procedure", stmt: "EXEC sp_execute N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[u]'')); EXEC p;';"},
		{name: "another variable", stmt: "EXEC sp_executesql N'DECLARE @s sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[u]'')); EXEC p;';"},
		{name: "another function", stmt: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = dbo.f(OBJECT_ID(N''[u]'')); EXEC p;';"},
		{name: "two parts", stmt: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[app].[u]'')); EXEC p;';"},
		{name: "a name out of brackets", stmt: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''u'')); EXEC p;';"},
		{
			name: "a parameter list after the batch",
			stmt: "EXEC sp_executesql N'DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N''[u]'')); EXEC p @x;', N'@x int', @x = 1;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadResolvedSchemaCall(test.stmt)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, sqlserverexec.ResolvedSchemaCall{})
		})
	}
}

// TestReadSchemaDeclaration_HappyPath pins the declaration as a statement of
// the batch the server runs, with and without the separator after it.
func TestReadSchemaDeclaration_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		stmt string
	}{
		{name: "without the separator", stmt: "DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N'[u]'))"},
		{name: "with the separator", stmt: "DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N'[u]'));"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadSchemaDeclaration(test.stmt)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, "u")
		})
	}
}

// TestReadSchemaDeclaration_FailurePath pins declarations that read more than
// the catalog or another name: a call after the closing parentheses, another
// function, and a name of two parts.
func TestReadSchemaDeclaration_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		stmt string
	}{
		{name: "an expression after it", stmt: "DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N'[u]')) + dbo.f()"},
		{name: "another function", stmt: "DECLARE @ptah_schema sysname = dbo.f(OBJECT_ID(N'[u]'))"},
		{name: "two parts", stmt: "DECLARE @ptah_schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N'[app].[u]'))"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqlserverexec.ReadSchemaDeclaration(test.stmt)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
