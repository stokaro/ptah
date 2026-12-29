package mssql

// White-box testing required: SQL Server catalog normalization and aggregation
// are package-local correctness primitives with no direct exported API.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
)

func TestReaderOutputSchema_DefaultSchemaUnscoped(t *testing.T) {
	c := qt.New(t)
	reader := NewSQLServerReader(nil, "")

	c.Assert(reader.outputSchema("dbo"), qt.Equals, "")
	c.Assert(reader.outputSchema("audit"), qt.Equals, "audit")
}

func TestReaderOutputSchema_CustomDefaultSchemaUnscoped(t *testing.T) {
	c := qt.New(t)
	reader := NewSQLServerReader(nil, "audit")

	c.Assert(reader.outputSchema("audit"), qt.Equals, "audit")
}

func TestReaderOutputSchema_PreservesScopedSchema(t *testing.T) {
	c := qt.New(t)
	reader := NewSQLServerReader(nil, "")
	reader.SetSchemas([]string{"dbo"})

	c.Assert(reader.outputSchema("dbo"), qt.Equals, "dbo")
}

func TestNormalizeDefault(t *testing.T) {
	for _, tt := range []struct {
		name     string
		input    string
		expected string
	}{
		{name: "numeric", input: "((0))", expected: "0"},
		{name: "string", input: "('pending')", expected: "'pending'"},
		{name: "unicode string", input: "(N'pending')", expected: "'pending'"},
		{name: "escaped unicode string", input: "(N'can''t')", expected: "'can''t'"},
		{name: "Unicode expression", input: "(N'a'+N'b')", expected: "N'a'+N'b'"},
		{name: "function", input: "(getdate())", expected: "getdate()"},
		{name: "nested function", input: "((sysdatetime()))", expected: "sysdatetime()"},
		{name: "not whole expression", input: "(1) + (2)", expected: "(1) + (2)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(normalizeDefault(tt.input), qt.Equals, tt.expected)
		})
	}
}

func TestReconcileColumnFlags_PreservesStructuralTableIdentity(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "tenant.data", Columns: []catalog.Column{{Name: "id"}}},
			{Schema: "tenant", Name: "data", Columns: []catalog.Column{{Name: "id"}}},
		},
		Constraints: []catalog.Constraint{
			{TableName: "tenant.data", Type: "PRIMARY KEY", ColumnNames: []string{"id"}},
			{Schema: "tenant", TableName: "data", Type: "UNIQUE", ColumnNames: []string{"id"}},
		},
	}

	reconcileColumnFlags(schema)

	c.Assert(schema.Tables[0].Columns[0].IsPrimaryKey, qt.IsTrue)
	c.Assert(schema.Tables[0].Columns[0].IsUnique, qt.IsFalse)
	c.Assert(schema.Tables[1].Columns[0].IsPrimaryKey, qt.IsFalse)
	c.Assert(schema.Tables[1].Columns[0].IsUnique, qt.IsTrue)
}

// TestReconcileColumnFlags_AKeyOverSeveralColumns reads a UNIQUE over two columns as
// making neither unique on its own, and one over a column alone as making that column
// unique. Read otherwise, a plan beside the key holds a column change nothing declared.
func TestReconcileColumnFlags_AKeyOverSeveralColumns(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Schema: "dbo", Columns: []catalog.Column{{Name: "v"}, {Name: "w"}, {Name: "x"}}}},
		Constraints: []catalog.Constraint{
			{Name: "pair", TableName: "t", Schema: "dbo", Type: "UNIQUE", ColumnNames: []string{"v", "w"}},
			{Name: "lone", TableName: "t", Schema: "dbo", Type: "UNIQUE", ColumnNames: []string{"x"}},
		},
	}

	reconcileColumnFlags(schema)

	columns := schema.Tables[0].Columns
	c.Assert(columns[0].IsUnique, qt.IsFalse)
	c.Assert(columns[1].IsUnique, qt.IsFalse)
	c.Assert(columns[2].IsUnique, qt.IsTrue)
}
