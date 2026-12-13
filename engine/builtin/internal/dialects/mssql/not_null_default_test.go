package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mssql"
)

// TestMSSQL_NullableNotNullByDefault_HappyPath writes NULL on a nullable
// column whose type SQL Server builds NOT NULL unless it says NULL, measured
// on SQL Server 2025 for rowversion, a timestamp named for the server, and
// sysname. Without it a file's `v sysname NULL` was created NOT NULL, and the
// next plan changed the column back (stokaro/ptah#7460). Any other nullable
// column takes the session's nullability, as it did, and a NOT NULL one says
// so.
func TestMSSQL_NullableNotNullByDefault_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		column *ast.ColumnNode
		want   string
	}{
		{name: "rowversion", column: ast.NewColumn("v", "rowversion"), want: "  [v] rowversion NULL\n"},
		{name: "timestamp named for the server", column: verbatim(ast.NewColumn("v", "timestamp")), want: "  [v] timestamp NULL\n"},
		{name: "sysname", column: ast.NewColumn("v", "sysname"), want: "  [v] sysname NULL\n"},
		{name: "sysname NOT NULL", column: ast.NewColumn("v", "sysname").SetNotNull(), want: "  [v] sysname NOT NULL\n"},
		{name: "portable timestamp", column: ast.NewColumn("v", "timestamp"), want: "  [v] DATETIME2\n"},
		{name: "nvarchar", column: ast.NewColumn("v", "nvarchar(128)"), want: "  [v] nvarchar(128)\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			created, err := mssql.New().Render(&ast.CreateTableNode{Name: "dbo.t", Columns: []*ast.ColumnNode{test.column}})

			c.Assert(err, qt.IsNil)
			c.Assert(created, qt.Contains, test.want)
		})
	}
}
