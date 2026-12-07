package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

// indexedViewSchema declares the table dbo.t, the view dbo.v WITH
// SCHEMABINDING, and two indexes on the view, the nonclustered one first and
// by the name that sorts first.
func indexedViewSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "dbo"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "a", Type: "INT", Nullable: false},
			{StructName: "T", Name: "b", Type: "INT", Nullable: false},
		},
		Views: []schemamodel.View{{Name: "dbo.v", Body: "SELECT a, b FROM dbo.t", Attributes: []string{"SCHEMABINDING"}}},
		Indexes: []schemamodel.Index{
			{Name: "a_nonclustered", TableName: "dbo.v", Fields: []string{"b"}},
			{Name: "z_clustered", TableName: "dbo.v", Fields: []string{"a"}, Unique: true, Type: "CLUSTERED"},
		},
	}
}

// TestGetOrderedCreateStatements_IndexedView renders a view's indexes after
// the view, its clustered index first whatever its name, and writes CLUSTERED
// before INDEX. Measured on SQL Server 2025 (17.0.5065.9): an index on a view
// before the view answers that the object does not exist, a nonclustered index
// on a view without a unique clustered one answers Msg 1940, and the server
// keeps a CLUSTERED index as one. No omission is reported for the type the
// output writes.
func TestGetOrderedCreateStatements_IndexedView(t *testing.T) {
	c := qt.New(t)

	statements, omissions, err := builtin.GetOrderedCreateStatementsReportingOmissions(
		indexedViewSchema(), platform.SQLServer, capability.ForDialect(platform.SQLServer))

	c.Assert(err, qt.IsNil)
	c.Assert(omissions, qt.HasLen, 0)
	c.Assert(statements, qt.HasLen, 4)
	c.Assert(statements[1], qt.Matches, `(?s)CREATE VIEW \[dbo\]\.\[v\] WITH SCHEMABINDING AS.*`)
	c.Assert(statements[2], qt.Matches, `(?s).*CREATE UNIQUE CLUSTERED INDEX \[z_clustered\] ON \[dbo\]\.\[v\] \(\[a\]\);\n?`)
	c.Assert(statements[3], qt.Matches, `(?s).*CREATE INDEX \[a_nonclustered\] ON \[dbo\]\.\[v\] \(\[b\]\);\n?`)
}
