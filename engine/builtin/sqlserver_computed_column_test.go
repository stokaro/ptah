package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// TestSQLServerRenderer_WritesTheKindOfAComputedColumn_HappyPath renders a
// computed column of each kind SQL Server builds. STORED and PERSISTED are
// stored, and so is a column that names no kind, SQL Server's default; VIRTUAL
// is computed on read. Without PERSISTED a column declared STORED is computed
// on read, and the server reports it as is_persisted = 0.
func TestSQLServerRenderer_WritesTheKindOfAComputedColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		kind string
		want string
	}{
		{name: "no kind", kind: "", want: "  [g] AS (n + 1) PERSISTED\n"},
		{name: "stored", kind: "STORED", want: "  [g] AS (n + 1) PERSISTED\n"},
		{name: "stored in lower case", kind: "stored", want: "  [g] AS (n + 1) PERSISTED\n"},
		{name: "persisted", kind: "PERSISTED", want: "  [g] AS (n + 1) PERSISTED\n"},
		{name: "virtual", kind: "VIRTUAL", want: "  [g] AS (n + 1)\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r, err := builtin.NewRenderer("sqlserver")
			c.Assert(err, qt.IsNil)

			sql, err := r.Render(generatedReadings(test.kind))

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
		})
	}
}

// TestSQLServerRenderer_WritesTheKindOfAComputedColumn_FailurePath refuses a
// kind SQL Server has no clause for. Written either way, the column would be
// another column than the one declared.
func TestSQLServerRenderer_WritesTheKindOfAComputedColumn_FailurePath(t *testing.T) {
	c := qt.New(t)
	r, err := builtin.NewRenderer("sqlserver")
	c.Assert(err, qt.IsNil)

	sql, err := r.Render(generatedReadings("MATERIALIZED"))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*column g is generated as MATERIALIZED: SQL Server takes STORED or PERSISTED, `+
		`which it stores, and VIRTUAL, which it computes on read.*`)
	c.Assert(sql, qt.Equals, "")
}

// computed is the column g, computed from n and generated as kind. A CHECK set
// on it is named ck.
func computed(kind string) *ast.ColumnNode {
	column := ast.NewColumn("g", "INT").SetGenerated("n * 2", kind)
	column.CheckName = "ck"
	return column
}

// TestSQLServerRenderer_WritesTheConstraintsOfAComputedColumn_HappyPath renders
// a computed column with each constraint SQL Server takes on one, under the names
// an ordinary column gives them, in CREATE TABLE and in ALTER TABLE ADD. Left
// out, the table accepts rows the schema forbids.
func TestSQLServerRenderer_WritesTheConstraintsOfAComputedColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		column *ast.ColumnNode
		want   string
	}{
		{name: "a primary key", column: computed("STORED").SetPrimary(), want: "[g] AS (n * 2) PERSISTED CONSTRAINT [t_pkey] PRIMARY KEY"},
		{name: "UNIQUE", column: computed("STORED").SetUnique(), want: "[g] AS (n * 2) PERSISTED UNIQUE"},
		{name: "UNIQUE on one computed on read", column: computed("VIRTUAL").SetUnique(), want: "[g] AS (n * 2) UNIQUE"},
		{name: "a CHECK", column: computed("STORED").SetCheck("g > 0"), want: "[g] AS (n * 2) PERSISTED CONSTRAINT [ck] CHECK (g > 0)"},
		{name: "both", column: computed("").SetUnique().SetCheck("g > 0"), want: "[g] AS (n * 2) PERSISTED UNIQUE CONSTRAINT [ck] CHECK (g > 0)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			created, err := builtin.RenderSQL(platform.SQLServer, ast.NewCreateTable("t").AddColumn(ast.NewColumn("n", "INT")).AddColumn(test.column))
			c.Assert(err, qt.IsNil)
			added, err := builtin.RenderSQL(platform.SQLServer, &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: test.column}}})
			c.Assert(err, qt.IsNil)

			c.Assert(created, qt.Contains, "  "+test.want+"\n")
			c.Assert(added, qt.Contains, "ADD "+test.want+";")
		})
	}
}

// TestSQLServerRenderer_WritesTheConstraintsOfAComputedColumn_FailurePath refuses
// a constraint the server takes on a PERSISTED column alone.
func TestSQLServerRenderer_WritesTheConstraintsOfAComputedColumn_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		column *ast.ColumnNode
		want   string
	}{
		{name: "a primary key", column: computed("VIRTUAL").SetPrimary(), want: "a primary key"},
		{name: "a CHECK", column: computed("VIRTUAL").SetCheck("g > 0"), want: "a CHECK"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL(platform.SQLServer, ast.NewCreateTable("t").AddColumn(ast.NewColumn("n", "INT")).AddColumn(test.column))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*computed column "g" declares `+test.want+`, which SQL Server takes on a PERSISTED computed column alone; declare the column STORED.*`)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
