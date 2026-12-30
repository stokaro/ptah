package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
)

func TestAddColumn_ReportsCreateTableOmissions(t *testing.T) {
	for _, test := range []struct {
		dialect, kind, notNull string
		auto                   bool
		count                  int
	}{
		{"postgres", "TEXT", "", true, 1},
		{"cockroachdb", "TEXT", "", true, 1},
		{"yugabytedb", "TEXT", "", true, 1},
		{"mysql", "INTEGER", "nn_n", false, 1},
		{"mariadb", "INTEGER", "nn_n", false, 1},
		{"sqlserver", "INTEGER", "nn_n", false, 1},
		{"sqlite", "INTEGER", "nn_n", false, 1},
		{"oracle", "INTEGER", "nn_n", false, 1},
		{"clickhouse", "INTEGER", "nn_n", false, 2},
	} {
		dialect := test.dialect
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("n", test.kind)
			column.AutoInc = test.auto
			column.Nullable = false
			column.NotNullConstraintName = test.notNull
			column.Unique = true
			create := ast.NewCreateTable("items")
			id := ast.NewColumn("id", "INTEGER")
			id.Primary = true
			id.Nullable = false
			create.Columns = []*ast.ColumnNode{id, column}
			alter := &ast.AlterTableNode{Name: "items", Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}}
			caps := capability.ForDialect(dialect)
			_, created, createErr := builtin.RenderSQLReportingOmissions(dialect, caps, create)
			_, added, addErr := builtin.RenderSQLReportingOmissions(dialect, caps, alter)
			c.Assert(createErr, qt.IsNil)
			c.Assert(addErr, qt.IsNil)
			c.Assert(created, qt.HasLen, test.count)
			c.Assert(added, qt.DeepEquals, created)
		})
	}
}

func TestStandaloneEnum_ReportsOmissionOnInlineTargets(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb", "sqlite", "sqlserver", "oracle"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			_, omitted, err := builtin.RenderSQLReportingOmissions(dialect, capability.ForDialect(dialect), ast.NewEnum("status", "open", "closed"))
			c.Assert(err, qt.IsNil)
			c.Assert(omitted, qt.HasLen, 1)
			c.Assert(omitted[0].Name, qt.Equals, "status")
			c.Assert(omitted[0].Kind, qt.Equals, "CREATE TYPE")
		})
	}
}
