package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

func TestRenderSQL_QuotesASingleQuoteDefault(t *testing.T) {
	tests := []struct{ dialect, want string }{
		{"postgres", "DEFAULT ''''"},
		{"mysql", "DEFAULT ''''"},
		{"mariadb", "DEFAULT ''''"},
		{"sqlite", "DEFAULT ''''"},
		{"sqlserver", "DEFAULT N''''"},
		{"oracle", "DEFAULT ''''"},
		{"clickhouse", "DEFAULT ''''"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("settings").
				AddColumn(ast.NewColumn("quote_character", "varchar(20)").SetDefault("'")).
				AddColumn(ast.NewColumn("id", "integer").SetNotNull()).
				AddConstraint(ast.NewPrimaryKeyConstraint("id"))
			sql, err := builtin.RenderSQL(test.dialect, table)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
		})
	}
}

func TestRenderSQL_MySQLDefaultsThatRequireExpressions(t *testing.T) {
	tests := []struct{ typ, value, want string }{
		{"TEXT", "none", "('none')"},
		{"BLOB", "abc", "('abc')"},
		{"JSON", "{}", "('{}')"},
		{"DATE", "CURRENT_DATE", "(CURRENT_DATE)"},
	}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("value", test.typ)
			column.Default = &ast.DefaultValue{Value: test.value}
			table := ast.NewCreateTable("settings").AddColumn(column)

			sql, err := builtin.RenderSQLWithCapabilities("mysql", capability.MySQL8013(), table)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "DEFAULT "+test.want)

			sql, err = builtin.RenderSQLWithCapabilities("mysql", capability.MySQLLegacy(), table)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestRenderSQL_MariaDBGeneratedColumnOmitsNullability(t *testing.T) {
	c := qt.New(t)
	required := ast.NewColumn("required", "int").SetGenerated("id * 2", "STORED").SetNotNull()
	optional := ast.NewColumn("optional", "int").SetGenerated("id * 3", "VIRTUAL")
	optional.ExplicitNull = true
	table := ast.NewCreateTable("settings").AddColumn(ast.NewColumn("id", "int")).AddColumn(required).AddColumn(optional)

	maria, err := builtin.RenderSQL("mariadb", table)
	c.Assert(err, qt.IsNil)
	c.Assert(maria, qt.Not(qt.Contains), "STORED NOT NULL")
	c.Assert(maria, qt.Not(qt.Contains), "VIRTUAL NULL")

	mysql, err := builtin.RenderSQL("mysql", table)
	c.Assert(err, qt.IsNil)
	c.Assert(mysql, qt.Contains, "STORED NOT NULL")
	c.Assert(mysql, qt.Contains, "VIRTUAL NULL")

	model := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Settings", Name: "settings"}},
		Fields: []schemamodel.Field{
			{StructName: "Settings", Name: "id", Type: "int"},
			{StructName: "Settings", Name: "required", Type: "int", GeneratedKind: "STORED", GeneratedExpression: "id * 2"},
		},
	}
	_, omissions, err := builtin.GetOrderedCreateStatementsReportingOmissions(model, "mariadb", capability.ForDialect("mariadb"))
	c.Assert(err, qt.IsNil)
	c.Assert(omissions, qt.HasLen, 1)
	c.Assert(omissions[0].Name, qt.Equals, "required")
	c.Assert(omissions[0].Property, qt.Equals, "nullability")
	c.Assert(omissions[0].Detail, qt.Equals, "NOT NULL")
}
