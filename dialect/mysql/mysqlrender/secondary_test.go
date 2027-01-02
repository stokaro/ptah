package mysqlrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/dialect/mysql/mysqlsecondary"
)

func TestSecondaryClauses_HappyPath(t *testing.T) {
	c := qt.New(t)
	table := must.Must(mysqlsecondary.WithDesiredEngine(schemaext.Facets{}, "RAPID"))
	column := must.Must(mysqlsecondary.WithDesiredColumn(schemaext.Facets{}, true))

	engine, err := mysqlrender.SecondaryEngineOption(table, capability.MySQL8016())
	c.Assert(err, qt.IsNil)
	c.Assert(engine, qt.Equals, "RAPID")
	clause, err := mysqlrender.NotSecondaryClause(column, capability.MySQL8016())
	c.Assert(err, qt.IsNil)
	c.Assert(clause, qt.Equals, "NOT SECONDARY")
}

// A server without the clauses still takes a table that states it names no
// engine and a column that states it belongs to one: both write nothing.
func TestSecondaryClauses_WriteNothing(t *testing.T) {
	c := qt.New(t)
	table := must.Must(mysqlsecondary.WithDesiredEngine(schemaext.Facets{}, ""))
	column := must.Must(mysqlsecondary.WithDesiredColumn(schemaext.Facets{}, false))

	engine, err := mysqlrender.SecondaryEngineOption(table, capability.MySQL8013())
	c.Assert(err, qt.IsNil)
	c.Assert(engine, qt.Equals, "")
	clause, err := mysqlrender.NotSecondaryClause(column, capability.MySQL8013())
	c.Assert(err, qt.IsNil)
	c.Assert(clause, qt.Equals, "")
}

func TestSecondaryClauses_FailurePath(t *testing.T) {
	c := qt.New(t)
	table := must.Must(mysqlsecondary.WithDesiredEngine(schemaext.Facets{}, "RAPID"))
	column := must.Must(mysqlsecondary.WithDesiredColumn(schemaext.Facets{}, true))

	_, err := mysqlrender.SecondaryEngineOption(table, capability.MySQL8013())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*SECONDARY_ENGINE needs MySQL 8\.0\.16 or later, and the target lacks capability secondary_engine`)
	_, err = mysqlrender.NotSecondaryClause(column, capability.MySQL8013())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*NOT SECONDARY needs MySQL 8\.0\.16 or later, and the target lacks capability secondary_engine`)
}

func TestSetSecondaryEngine_Renders(t *testing.T) {
	for _, test := range []struct{ name, engine, want string }{
		{"an engine", "RAPID", "ALTER TABLE `shop`.`orders` SECONDARY_ENGINE = RAPID;"},
		{"no engine", "", "ALTER TABLE `shop`.`orders` SECONDARY_ENGINE = NULL;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := must.Must(mysqlrender.Registry())
			context := renderer.ExtensionContext{Target: "mysql", Capabilities: capability.MySQL84(), Parent: &ast.AlterTableNode{Name: "shop.orders"}}

			statements, err := registry.Render(context, ast.AlterExtension, &mysqlsecondary.SetEngine{Engine: test.engine})

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{test.want})
		})
	}
}

func TestSetSecondaryEngine_RefusesMariaDB(t *testing.T) {
	c := qt.New(t)
	registry := must.Must(mysqlrender.Registry())
	context := renderer.ExtensionContext{Target: "mariadb", Capabilities: capability.MariaDB1011(), Parent: &ast.AlterTableNode{Name: "orders"}}

	_, err := registry.Render(context, ast.AlterExtension, &mysqlsecondary.SetEngine{Engine: "RAPID"})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}
