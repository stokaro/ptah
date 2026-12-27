package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/parser"
)

const alterDropExpression = "ALTER TABLE t ALTER COLUMN g DROP EXPRESSION;"

func TestParse_DropsStoredExpressionOnPostgres13(t *testing.T) {
	c := qt.New(t)
	nodes, err := parser.NewParser(alterDropExpression, parser.WithDialect(platform.Postgres),
		parser.WithCapabilities(capability.Postgres13())).Parse()
	c.Assert(err, qt.IsNil)
	c.Check(nodes.Statements, qt.HasLen, 1)
}

func TestParse_RefusesToDropStoredExpressionOnPostgres12(t *testing.T) {
	c := qt.New(t)
	nodes, err := parser.NewParser(alterDropExpression, parser.WithDialect(platform.Postgres),
		parser.WithCapabilities(capability.Postgres12())).Parse()
	c.Assert(err, qt.IsNotNil)
	c.Check(err.Error(), qt.Contains, "DROP EXPRESSION requires PostgreSQL 13 or later")
	c.Check(nodes, qt.IsNil)
}
