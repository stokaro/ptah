package schemadiff_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestViewWithDotRemainsInOneDatabase(t *testing.T) {
	for _, test := range []struct{ dialect, name, want string }{
		{"mysql", "other.rep", "`other.rep`"}, {"sqlite", "main.vi", `"main.vi"`}, {"sqlite", `"vi"`, `"""vi"""`},
	} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime, err := builtin.New()
			c.Assert(err, qt.IsNil)
			current := &catalog.Database{Views: []catalog.View{{Name: test.name, Body: "SELECT 1 AS id"}}}
			diff, err := schemadiff.CompareWithDialect(t.Context(), &schemamodel.Database{}, current, test.dialect, runtime)
			c.Assert(err, qt.IsNil)
			plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(plan, " "), qt.Contains, test.want)
		})
	}
}

func TestViewWithDotCreatesOneName(t *testing.T) {
	c := qt.New(t)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	desired := readDeclaration(c, "CREATE VIEW `other.rep` AS SELECT 1 AS id;", "mysql")
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, "mysql", runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "mysql")
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(plan, " "), qt.Contains, "`other.rep`")
}
