package schemascope_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemascope"
)

func TestDeclaredSchemaNamesFromQualifiedObjects(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Views:             []schemamodel.View{{Name: "reporting.v"}, {Name: `"literal.dot"`}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: `"view.space".mv`}},
		Functions:         []schemamodel.Function{{Name: "api.f"}, {Name: "reporting.g"}},
	}
	names, err := schemascope.DeclaredSchemaNames(desired)
	c.Assert(err, qt.IsNil)
	c.Assert(names, qt.DeepEquals, []string{"api", "reporting", "view.space"})
}
