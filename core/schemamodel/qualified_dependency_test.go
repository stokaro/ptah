package schemamodel_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

func TestQualifiedDeclaredDependencies(t *testing.T) {
	c := qt.New(t)
	db := schemamodel.Database{Tables: []schemamodel.Table{
		{Schema: "app", Name: "users", DependsOn: []string{"archive.users", "app.users"}},
		{Schema: "archive", Name: "users"},
		{Schema: "app", Name: "log", DependsOn: []string{"app.users"}},
	}}
	schemamodel.BuildDependencyGraph(&db)
	c.Assert(db.Dependencies["app.users"], qt.DeepEquals, []string{"archive.users"})
	c.Assert(db.Dependencies["app.log"], qt.DeepEquals, []string{"app.users"})
}
