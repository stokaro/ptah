package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
)

// A grant on an aggregate rides the aggregate on both sides, as one on a
// function rides the function: one kept on one side alone plans a GRANT or a
// REVOKE on every run. An overload of the name and a function keep theirs.
func TestScope_AGrantRidesItsAggregate(t *testing.T) {
	definition := pgaggregate.Definition{Arguments: "integer", StateFunc: "add", StateType: "integer"}
	declared := &schemamodel.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgaggregate.DesiredObject("", "total", &pgaggregate.Desired{Definition: definition})))),
		Functions:      []schemamodel.Function{{Name: "add", Parameters: "integer, integer"}},
	}
	read := &catalog.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgaggregate.ObservedObject("public", "total", &pgaggregate.Observed{Definition: definition})))),
		Functions:      []catalog.Function{{Name: "add", Parameters: "integer, integer"}},
	}
	for _, target := range [][2]string{{"total", "int4"}, {"total", "text"}, {"add", "integer, integer"}} {
		declared.Grants = append(declared.Grants, schemamodel.Grant{Role: "r", Privileges: []string{"EXECUTE"}, OnRoutine: target[0], RoutineArguments: target[1]})
		read.Grants = append(read.Grants, catalog.Grant{Role: "r", Privilege: "EXECUTE", ObjectType: "FUNCTION", ObjectName: target[0], Arguments: target[1]})
	}
	for _, test := range []struct {
		name             string
		include, exclude []string
		want             []string
	}{
		{name: "the aggregate left out", exclude: []string{"*[type=aggregate]"}, want: []string{"total(text)", "add(integer, integer)"}},
		{name: "another one left out", exclude: []string{"other[type=aggregate]"}, want: []string{"total(int4)", "total(text)", "add(integer, integer)"}},
		{name: "the aggregate alone", include: []string{"*[type=aggregate]"}, want: []string{"total(int4)"}},
		{name: "the function alone", include: []string{"*[type=function]"}, want: []string{"add(integer, integer)"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Include: test.include, Exclude: test.exclude, DefaultSchema: "public", Dialect: "postgres", Selections: builtintest.Runtime().Selections()}

			keptDeclared, err := atlasfilter.ScopeGenerated(declared, scope)
			c.Assert(err, qt.IsNil)
			keptRead, err := atlasfilter.ScopeDatabase(read, scope)
			c.Assert(err, qt.IsNil)

			var generated, held []string
			for _, grant := range keptDeclared.Grants {
				generated = append(generated, grant.OnRoutine+"("+grant.RoutineArguments+")")
			}
			for _, grant := range keptRead.Grants {
				held = append(held, grant.ObjectName+"("+grant.Arguments+")")
			}
			c.Assert(generated, qt.DeepEquals, test.want)
			c.Assert(held, qt.DeepEquals, test.want)
		})
	}
}
