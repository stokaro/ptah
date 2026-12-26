package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/definedtypetest"
	"ptah.run/internal/schemaprep"
)

// TestNamedSchemas holds each place a schema is named in. An object without
// one counts as the empty name, a reference without one as nothing: the table
// of an index is declared, and counted, elsewhere.
func TestNamedSchemas(t *testing.T) {
	tests := []struct {
		name string
		db   schemamodel.Database
		want map[string]bool
	}{
		{name: "nothing", want: make(map[string]bool)},
		{name: "a declared schema that nothing is in", db: schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "app"}}}, want: make(map[string]bool)},
		{name: "a table", db: schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", Schema: "app"}}}, want: map[string]bool{"app": true}},
		{name: "a table without a schema", db: schemamodel.Database{Tables: []schemamodel.Table{{Name: "t"}}}, want: map[string]bool{"": true}},
		{name: "a sequence", db: schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "s", Schema: "app"}}}, want: map[string]bool{"app": true}},
		{name: "a routine", db: schemamodel.Database{Functions: []schemamodel.Function{{Name: "app.f"}, {Name: "f"}}}, want: map[string]bool{"app": true, "": true}},
		{name: "a view", db: schemamodel.Database{Views: []schemamodel.View{{Name: `"my app"."v.x"`}, {Name: `"v.x"`}}}, want: map[string]bool{"my app": true, "": true}},
		{name: "a materialized view", db: schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "app.v"}}}, want: map[string]bool{"app": true}},
		{name: "a foreign key of a column", db: schemamodel.Database{Fields: []schemamodel.Field{{Foreign: "app.t(id)"}, {Foreign: "t(id)"}}}, want: map[string]bool{"app": true}},
		{name: "a foreign key of a table", db: schemamodel.Database{Constraints: []schemamodel.Constraint{{Table: "t", ForeignTable: "app.t"}}}, want: map[string]bool{"app": true}},
		{name: "an index", db: schemamodel.Database{Indexes: []schemamodel.Index{{TableName: "app.t"}, {TableName: "t"}}}, want: map[string]bool{"app": true}},
		{name: "a trigger", db: schemamodel.Database{Triggers: []schemamodel.Trigger{{Table: "t", ExecuteFunction: "app.f(1)"}}}, want: map[string]bool{"app": true}},
		{name: "declared rows", db: schemamodel.Database{ManagedData: []schemamodel.ManagedData{{Schema: "app", Table: "t"}, {Table: "crm.t"}, {Table: "t"}}}, want: map[string]bool{"app": true, "crm": true}},
		{name: "a feature object", db: schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(definedtypetest.Object(objectidentity.KindDomain, "app", "d", "text")))}, want: map[string]bool{"app": true}},
		{name: "a grant on the schema itself", db: schemamodel.Database{Grants: []schemamodel.Grant{{OnSchema: "app"}, {OnTable: "crm.t"}}}, want: map[string]bool{"crm": true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.NamedSchemas(&test.db), qt.DeepEquals, test.want)
		})
	}
}
