package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// A database is declared by its schema block, or by any object in it, once, in
// declaration order; a block keeps its attributes.
func TestServerDatabases_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		desired *schemamodel.Database
		want    []schemamodel.Schema
	}{
		{name: "no desired schema"},
		{
			name:    "schema blocks",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "app", Charset: "utf8mb4"}, {Name: "audit"}}},
			want:    []schemamodel.Schema{{Name: "app", Charset: "utf8mb4"}, {Name: "audit"}},
		},
		{
			name: "a table and a sequence in databases no block declares",
			desired: &schemamodel.Database{
				Schemas:   []schemamodel.Schema{{Name: "app"}},
				Tables:    []schemamodel.Table{{Schema: "db", Name: "t"}, {Schema: "app", Name: "u"}, {Schema: "db", Name: "v"}},
				Sequences: []schemamodel.Sequence{{Schema: "seqs", Name: "s"}},
			},
			want: []schemamodel.Schema{{Name: "app"}, {Name: "db"}, {Name: "seqs"}},
		},
		{
			name: "a view and a materialized view",
			desired: &schemamodel.Database{
				Views:             []schemamodel.View{{Name: "rep.v"}, {Name: "`my.rep`.v"}},
				MaterializedViews: []schemamodel.MaterializedView{{Name: "mat.mv"}, {Name: "rep.mv"}},
			},
			want: []schemamodel.Schema{{Name: "rep"}, {Name: "my.rep"}, {Name: "mat"}},
		},
		{
			name: "a function and a procedure",
			desired: &schemamodel.Database{Functions: []schemamodel.Function{
				{Name: "fn.f"}, {Name: "proc.p", Kind: "procedure"}, {Name: "fn.g"},
			}},
			want: []schemamodel.Schema{{Name: "fn"}, {Name: "proc"}},
		},
		{
			name: "a trigger and declared rows on tables another tool manages",
			desired: &schemamodel.Database{
				Triggers:    []schemamodel.Trigger{{Name: "tr", Table: "trg.t"}},
				ManagedData: []schemamodel.ManagedData{{Schema: "seeds", Table: "t"}},
			},
			want: []schemamodel.Schema{{Name: "trg"}, {Name: "seeds"}},
		},
		{
			name:    "a grant and a revoke",
			desired: &schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r", OnSchema: "app"}}, RevokedGrants: []schemamodel.Grant{{Role: "r", OnTable: "app.t"}}},
		},
		{
			name: "objects that name no database",
			desired: &schemamodel.Database{
				Views: []schemamodel.View{{Name: "v"}}, Functions: []schemamodel.Function{{Name: "f"}},
				Triggers: []schemamodel.Trigger{{Name: "tr", Table: "t"}}, ManagedData: []schemamodel.ManagedData{{Table: "t"}},
			},
		},
		{
			name:    "a table that names no database",
			desired: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "t"}, {Schema: " ", Name: "u"}}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.ServerDatabases(test.desired), qt.DeepEquals, test.want)
		})
	}
}
