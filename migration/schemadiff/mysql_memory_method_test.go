package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

// methodTable is table t of engine with a primary key and index k, each asking
// for method.
func methodTable(engine, method string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:  []schemamodel.Table{{StructName: "T", Name: "t", Engine: engine, PrimaryKey: []string{"id"}, PrimaryKeyMethod: method}},
		Fields:  []schemamodel.Field{{StructName: "T", Name: "id", Type: "INT"}, {StructName: "T", Name: "a", Type: "INT", Nullable: true}},
		Indexes: []schemamodel.Index{{StructName: "T", Name: "k", TableName: "t", Fields: []string{"a"}, Type: method}},
	}
}

// A MEMORY table keeps the method of its indexes on MySQL, so an index and a
// primary key that ask for HASH over BTREE ones are built again. The engine is
// known by either of its names.
func TestCompare_TheMethodOfAMemoryTable(t *testing.T) {
	for _, engine := range []string{"MEMORY", "HEAP"} {
		t.Run(engine, func(t *testing.T) {
			c := qt.New(t)
			current := must.Must(goschematodb.ToDBSchema(c.Context(), methodTable(engine, ""), "mysql", builtintest.Runtime()))

			diff, err := schemadiff.CompareWithDialect(c.Context(), methodTable(engine, "HASH"), current, "mysql", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			want := []difftypes.IndexRef{{Name: "k", TableName: "t"}}
			c.Assert(diff.IndexAdditions(), qt.DeepEquals, want)
			c.Assert(diff.IndexRemovals(), qt.DeepEquals, want)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 1)
			c.Assert(diff.ConstraintsAdded[0].Type, qt.Equals, "PRIMARY KEY")
			c.Assert(diff.ConstraintsAdded[0].UsingMethod, qt.Equals, "HASH")
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 1)
		})
	}
}

// Where MySQL keeps no method, the index it built answers any declaration, and
// a MEMORY table answers one that leaves the method to the server.
func TestCompare_AMethodMySQLDoesNotKeepIsSynced(t *testing.T) {
	tests := []struct{ name, engine, held, declared string }{
		{name: "the default engine", declared: "HASH"},
		{name: "InnoDB", engine: "InnoDB", declared: "HASH"},
		{name: "MyISAM", engine: "MyISAM", declared: "HASH"},
		{name: "MEMORY with the same method", engine: "MEMORY", held: "HASH", declared: "HASH"},
		{name: "MEMORY with no method declared", engine: "MEMORY", held: "HASH"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := must.Must(goschematodb.ToDBSchema(c.Context(), methodTable(test.engine, test.held), "mysql", builtintest.Runtime()))

			diff, err := schemadiff.CompareWithDialect(c.Context(), methodTable(test.engine, test.declared), current, "mysql", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff))
		})
	}
}
