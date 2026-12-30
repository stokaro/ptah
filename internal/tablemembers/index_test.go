package tablemembers_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablemembers"
)

func TestIndexPreservesOwnershipAndOrder(t *testing.T) {
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "items", StructName: "Base"},
			{Name: "items", Schema: "app", StructName: "Scoped"},
			{Name: "orders", Schema: "app", StructName: "Order"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Base", Name: "id"},
			{StructName: "Helper", Name: "stamp"},
			{StructName: "Scoped", Name: "code"},
			{StructName: "Base", Name: "parent_id"},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{StructName: "Scoped", Mode: "inline", EmbeddedTypeName: "Helper"},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "Base", Table: " app.items ", Name: "explicit"},
			{StructName: "Scoped", Name: "implicit"},
			{Table: "items", Name: "bare"},
			{Table: "items", StructName: "Base", Name: "other"},
		},
		Indexes: []schemamodel.Index{
			{TableName: "app.items", Name: "a"},
			{TableName: "items", StructName: "Scoped", Name: "b"},
			{StructName: "Base", Name: "c"},
		},
		Triggers: []schemamodel.Trigger{
			{Table: "items", Name: "a"},
			{Table: "app.items", Name: "b"},
			{Table: "orders", Name: "c"},
		},
	}
	semantics := identifier.ForDialect("postgres")
	index := tablemembers.New(db, semantics)
	c := qt.New(t)
	for _, table := range db.Tables {
		c.Assert(index.Declare(table), qt.DeepEquals, schemacapture.DeclareTable(db, table, semantics), qt.Commentf("%s", table.QualifiedName()))
	}
}

func declaredTables(n int) (*schemamodel.Database, []string) {
	db := &schemamodel.Database{}
	var names []string
	for i := range n {
		name := fmt.Sprintf("t%d", i)
		names = append(names, name)
		db.Tables = append(db.Tables, schemamodel.Table{Name: name, StructName: name})
		db.Fields = append(db.Fields, schemamodel.Field{StructName: name, Name: "id"}, schemamodel.Field{StructName: name, Name: "parent_id", Foreign: "t0(id)"})
		db.Constraints = append(db.Constraints, schemamodel.Constraint{Table: name, Name: "ck"})
		db.Indexes = append(db.Indexes, schemamodel.Index{TableName: name, Name: "ix"})
		db.Triggers = append(db.Triggers, schemamodel.Trigger{Table: name, Name: "tr"})
	}
	return db, names
}

func TestCreationKeepsOnlyItsOwnMembers(t *testing.T) {
	c := qt.New(t)
	db, names := declaredTables(200)
	semantics := identifier.ForDialect("sqlite")
	batch := difftypes.TableCreationsFor(db, semantics, names...)
	c.Assert(batch, qt.HasLen, len(names))
	for _, i := range []int{0, 1, 199} {
		c.Assert(batch[i], qt.DeepEquals, difftypes.TableCreationFor(db, db.Tables[i], names[i], semantics))
		declaration := schemacapture.DeclareTable(db, db.Tables[i], semantics)
		for _, capacity := range []int{cap(declaration.Fields), cap(declaration.Constraints), cap(declaration.Indexes), cap(declaration.Triggers), cap(batch[i].Fields)} {
			c.Assert(capacity <= 16, qt.IsTrue, qt.Commentf("capacity %d", capacity))
		}
	}
	c.Assert(batch[0].SelfReferencingForeignKeys, qt.HasLen, 1)
	c.Assert(batch[1].DependsOn, qt.DeepEquals, []string{"t0"})
}

func BenchmarkTableCreations(b *testing.B) {
	for _, n := range []int{200, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			db, names := declaredTables(n)
			semantics := identifier.ForDialect("sqlite")
			b.ReportAllocs()
			for b.Loop() {
				difftypes.TableCreationsFor(db, semantics, names...)
			}
		})
	}
}
