package schemamodel_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// sequenceBorrowDatabase declares t_borrow, whose id draws with nextval from
// the sequence named by spelled, ahead of the tables that may create it:
// t_owner in the default schema, whose serial id creates t_owner_id_seq,
// app.t_owner, whose identity id creates app.t_owner_id_seq, and t_plain, which
// creates none.
func sequenceBorrowDatabase(spelled string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Borrow", Name: "t_borrow"},
			{StructName: "Owner", Name: "t_owner"},
			{StructName: "AppOwner", Schema: "app", Name: "t_owner"},
			{StructName: "Plain", Name: "t_plain"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Borrow", Name: "id", Type: "BIGINT", DefaultExpr: "nextval(" + spelled + ")"},
			{StructName: "Owner", Name: "id", Type: "SERIAL"},
			{StructName: "AppOwner", Name: "id", Type: "BIGINT", IdentityGeneration: "BY DEFAULT"},
			{StructName: "Plain", Name: "id", Type: "BIGINT"},
		},
		Dependencies: make(map[string][]string),
	}
}

func TestSequenceDefaultDependencies_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		spelled string
		want    map[string][]string
	}{
		{
			name:    "an unqualified name reaches the creator in the default schema",
			spelled: "'t_owner_id_seq'",
			want:    map[string][]string{"t_borrow": {"t_owner"}},
		},
		{
			name:    "a catalog's regclass cast",
			spelled: "'t_owner_id_seq'::regclass",
			want:    map[string][]string{"t_borrow": {"t_owner"}},
		},
		{
			name:    "a qualified name reaches the creator in that schema",
			spelled: "'app.t_owner_id_seq'",
			want:    map[string][]string{"t_borrow": {"app.t_owner"}},
		},
		{
			name:    "a default schema the declaration leaves out",
			spelled: "'public.t_owner_id_seq'::regclass",
			want:    map[string][]string{"t_borrow": {"t_owner"}},
		},
		{
			name:    "a sequence no table creates",
			spelled: "'t_plain_id_seq'",
			want:    make(map[string][]string),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := schemamodel.SequenceDefaultDependencies(sequenceBorrowDatabase(test.spelled))

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A column that draws from the sequence its own table creates is not ordered
// after itself.
func TestSequenceDefaultDependencies_OwnSequenceAddsNothing(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "SERIAL"},
			{StructName: "T", Name: "copy", Type: "INTEGER", DefaultExpr: "nextval('t_id_seq'::regclass)"},
		},
	}

	got := schemamodel.SequenceDefaultDependencies(database)

	c.Assert(got, qt.DeepEquals, make(map[string][]string))
}

// Finalize creates the table whose column creates a sequence before a table
// that draws from it, though the drawing table is declared first.
func TestFinalize_CreatesTheSequenceCreatorFirst(t *testing.T) {
	c := qt.New(t)
	database := sequenceBorrowDatabase("'t_owner_id_seq'")

	schemamodel.Finalize(database)

	var order []string
	for _, table := range database.Tables {
		order = append(order, table.QualifiedName())
	}
	c.Assert(database.Dependencies["t_borrow"], qt.DeepEquals, []string{"t_owner"})
	c.Assert(slices.Index(order, "t_owner") < slices.Index(order, "t_borrow"), qt.IsTrue, qt.Commentf("order: %v", order))
}
