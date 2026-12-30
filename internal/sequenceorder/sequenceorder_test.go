package sequenceorder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sequenceorder"
)

// borrowColumns are the columns of t_borrow, whose id draws with nextval from
// the sequence named by spelled, ahead of the tables that may create it:
// t_owner in the default schema, whose serial id creates t_owner_id_seq,
// app.t_owner, whose identity id creates app.t_owner_id_seq, and t_plain, which
// creates none.
func borrowColumns(spelled string) []sequenceorder.Column {
	return []sequenceorder.Column{
		{Table: "t_borrow", TableName: "t_borrow", Name: "id", Type: "BIGINT", Default: "nextval(" + spelled + ")"},
		{Table: "t_owner", TableName: "t_owner", Name: "id", Type: "SERIAL"},
		{Table: "app.t_owner", Schema: "app", TableName: "t_owner", Name: "id", Type: "BIGINT", IdentityGeneration: "BY DEFAULT"},
		{Table: "t_plain", TableName: "t_plain", Name: "id", Type: "BIGINT"},
	}
}

func TestDependencies_HappyPath(t *testing.T) {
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

			got := sequenceorder.Dependencies(borrowColumns(test.spelled))

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// An unqualified name two creators can mean orders the table after both.
func TestDependencies_AmbiguousNameDependsOnEach(t *testing.T) {
	c := qt.New(t)
	columns := []sequenceorder.Column{
		{Table: "t_borrow", TableName: "t_borrow", Name: "id", Type: "BIGINT", Default: "nextval('t_owner_id_seq')"},
		{Table: "a.t_owner", Schema: "a", TableName: "t_owner", Name: "id", Type: "SERIAL"},
		{Table: "b.t_owner", Schema: "b", TableName: "t_owner", Name: "id", Type: "SERIAL"},
	}

	got := sequenceorder.Dependencies(columns)

	c.Assert(got, qt.DeepEquals, map[string][]string{"t_borrow": {"a.t_owner", "b.t_owner"}})
}

// A column that draws from the sequence its own table creates is not ordered
// after itself.
func TestDependencies_OwnSequenceAddsNothing(t *testing.T) {
	c := qt.New(t)
	columns := []sequenceorder.Column{
		{Table: "t", TableName: "t", Name: "id", Type: "SERIAL"},
		{Table: "t", TableName: "t", Name: "copy", Type: "INTEGER", Default: "nextval('t_id_seq'::regclass)"},
	}

	got := sequenceorder.Dependencies(columns)

	c.Assert(got, qt.DeepEquals, make(map[string][]string))
}

func TestDependencies_ExplicitIdentitySequence(t *testing.T) {
	c := qt.New(t)
	columns := borrowColumns(`'app."Code.Generator"'::regclass`)
	columns[2].IdentityOptions = `SEQUENCE NAME "app"."Code.Generator" START WITH 7`
	c.Assert(sequenceorder.Dependencies(columns), qt.DeepEquals, map[string][]string{"t_borrow": {"app.t_owner"}})
	columns[0].Default = "nextval('t_owner_id_seq')"
	c.Assert(sequenceorder.Dependencies(columns), qt.DeepEquals, map[string][]string{"t_borrow": {"t_owner"}})
}
