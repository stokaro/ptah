package oracletrigger_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/oracletrigger"
)

// TestClassify_HappyPath reads the timing, the level and the row aliases of
// each trigger shape the model holds, as ALL_TRIGGERS spells them on 21.3 and
// 23.26.4.
func TestClassify_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		trigger oracletrigger.Catalog
		want    oracletrigger.Shape
	}{
		{
			name: "a row trigger with the default aliases",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: "REFERENCING NEW AS NEW OLD AS OLD"},
			want: oracletrigger.Shape{Timing: "BEFORE", ForEach: "ROW"},
		},
		{
			name: "a row trigger naming both aliases",
			trigger: oracletrigger.Catalog{Type: "AFTER EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: "REFERENCING NEW AS N OLD AS O"},
			want: oracletrigger.Shape{Timing: "AFTER", ForEach: "ROW", OldAlias: "O", NewAlias: "N"},
		},
		{
			name: "a quoted alias in lower case, which 23 stores without its quotes",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: "REFERENCING NEW AS n OLD AS OLD"},
			want: oracletrigger.Shape{Timing: "BEFORE", ForEach: "ROW", NewAlias: `"n"`},
		},
		{
			name: "an alias a bare word cannot spell",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: `REFERENCING NEW AS NEW OLD AS 1"o`},
			want: oracletrigger.Shape{Timing: "BEFORE", ForEach: "ROW", OldAlias: `"1""o"`},
		},
		{
			name:    "a statement trigger",
			trigger: oracletrigger.Catalog{Type: "AFTER STATEMENT", BaseObject: "TABLE", Action: "PL/SQL", Crossedition: "NO"},
			want:    oracletrigger.Shape{Timing: "AFTER", ForEach: "STATEMENT"},
		},
		{
			name:    "an instead of trigger on a view fires for each row",
			trigger: oracletrigger.Catalog{Type: "INSTEAD OF", BaseObject: "VIEW", Action: "PL/SQL", Crossedition: "NO"},
			want:    oracletrigger.Shape{Timing: "INSTEAD OF", ForEach: "ROW"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oracletrigger.Classify(test.trigger)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestClassify_FailurePath refuses each trigger the model does not hold and
// names its kind, so the read records it rather than dropping it.
func TestClassify_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		trigger  oracletrigger.Catalog
		wantKind string
		wantErr  string
	}{
		{
			name:     "a compound trigger",
			trigger:  oracletrigger.Catalog{Type: "COMPOUND", BaseObject: "TABLE", Action: "PL/SQL", Crossedition: "NO"},
			wantKind: "compound trigger",
			wantErr:  `compound trigger: Ptah does not model compound triggers`,
		},
		{
			name:     "a DDL trigger on the schema",
			trigger:  oracletrigger.Catalog{Type: "AFTER EVENT", BaseObject: "SCHEMA", Action: "PL/SQL", Crossedition: "NO"},
			wantKind: "schema trigger",
			wantErr:  `schema trigger: it fires on a schema event, and Ptah models triggers on a table or a view`,
		},
		{
			name:     "a logon trigger on the database",
			trigger:  oracletrigger.Catalog{Type: "AFTER EVENT", BaseObject: "DATABASE", Action: "PL/SQL", Crossedition: "NO"},
			wantKind: "database trigger",
			wantErr:  `database trigger: it fires on a database event, and Ptah models triggers on a table or a view`,
		},
		{
			name:     "a trigger on a nested table column",
			trigger:  oracletrigger.Catalog{Type: "INSTEAD OF", BaseObject: "NESTED TABLE", Action: "PL/SQL", Crossedition: "NO"},
			wantKind: "trigger",
			wantErr:  `trigger: it fires on a nested table, and Ptah models triggers on a table or a view`,
		},
		{
			name:     "a call trigger",
			trigger:  oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "CALL", Crossedition: "NO"},
			wantKind: "trigger",
			wantErr:  `trigger: its body is a CALL of a routine, and Ptah models a PL/SQL block`,
		},
		{
			name:     "a crossedition trigger",
			trigger:  oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL", Crossedition: "FORWARD"},
			wantKind: "trigger",
			wantErr:  `trigger: it is a crossedition trigger, which Ptah does not model`,
		},
		{
			name: "an ordered trigger",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Ordered: true},
			wantKind: "trigger",
			wantErr:  `trigger: it states FOLLOWS or PRECEDES, which Ptah does not model on Oracle`,
		},
		{
			name: "a parent row alias",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: "REFERENCING NEW AS NEW OLD AS OLD PARENT AS P"},
			wantKind: "trigger",
			wantErr:  `trigger: its REFERENCING names a parent row, which Ptah does not model`,
		},
		{
			name: "aliases the read cannot take apart",
			trigger: oracletrigger.Catalog{Type: "BEFORE EACH ROW", BaseObject: "TABLE", Action: "PL/SQL",
				Crossedition: "NO", Referencing: "REFERENCING NEW N"},
			wantKind: "trigger",
			wantErr:  `trigger: its REFERENCING_NAMES "REFERENCING NEW N" is not a list of OLD, NEW and PARENT AS name`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oracletrigger.Classify(test.trigger)
			var refusal *oracletrigger.NotModeled
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal.Kind, qt.Equals, test.wantKind)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, oracletrigger.Shape{})
		})
	}
}

// TestEvents_HappyPath joins the UPDATE OF columns ALL_TRIGGER_COLS lists to
// the events TRIGGERING_EVENT names.
func TestEvents_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		triggering string
		columns    []string
		want       string
	}{
		{name: "one event", triggering: "INSERT", want: "INSERT"},
		{name: "a list", triggering: "INSERT OR UPDATE OR DELETE", want: "INSERT OR UPDATE OR DELETE"},
		{name: "update columns", triggering: "INSERT OR UPDATE", columns: []string{"B", `"a"`}, want: `INSERT OR UPDATE OF B, "a"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oracletrigger.Events(test.triggering, test.columns), qt.Equals, test.want)
		})
	}
}

// TestUpdateColumnsInOrder_HappyPath takes the order of the UPDATE OF list
// from the trigger's description, and keeps the stored order where the
// description does not list the stored columns.
func TestUpdateColumnsInOrder_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		description string
		stored      []string
		want        []string
	}{
		{
			name:        "the order written",
			description: "orders_bu BEFORE UPDATE OF note, amount ON orders\nREFERENCING OLD AS o NEW AS n\nFOR EACH ROW ",
			stored:      []string{"AMOUNT", "NOTE"},
			want:        []string{"NOTE", "AMOUNT"},
		},
		{
			name:        "a quoted column keeps its case",
			description: `t BEFORE INSERT OR UPDATE OF "Total", id OR DELETE ON x`,
			stored:      []string{"ID", "Total"},
			want:        []string{"Total", "ID"},
		},
		{
			name:        "a header the read cannot follow",
			description: "t BEFORE UPDATE OF /* c */ b, a ON x",
			stored:      []string{"A", "B"},
			want:        []string{"A", "B"},
		},
		{
			name:        "one column",
			description: "t BEFORE UPDATE OF a ON x",
			stored:      []string{"A"},
			want:        []string{"A"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oracletrigger.UpdateColumnsInOrder(test.description, test.stored), qt.DeepEquals, test.want)
		})
	}
}

// TestReferencing_HappyPath reads the aliases REFERENCING_NAMES spells, an
// alias equal to its row's own name read as none.
func TestReferencing_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		text string
		want oracletrigger.Aliases
	}{
		{name: "none", text: "", want: oracletrigger.Aliases{}},
		{name: "the defaults", text: "REFERENCING NEW AS NEW OLD AS OLD", want: oracletrigger.Aliases{}},
		{name: "both named", text: "REFERENCING NEW AS N OLD AS O", want: oracletrigger.Aliases{Old: "O", New: "N"}},
		{name: "a parent", text: "REFERENCING NEW AS NEW OLD AS OLD PARENT AS P", want: oracletrigger.Aliases{Parent: "P"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oracletrigger.Referencing(test.text)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestReferencing_FailurePath refuses a text it cannot take apart, since a
// dropped alias leaves a body that names a row the trigger does not have.
func TestReferencing_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		wantErr string
	}{
		{name: "another clause", text: "NEW AS N", wantErr: `its REFERENCING_NAMES "NEW AS N" does not start with REFERENCING`},
		{name: "no AS", text: "REFERENCING NEW N OLD O", wantErr: `its REFERENCING_NAMES "REFERENCING NEW N OLD O" is not a list of OLD, NEW and PARENT AS name`},
		{name: "another row", text: "REFERENCING ROW AS R", wantErr: `its REFERENCING_NAMES "REFERENCING ROW AS R" names a row ROW`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oracletrigger.Referencing(test.text)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, oracletrigger.Aliases{})
		})
	}
}
