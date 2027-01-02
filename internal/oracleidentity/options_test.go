package oracleidentity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/oracleidentity"
)

// plain is what Oracle Free 23.26 reports for an identity declared with no
// option.
const plain = "START WITH: 1, INCREMENT BY: 1, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 1, CYCLE_FLAG: N, " +
	"CACHE_SIZE: 20, ORDER_FLAG: N, SCALE_FLAG: N, EXTEND_FLAG: N, SESSION_FLAG: N, KEEP_VALUE: N"

// A read says only what a CREATE TABLE has to say. Each text is the catalog's,
// measured on Oracle Free 23.26.
func TestFromCatalog_HappyPath(t *testing.T) {
	tests := []struct {
		name, text             string
		start, increment, list string
	}{
		{name: "no option", text: plain},
		{
			name: "a start and a step",
			text: "START WITH: 5, INCREMENT BY: 2, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 1, CYCLE_FLAG: N, CACHE_SIZE: 20, " +
				"ORDER_FLAG: N, SCALE_FLAG: N, EXTEND_FLAG: N, SESSION_FLAG: N, KEEP_VALUE: N",
			start: "5", increment: "2",
		},
		{
			name: "a descending sequence",
			text: "START WITH: -1, INCREMENT BY: -2, MAX_VALUE: -1, MIN_VALUE: -999999999999999999999999999, CYCLE_FLAG: N, CACHE_SIZE: 20, " +
				"ORDER_FLAG: N, SCALE_FLAG: N, EXTEND_FLAG: N, SESSION_FLAG: N, KEEP_VALUE: N",
			increment: "-2",
		},
		{
			name: "the other options",
			text: "START WITH: 10, INCREMENT BY: 1, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 3, CYCLE_FLAG: N, CACHE_SIZE: 0, " +
				"ORDER_FLAG: Y, SCALE_FLAG: N, EXTEND_FLAG: N, SESSION_FLAG: N, KEEP_VALUE: Y",
			start: "10", list: "START WITH 10 MINVALUE 3 NOCACHE ORDER KEEP",
		},
		{name: "an option of a later release", text: plain + ", NEW_FLAG: Y"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			options, err := oracleidentity.FromCatalog(test.text)
			c.Assert(err, qt.IsNil)
			c.Assert(options.Start(), qt.Equals, test.start)
			c.Assert(options.Increment(), qt.Equals, test.increment)
			c.Assert(options.List(), qt.Equals, test.list)
		})
	}
}

func TestFromCatalog_FailurePath(t *testing.T) {
	for _, text := range []string{"", "START WITH", "CACHE_SIZE: many"} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			_, err := oracleidentity.FromCatalog(text)
			c.Assert(err, qt.ErrorMatches, `(?i).*oracle identity option.*`)
		})
	}
}

// The options a MODIFY names are the ones that differ, and an option the
// declaration leaves out goes back to the one Oracle gives.
func TestChanges(t *testing.T) {
	tests := []struct {
		name, held, declared, want string
	}{
		{name: "the same options in another order", held: "CACHE 5 INCREMENT BY 2", declared: "INCREMENT BY +2 CACHE 05"},
		{name: "the default options, written and not", held: "", declared: "MINVALUE 1 NOMAXVALUE CACHE 20 NOCYCLE NOORDER"},
		{name: "a start alone", held: "", declared: "START WITH 50"},
		{name: "a start the rows decide", held: "", declared: "START WITH LIMIT VALUE"},
		{name: "a step", held: "", declared: "INCREMENT BY 5", want: "INCREMENT BY 5"},
		{name: "options left out", held: "MINVALUE 3 CACHE 30 ORDER", declared: "", want: "NOMINVALUE CACHE 20 NOORDER"},
		{name: "no cache", held: "", declared: "NOCACHE", want: "NOCACHE"},
		{name: "another direction", held: "", declared: "INCREMENT BY -1", want: "INCREMENT BY -1 NOMINVALUE NOMAXVALUE"},
		{name: "a bound", held: "MAXVALUE 100", declared: "MAXVALUE 200 CYCLE", want: "MAXVALUE 200 CYCLE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held, err := oracleidentity.Parse(test.held, "", "")
			c.Assert(err, qt.IsNil)
			declared, err := oracleidentity.Parse(test.declared, "", "")
			c.Assert(err, qt.IsNil)
			c.Assert(declared.Changes(held), qt.Equals, test.want)
		})
	}
}

func TestParse_ReadsAStartAndAStepNamedApart(t *testing.T) {
	c := qt.New(t)
	apart, err := oracleidentity.Parse("", "10", "2")
	c.Assert(err, qt.IsNil)
	listed, err := oracleidentity.Parse("START WITH 10 INCREMENT BY 2", "", "")
	c.Assert(err, qt.IsNil)
	c.Assert(apart, qt.Equals, listed)
}

func TestParse_FailurePath(t *testing.T) {
	for _, options := range []string{"SHARD", "INCREMENT BY", "CACHE many"} {
		t.Run(options, func(t *testing.T) {
			c := qt.New(t)
			_, err := oracleidentity.Parse(options, "", "")
			c.Assert(err, qt.ErrorMatches, `(?i).*oracle identity option.*`)
		})
	}
}
