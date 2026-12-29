package oracleroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/oracleroutine"
)

// TestSameParameters lets a declaration written another way converge against
// the list a read builds from the catalog. The lists have two parameters, since
// a rule for the first one alone would pass with one and fail on every real
// signature.
func TestSameParameters(t *testing.T) {
	tests := []struct {
		name, declared, held string
		want                 bool
	}{
		{name: "no parameters", want: true},
		{name: "no mode", declared: "p number, q varchar2", held: "p in number, q in varchar2", want: true},
		{name: "a parameter named in", declared: "in number, q date", held: "in in number, q in date", want: true},
		{name: "OUT", declared: "p number, b number", held: "p in number, b out number"},
		{name: "IN OUT", declared: "p number, c varchar2", held: "p in number, c in out varchar2"},
		{name: "IN OUT written in another case", declared: "p NUMBER, c IN  OUT varchar2", held: "p in number, c in out varchar2", want: true},
		{name: "another type", declared: "p number, q date", held: "p in number, q in varchar2"},
		{name: "a parameter more", declared: "p number, q date", held: "p in number"},
		{name: "a comment", declared: "p number, -- the rate\n q number /* , */", held: "p in number, q in number", want: true},
		{name: "both spellings of a default", declared: "p number:=1, q varchar2 := to_char(1, '9')",
			held: "p in number default 1, q in varchar2 default TO_CHAR( 1,'9' )", want: true},
		{name: "another default", declared: "p number, q number default 1", held: "p in number, q in number default 2"},
		{name: "no default", declared: "p number, q number", held: "p in number, q in number default 2"},
		{name: "a literal in another case", declared: "p number, q varchar2 default 'X'", held: "p in number, q in varchar2 default 'x'"},
		{name: "a literal with another space", declared: "p number, q varchar2 default 'a, b'", held: "p in number, q in varchar2 default 'a,b'"},
		{name: "a literal with a comma and a parenthesis", declared: "p varchar2 := q'[it's (,]', q number", held: "p in varchar2 default q'[it's (,]', q in number", want: true},
		{name: "a quoted type in another case", declared: `p number, q "MyColl"`, held: `p in number, q in "MYCOLL"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oracleroutine.SameParameters(test.declared, test.held), qt.Equals, test.want)
		})
	}
}

// TestParameterDefaults reads the defaults out of the text ALL_SOURCE holds, on
// Oracle 23.26.4 and 21.3, by the names ALL_ARGUMENTS reports.
func TestParameterDefaults(t *testing.T) {
	tests := []struct {
		name, source string
		want         map[string]string
	}{
		{name: "both spellings", source: "FUNCTION tax(p IN NUMBER, rate NUMBER DEFAULT 0.2, r2 IN NUMBER:=1) RETURN NUMBER IS BEGIN RETURN p; END;",
			want: map[string]string{"RATE": "0.2", "R2": "1"}},
		{name: "commas, parentheses and quotes", source: "PROCEDURE \"P (\" (a VARCHAR2 := ',)', b VARCHAR2 DEFAULT q'[it's ,)]', c NUMBER DEFAULT f(1, (2)), \"My P\" DATE DEFAULT SYSDATE) IS BEGIN NULL; END;",
			want: map[string]string{"A": "',)'", "B": "q'[it's ,)]'", "C": "f(1, (2))", "My P": "SYSDATE"}},
		{name: "comments", source: "PROCEDURE p(a NUMBER := 1 -- the first\n, b NUMBER /* := 5 */, c NUMBER DEFAULT /* c */ 1 +--one\n2) IS BEGIN NULL; END;",
			want: map[string]string{"A": "1", "C": "1 + \n2"}},
		{name: "NULL", source: "PROCEDURE p(a IN VARCHAR2 DEFAULT NULL) AS BEGIN NULL; END;", want: map[string]string{"A": "NULL"}},
		{name: "a parameter named defaulted", source: "PROCEDURE p(defaulted NUMBER) IS BEGIN NULL; END;", want: make(map[string]string)},
		{name: "no parameters", source: "PROCEDURE p IS x NUMBER := f(y => 1); BEGIN NULL; END;", want: make(map[string]string)},
		{name: "a function without parameters", source: "FUNCTION f RETURN NUMBER RESULT_CACHE RELIES_ON (t) IS x NUMBER DEFAULT 1; BEGIN RETURN 1; END;", want: make(map[string]string)},
		{name: "a wrapped text", source: "PROCEDURE p wrapped \na000000\nabcd(x := 1)\n", want: make(map[string]string)},
		{name: "conditional compilation", source: "PROCEDURE p(a NUMBER := $IF DBMS_DB_VERSION.VERSION > 20 $THEN 1 $ELSE 2 $END) IS BEGIN NULL; END;", want: make(map[string]string)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oracleroutine.ParameterDefaults(test.source), qt.DeepEquals, test.want)
		})
	}
}

func TestLostDefaults(t *testing.T) {
	c := qt.New(t)
	const held = `p in number, rate in number default 0.2, note in varchar2 default 'a, b', gone in number default 1`

	c.Assert(oracleroutine.LostDefaults("P NUMBER, rate IN NUMBER, note VARCHAR2, added NUMBER := 3", held), qt.DeepEquals,
		[]oracleroutine.LostDefault{{Parameter: "rate", Value: "0.2"}, {Parameter: "note", Value: "'a, b'"}})
	c.Assert(oracleroutine.LostDefaults("p number, rate number := 5, note varchar2 := 'x', gone number := 1", held), qt.HasLen, 0)
	c.Assert(oracleroutine.LostDefaults("", held), qt.HasLen, 0)
}

func TestSourceTypes(t *testing.T) {
	c := qt.New(t)
	params, result := oracleroutine.SourceTypes(`FUNCTION f(
  p IN OUT NOCOPY VARCHAR2,
  q users%ROWTYPE,
  name users.name%TYPE DEFAULT 'abc',
  n PLS_INTEGER,
  b BOOLEAN
 ) RETURN INTEGER -- preserve the result
 AUTHID CURRENT_USER IS BEGIN RETURN 1; END;`)
	c.Assert(params, qt.DeepEquals, map[string]string{
		"P": "NOCOPY VARCHAR2", "Q": "users%ROWTYPE", "NAME": "users.name%TYPE", "N": "PLS_INTEGER", "B": "BOOLEAN",
	})
	c.Assert(result, qt.Equals, "integer")
}
