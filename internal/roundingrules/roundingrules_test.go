package roundingrules_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/roundingrules"
)

// roundTrip states the one condition a provider's engine needs to read a
// number put under a type that keeps fewer digits.
var roundTrip = descriptor.Rounding{RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})"}

// TestDeclare_HappyPath answers the declared conditions under each name,
// without regard to case, until their release; the same conditions declared
// twice keep the first registration until the first release ends it.
func TestDeclare_HappyPath(t *testing.T) {
	c := qt.New(t)
	rules := descriptor.Rounding{
		Decimal: "{column} <> CAST({column} AS {type})", RoundTrip: roundTrip.RoundTrip,
		CastTypes: map[string]string{"int": "SIGNED"}, BuiltIns: []string{"decimal", "int", "float"},
		Readings: map[string]string{"float": "float4"},
	}
	first, err := roundingrules.Declare(rules, "rounding-engine", "rounding-alias")
	c.Assert(err, qt.IsNil)
	second, err := roundingrules.Declare(rules, "rounding-engine")
	c.Assert(err, qt.IsNil)

	got, found := roundingrules.Lookup(" Rounding-Alias ")
	c.Assert(found, qt.IsTrue)
	c.Assert(got, qt.DeepEquals, rules)
	of, stated := roundingrules.Of("rounding-engine")
	c.Assert(stated, qt.IsTrue)
	c.Assert(of, qt.DeepEquals, rules)

	second()
	_, found = roundingrules.Lookup("rounding-engine")
	c.Assert(found, qt.IsTrue)
	first()
	first()
	_, found = roundingrules.Lookup("rounding-engine")
	c.Assert(found, qt.IsFalse)
	_, stated = roundingrules.Of("rounding-alias")
	c.Assert(stated, qt.IsFalse)
}

// TestOf_HappyPath answers a dialect the process registry describes with its
// descriptor's conditions, the zero value included, which says the engine
// refuses such a conversion itself.
func TestOf_HappyPath(t *testing.T) {
	for _, dialect := range []string{platform.Postgres, platform.SQLite} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			described, found := platform.Lookup(dialect)
			c.Assert(found, qt.IsTrue)

			got, stated := roundingrules.Of(dialect)

			c.Assert(stated, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, described.Rounding)
		})
	}
}

// TestOf_FailurePath answers an engine nobody describes and no provider
// declares conditions for with none.
func TestOf_FailurePath(t *testing.T) {
	c := qt.New(t)
	got, stated := roundingrules.Of("undeclared-rounding-engine")
	c.Assert(stated, qt.IsFalse)
	c.Assert(got, qt.DeepEquals, descriptor.Rounding{})
}

func TestDeclare_FailurePath(t *testing.T) {
	held, err := roundingrules.Declare(roundTrip, "held-rounding-engine")
	qt.New(t).Assert(err, qt.IsNil)
	t.Cleanup(held)
	for _, test := range []struct {
		name  string
		rules descriptor.Rounding
		names []string
		want  string
	}{
		{name: "no condition", rules: descriptor.Rounding{Wrappers: []string{"nullable"}}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: they state no condition`},
		{name: "a condition on two lines", rules: descriptor.Rounding{Decimal: "{column} <> CAST({column}\nAS {type})"},
			names: []string{"fresh-rounding-engine"},
			want:  `invalid rounding conditions: "{column} <> CAST({column}\nAS {type})" is not one line of printable text`},
		{name: "a spelling with a control character", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			CastTypes: map[string]string{"int": "SIGNED\t"}}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: "SIGNED\t" is not one line of printable text`},
		{name: "a condition without its column", rules: descriptor.Rounding{Decimal: "price <> CAST(price AS {type})"},
			names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: invalid dialect descriptor: the rounding condition "price <> CAST(price AS {type})" ` +
				`for a decimal has no {column}`},
		{name: "an array without a round trip", rules: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Arrays: "{column} IS NOT NULL"}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: invalid dialect descriptor: the rounding condition for an array needs a round trip ` +
				`to read its elements`},
		{name: "an empty name", rules: roundTrip, names: []string{" "}, want: `invalid rounding conditions: they need an engine name`},
		{name: "a dialect Ptah describes", rules: roundTrip, names: []string{platform.SQLite},
			want: `invalid rounding conditions: sqlite is a dialect Ptah describes, whose descriptor states its conditions`},
		{name: "other conditions for a held name", rules: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})"},
			names: []string{"fresh-rounding-engine", "held-rounding-engine"},
			want:  `invalid rounding conditions: held-rounding-engine is registered with other rounding conditions`},
		{name: "another condition for a time under a number for a held name", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			TimeAndNumber: roundTrip.RoundTrip}, names: []string{"fresh-rounding-engine", "held-rounding-engine"},
			want: `invalid rounding conditions: held-rounding-engine is registered with other rounding conditions`},
		{name: "a condition for a time under a number with a control character", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			TimeAndNumber: roundTrip.RoundTrip + "\n"}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: "{column} <> CAST(CAST({column} AS {type}) AS {held})\n" is not one line of printable text`},
		{name: "other readings for a held name", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			Readings: map[string]string{"float": "float4"}}, names: []string{"fresh-rounding-engine", "held-rounding-engine"},
			want: `invalid rounding conditions: held-rounding-engine is registered with other rounding conditions`},
		{name: "a reading with a control character", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			Readings: map[string]string{"float": "float4\t"}}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: "float4\t" is not one line of printable text`},
		{name: "a reading in capitals", rules: descriptor.Rounding{RoundTrip: roundTrip.RoundTrip,
			Readings: map[string]string{"Float": "float4"}}, names: []string{"fresh-rounding-engine"},
			want: `invalid rounding conditions: invalid dialect descriptor: the rounding reading "Float" -> "float4" needs a ` +
				`lowercase name and a spelling`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			release, err := roundingrules.Declare(test.rules, test.names...)
			c.Assert(err, qt.ErrorIs, roundingrules.ErrInvalid)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(release, qt.IsNil)
		})
	}
	t.Run("a refusal keeps no name", func(t *testing.T) {
		c := qt.New(t)
		_, found := roundingrules.Lookup("fresh-rounding-engine")
		c.Assert(found, qt.IsFalse)
	})
}
