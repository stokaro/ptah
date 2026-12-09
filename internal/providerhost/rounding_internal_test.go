package providerhost

// White-box testing required: the SDK client checks an engine's rounding
// conditions against the contract before Start returns, so conditions the host
// refuses on its own never reach declareRounding through the exported path.
// The mapping of each wire field and the host's own refusals are only
// observable here; the fixture provider drives the accepted path end to end
// in integration/providercli.

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/roundingrules"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// statedRounding is every field an engine can state, and mappedRounding the
// descriptor section the host reads it into.
func statedRounding() *protocol.EngineRounding {
	return &protocol.EngineRounding{
		Decimal:      "{column} <> CAST({column} AS {type})",
		Temporal:     "CAST({column} AS {held}) <> CAST(CAST({column} AS {type}) AS {held})",
		RoundTrip:    "{column} <> CAST(CAST({column} AS {type}) AS {held})",
		Arrays:       "{column} IS NOT NULL",
		CastTypes:    map[string]string{"int": "SIGNED"},
		Domains:      map[string]string{"datetime": "datetime{args}"},
		Wrappers:     []string{"nullable"},
		Composites:   []string{"tuple"},
		Synonyms:     map[string]string{"fixed": "decimal"},
		BuiltIns:     []string{"decimal", "fixed", "int", "datetime", "nullable", "tuple"},
		CatalogNames: []string{"decimal"},
		Readings:     map[string]string{"datetime": "timestamp(0)"},
	}
}

var mappedRounding = descriptor.Rounding{
	Decimal:      "{column} <> CAST({column} AS {type})",
	Temporal:     "CAST({column} AS {held}) <> CAST(CAST({column} AS {type}) AS {held})",
	RoundTrip:    "{column} <> CAST(CAST({column} AS {type}) AS {held})",
	Arrays:       "{column} IS NOT NULL",
	CastTypes:    map[string]string{"int": "SIGNED"},
	Domains:      map[string]string{"datetime": "datetime{args}"},
	Wrappers:     []string{"nullable"},
	Composites:   []string{"tuple"},
	Synonyms:     map[string]string{"fixed": "decimal"},
	BuiltIns:     []string{"decimal", "fixed", "int", "datetime", "nullable", "tuple"},
	CatalogNames: []string{"decimal"},
	Readings:     map[string]string{"datetime": "timestamp(0)"},
}

// TestDeclareRounding_HappyPath registers what an engine states under its ID
// and aliases, field by field, until the release; an engine that states
// nothing and an engine the process registry describes register nothing.
func TestDeclareRounding_HappyPath(t *testing.T) {
	c := qt.New(t)
	engines := []*protocol.Engine{
		{Id: "stated-rounding", Aliases: []string{"stated-rounding-alias"}, Rounding: statedRounding()},
		{Id: "silent-rounding"},
		{Id: platform.SQLite, Rounding: &protocol.EngineRounding{RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})"}},
	}

	releases, err := declareRounding("example.org/rounding", engines)

	c.Assert(err, qt.IsNil)
	c.Assert(releases, qt.HasLen, 1)
	for _, name := range []string{"stated-rounding", "stated-rounding-alias"} {
		got, found := roundingrules.Lookup(name)
		c.Assert(found, qt.IsTrue)
		c.Assert(got, qt.DeepEquals, mappedRounding)
	}
	_, found := roundingrules.Lookup("silent-rounding")
	c.Assert(found, qt.IsFalse)
	described, _ := platform.Lookup(platform.SQLite)
	kept, _ := roundingrules.Of(platform.SQLite)
	c.Assert(kept, qt.DeepEquals, described.Rounding)
	releases[0]()
	_, found = roundingrules.Lookup("stated-rounding")
	c.Assert(found, qt.IsFalse)
}

// TestDeclareRounding_FailurePath refuses conditions the host cannot use with
// a protocol error that names the provider and the engine, and releases what
// it registered for an earlier engine.
func TestDeclareRounding_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		stated *protocol.EngineRounding
		want   string
	}{
		{name: "no condition", stated: &protocol.EngineRounding{Wrappers: []string{"nullable"}},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: they state no condition`},
		{name: "a condition on two lines", stated: &protocol.EngineRounding{Decimal: "{column} <>\nCAST({column} AS {type})"},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: "{column} <>\nCAST({column} AS {type})" is not one line of printable text`},
		{name: "a round trip without its held type", stated: &protocol.EngineRounding{RoundTrip: "{column} <> CAST({column} AS {type})"},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: invalid dialect descriptor: the rounding condition ` +
				`"{column} <> CAST({column} AS {type})" for a round trip has no {held}`},
		{name: "a reading on two lines", stated: &protocol.EngineRounding{Decimal: "{column} <> CAST({column} AS {type})",
			Readings: map[string]string{"float": "float4\nfloat8"}},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: "float4\nfloat8" is not one line of printable text`},
		{name: "a condition in the declared type's domain beside readings", stated: &protocol.EngineRounding{
			Temporal: "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})",
			Readings: map[string]string{"datetime": "timestamp(0)"}},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: invalid dialect descriptor: the rounding condition ` +
				`"CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})" for a temporal type compares in {domain}, ` +
				`which with readings may be the type the change converts to; a condition of an engine that states readings compares in {held}`},
		{name: "a reading outside the built-in names", stated: &protocol.EngineRounding{Decimal: "{column} <> CAST({column} AS {type})",
			BuiltIns: []string{"decimal"}, Readings: map[string]string{"float": "float4"}},
			want: `invalid provider protocol exchange: provider example.org/rounding states rounding conditions for engine refused-rounding ` +
				`that the host cannot use: invalid rounding conditions: invalid dialect descriptor: the rounding name "float" is not one ` +
				`of its built-in names`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			engines := []*protocol.Engine{{Id: "accepted-rounding", Rounding: statedRounding()}, {Id: "refused-rounding", Rounding: test.stated}}

			releases, err := declareRounding("example.org/rounding", engines)

			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorIs, roundingrules.ErrInvalid)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(releases, qt.IsNil)
			_, found := roundingrules.Lookup("accepted-rounding")
			c.Assert(found, qt.IsFalse)
		})
	}
}

// TestHostListsTheRoundingFeature lists engine.rounding, without which the SDK
// negotiates every engine's conditions away before the host reads them, and
// engine.rounding-readings, without which it negotiates their readings away.
func TestHostListsTheRoundingFeature(t *testing.T) {
	c := qt.New(t)
	c.Assert(hostFeatures, qt.Contains, provider.RoundingFeature)
	c.Assert(hostFeatures, qt.Contains, provider.RoundingReadingsFeature)
}
