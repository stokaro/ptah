package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// identifierEscapesDescription is a lexical description whose engine also
// states the identifier escape rule, with
// QueryLexicalIdentifierEscapesFeature listed by the provider and the engine.
func identifierEscapesDescription(lexical *protocol.QueryLexical) *protocol.Description {
	description := lexicalDescription(lexical)
	description.Features = append(description.Features, provider.QueryLexicalIdentifierEscapesFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.QueryLexicalIdentifierEscapesFeature)
	return description
}

// clickHouseNames is the lexical section of an engine that reads a backslash
// escape in a string literal and in a quoted name, as ClickHouse does.
func clickHouseNames() *protocol.QueryLexical {
	return &protocol.QueryLexical{BackslashEscapes: true, IdentifierBackslashEscapes: true}
}

func TestQueryLexicalIdentifierEscapes_HappyPath(t *testing.T) {
	t.Parallel()
	t.Run("an engine that states the rule", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(identifierEscapesDescription(clickHouseNames()), nil), qt.IsNil)
	})
	t.Run("a host that lists the feature receives the rule", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(identifierEscapesDescription(clickHouseNames()), provider.TwoWayFeatures())
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical().GetIdentifierBackslashEscapes(), qt.IsTrue)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalIdentifierEscapesFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.QueryLexicalIdentifierEscapesFeature)
	})
	// A host of contract 26.3 writes a backslash in a quoted name as itself
	// and receives the other lexical rules without this one.
	t.Run("a host that does not list the feature receives the other rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(identifierEscapesDescription(clickHouseNames()),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalIdentifierEscapesFeature))
		lexical := negotiated.Engines[0].GetQueryDialect().GetLexical()
		c.Assert(lexical.GetBackslashEscapes(), qt.IsTrue)
		c.Assert(lexical.GetIdentifierBackslashEscapes(), qt.IsFalse)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalFeature)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalIdentifierEscapesFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("a host that does not list the lexical rules receives no identifier rule", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(identifierEscapesDescription(clickHouseNames()),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalFeature))
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalIdentifierEscapesFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("the SDK speaks at least contract 26.4", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.CheckContract(provider.Contract(), &protocol.ContractVersion{Major: 26, Minor: 4}), qt.IsNil)
	})
}

func TestQueryLexicalIdentifierEscapes_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := identifierEscapesDescription(clickHouseNames())
		description.Features = withoutFeature(description.Features, provider.QueryLexicalIdentifierEscapesFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches,
			`.*engine query\.lexical-identifier-escapes requires the provider's`)
	})
	t.Run("the feature without the rule", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(identifierEscapesDescription(postgresLexical()), nil), qt.ErrorMatches,
			`.*engine rows states identifier backslash escapes exactly when it lists query\.lexical-identifier-escapes`)
	})
	t.Run("the rule without the feature", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalDescription(clickHouseNames()), nil), qt.ErrorMatches,
			`.*engine rows states identifier backslash escapes exactly when it lists query\.lexical-identifier-escapes`)
	})
}
