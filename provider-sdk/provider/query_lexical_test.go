package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// postgresLexical is the lexical section of a PostgreSQL-family engine.
func postgresLexical() *protocol.QueryLexical {
	return &protocol.QueryLexical{EscapeStrings: true, ContinuedStrings: true, UnicodeStrings: true, NestedComments: true}
}

// lexicalDescription is a description whose engine states lexical in its
// query dialect, with the feature listed by the provider and the engine.
func lexicalDescription(lexical *protocol.QueryLexical) *protocol.Description {
	description := dataDescription()
	description.Features = append(description.Features, provider.QueryLexicalFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.QueryLexicalFeature)
	description.Engines[0].QueryDialect = &protocol.QueryDialect{Placeholder: "dollar-numbered", Lexical: lexical}
	return description
}

func TestQueryLexical_HappyPath(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		lexical *protocol.QueryLexical
	}{
		{name: "the PostgreSQL family", lexical: postgresLexical()},
		{name: "MySQL's executable comments and backslashes",
			lexical: &protocol.QueryLexical{BackslashEscapes: true, DashCommentNeedsSpace: true, ExecutableComments: "bang"}},
		{name: "the SQL standard alone", lexical: &protocol.QueryLexical{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(lexicalDescription(test.lexical), nil), qt.IsNil)
		})
	}
	t.Run("a host that lists the feature receives the rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(lexicalDescription(postgresLexical()), provider.TwoWayFeatures())
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical().GetNestedComments(), qt.IsTrue)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	// A host of contract 25.33 reads the engine's text by the standard's rules
	// and receives the query dialect without them.
	t.Run("a host that does not list the feature receives the dialect without the rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(lexicalDescription(postgresLexical()),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalFeature))
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetPlaceholder(), qt.Equals, "dollar-numbered")
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.QueryLexicalFeature)
	})
	// The rules travel inside the query dialect, so a host that asks for the
	// rules and not the dialect receives neither, nor the feature.
	t.Run("a host that does not list the query dialect receives no rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(lexicalDescription(postgresLexical()),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryDialectFeature))
		c.Assert(negotiated.Engines[0].GetQueryDialect(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
}

func TestQueryLexical_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := lexicalDescription(postgresLexical())
		description.Features = withoutFeature(description.Features, provider.QueryLexicalFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, `.*engine query\.lexical requires the provider's`)
	})
	t.Run("the feature without rules", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalDescription(nil), nil), qt.ErrorMatches,
			`.*engine rows states lexical rules exactly when it lists query\.lexical`)
	})
	t.Run("rules without the feature", func(t *testing.T) {
		c := qt.New(t)
		description := lexicalDescription(postgresLexical())
		description.Engines[0].Features = withoutFeature(description.Engines[0].Features, provider.QueryLexicalFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches,
			`.*engine rows states lexical rules exactly when it lists query\.lexical`)
	})
	t.Run("an engine that scans its own SQL", func(t *testing.T) {
		c := qt.New(t)
		description := lexicalDescription(postgresLexical())
		description.Features = append(description.Features, provider.ScanSQLFeature)
		description.Engines[0].Features = append(description.Engines[0].Features, provider.ScanSQLFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, `.*engine rows scans its own SQL and states no lexical rules`)
	})
	t.Run("an executable comment style with a space", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalDescription(&protocol.QueryLexical{ExecutableComments: "m bang"}), nil), qt.ErrorMatches,
			`.*the executable comment style of engine rows is not a word`)
	})
}

// dollarsDescription is a lexical description whose engine also states the
// dollar rules, with QueryLexicalDollarsFeature listed by the provider and the
// engine.
func dollarsDescription(lexical *protocol.QueryLexical) *protocol.Description {
	description := lexicalDescription(lexical)
	description.Features = append(description.Features, provider.QueryLexicalDollarsFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.QueryLexicalDollarsFeature)
	return description
}

func TestQueryLexicalDollars_HappyPath(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		lexical *protocol.QueryLexical
	}{
		{name: "ClickHouse heredocs", lexical: &protocol.QueryLexical{BackslashEscapes: true, HeredocDollarTags: true}},
		{name: "PostgreSQL-family positional parameters",
			lexical: &protocol.QueryLexical{EscapeStrings: true, NestedComments: true, DollarParameters: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(dollarsDescription(test.lexical), nil), qt.IsNil)
		})
	}
	t.Run("a host that lists the feature receives the rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(dollarsDescription(&protocol.QueryLexical{HeredocDollarTags: true, DollarParameters: true}),
			provider.TwoWayFeatures())
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical().GetHeredocDollarTags(), qt.IsTrue)
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical().GetDollarParameters(), qt.IsTrue)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalDollarsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.QueryLexicalDollarsFeature)
	})
	// A host of contract 26.0 reads a dollar quote by the PostgreSQL family's
	// rule and receives the other lexical rules without the dollar ones.
	t.Run("a host that does not list the feature receives the other rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(
			dollarsDescription(&protocol.QueryLexical{NestedComments: true, HeredocDollarTags: true, DollarParameters: true}),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalDollarsFeature))
		lexical := negotiated.Engines[0].GetQueryDialect().GetLexical()
		c.Assert(lexical.GetNestedComments(), qt.IsTrue)
		c.Assert(lexical.GetHeredocDollarTags(), qt.IsFalse)
		c.Assert(lexical.GetDollarParameters(), qt.IsFalse)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalFeature)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalDollarsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("a host that does not list the lexical rules receives no dollar rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(dollarsDescription(&protocol.QueryLexical{DollarParameters: true}),
			withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalFeature))
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalDollarsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("the SDK speaks at least contract 26.1", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.CheckContract(provider.Contract(), &protocol.ContractVersion{Major: 26, Minor: 1}), qt.IsNil)
	})
}

func TestQueryLexicalDollars_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := dollarsDescription(&protocol.QueryLexical{HeredocDollarTags: true})
		description.Features = withoutFeature(description.Features, provider.QueryLexicalDollarsFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, `.*engine query\.lexical-dollars requires the provider's`)
	})
	t.Run("the feature without a dollar rule", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(dollarsDescription(postgresLexical()), nil), qt.ErrorMatches,
			`.*engine rows states a dollar rule exactly when it lists query\.lexical-dollars`)
	})
	t.Run("a heredoc rule without the feature", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalDescription(&protocol.QueryLexical{HeredocDollarTags: true}), nil), qt.ErrorMatches,
			`.*engine rows states a dollar rule exactly when it lists query\.lexical-dollars`)
	})
	t.Run("a parameter rule without the feature", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalDescription(&protocol.QueryLexical{DollarParameters: true}), nil), qt.ErrorMatches,
			`.*engine rows states a dollar rule exactly when it lists query\.lexical-dollars`)
	})
}
