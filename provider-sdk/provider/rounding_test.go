package provider_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// roundingDescription is a description whose engine states rounding, with
// RoundingFeature listed by the provider and the engine.
func roundingDescription(rounding *protocol.EngineRounding) *protocol.Description {
	description := dataDescription()
	description.Features = append(description.Features, provider.RoundingFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingFeature)
	description.Engines[0].Rounding = rounding
	return description
}

// yqlRounding is the rounding of an engine that reads a narrowing with a
// round trip through CAST, as YQL does, with the names its types take.
func yqlRounding() *protocol.EngineRounding {
	return &protocol.EngineRounding{
		Decimal:   "{column} != CAST({column} AS {type})",
		Temporal:  "CAST({column} AS {domain}) != CAST({column} AS {type})",
		RoundTrip: "{column} != CAST(CAST({column} AS {type}) AS {held})",
		Arrays:    "ListHasItems(ListFilter({column}, ($x) -> ($x IS NOT NULL)))",
		CastTypes: map[string]string{"decimal": "Decimal{args}"},
		Domains:   map[string]string{"int32": "Int64", "datetime64": "Timestamp64"},
		Wrappers:  []string{"optional"},
		Composites: []string{
			"tuple", "struct",
		},
		Synonyms:     map[string]string{"double precision": "double"},
		BuiltIns:     []string{"decimal", "double", "int32", "int64", "datetime64", "timestamp64", "optional", "tuple", "struct"},
		CatalogNames: []string{"decimal"},
	}
}

func TestRounding_HappyPath(t *testing.T) {
	t.Parallel()
	t.Run("an engine that states its rounding conditions", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(roundingDescription(yqlRounding()), nil), qt.IsNil)
	})
	t.Run("an engine that states one condition", func(t *testing.T) {
		c := qt.New(t)
		rounding := &protocol.EngineRounding{Decimal: "{column} != CAST({column} AS {type})"}
		c.Assert(provider.ValidateDescription(roundingDescription(rounding), nil), qt.IsNil)
	})
	t.Run("a host that lists the feature receives the conditions", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(roundingDescription(yqlRounding()), provider.TwoWayFeatures())
		c.Assert(negotiated.Engines[0].GetRounding().GetRoundTrip(), qt.Equals, yqlRounding().GetRoundTrip())
		c.Assert(negotiated.Engines[0].GetRounding().GetCastTypes(), qt.DeepEquals, yqlRounding().GetCastTypes())
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.RoundingFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.RoundingFeature)
	})
	// A host of contract 26.4 plans a rounding change of a provider's engine
	// only where the request to round was made, and receives neither the
	// conditions nor the feature.
	t.Run("a host that does not list the feature receives no conditions", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(roundingDescription(yqlRounding()),
			withoutFeature(provider.TwoWayFeatures(), provider.RoundingFeature))
		c.Assert(negotiated.Engines[0].GetRounding(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.RoundingFeature)
		c.Assert(negotiated.Features, qt.Not(qt.Contains), provider.RoundingFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("the SDK speaks at least contract 26.5", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.CheckContract(provider.Contract(), &protocol.ContractVersion{Major: 26, Minor: 5}), qt.IsNil)
	})
}

func TestRounding_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := roundingDescription(yqlRounding())
		description.Features = withoutFeature(description.Features, provider.RoundingFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, `.*engine engine\.rounding requires the provider's`)
	})
	t.Run("the feature without conditions", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(roundingDescription(nil), nil), qt.ErrorMatches,
			`.*engine rows states rounding conditions exactly when it lists engine\.rounding`)
	})
	t.Run("conditions without the feature", func(t *testing.T) {
		c := qt.New(t)
		description := roundingDescription(yqlRounding())
		description.Engines[0].Features = withoutFeature(description.Engines[0].Features, provider.RoundingFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches,
			`.*engine rows states rounding conditions exactly when it lists engine\.rounding`)
	})
	const decimal, roundTrip = "{column} != CAST({column} AS {type})", "{column} != CAST(CAST({column} AS {type}) AS {held})"
	for _, test := range []struct {
		name     string
		rounding *protocol.EngineRounding
		wantErr  string
	}{
		{
			name:     "no condition",
			rounding: &protocol.EngineRounding{CastTypes: map[string]string{"decimal": "Decimal{args}"}},
			wantErr:  `.*the rounding of engine rows states no condition`,
		},
		{
			name:     "a decimal condition without the type",
			rounding: &protocol.EngineRounding{Decimal: "{column} != {column}"},
			wantErr:  `.*the rounding condition for a decimal of engine rows has no \{type\}`,
		},
		{
			name:     "a temporal condition without the column",
			rounding: &protocol.EngineRounding{Temporal: "CAST(x AS {type}) != x"},
			wantErr:  `.*the rounding condition for a temporal type of engine rows has no \{column\}`,
		},
		{
			name:     "a round trip without the held type",
			rounding: &protocol.EngineRounding{RoundTrip: decimal},
			wantErr:  `.*the rounding condition for a round trip of engine rows has no \{held\}`,
		},
		{
			name:     "an array condition without the column",
			rounding: &protocol.EngineRounding{RoundTrip: roundTrip, Arrays: "true"},
			wantErr:  `.*the rounding condition for an array of engine rows has no \{column\}`,
		},
		{
			name:     "a condition on two lines",
			rounding: &protocol.EngineRounding{Decimal: "{column} !=\nCAST({column} AS {type})"},
			wantErr:  `.*the rounding condition for a decimal of engine rows is not one line of text`,
		},
		{
			name:     "a condition longer than a host reads",
			rounding: &protocol.EngineRounding{Decimal: decimal + strings.Repeat(" ", 512) + "OR FALSE"},
			wantErr:  `.*the rounding condition for a decimal of engine rows is not one line of text`,
		},
		{
			name:     "an array without a round trip",
			rounding: &protocol.EngineRounding{Decimal: decimal, Arrays: "ListHasItems({column})"},
			wantErr:  `.*the rounding of engine rows reads an array with no round trip to read its elements`,
		},
		{
			name:     "a composite without a round trip",
			rounding: &protocol.EngineRounding{Decimal: decimal, Composites: []string{"tuple"}},
			wantErr:  `.*the rounding of engine rows reads a composite with no round trip to read its elements`,
		},
		{
			name:     "a cast type in uppercase",
			rounding: &protocol.EngineRounding{Decimal: decimal, CastTypes: map[string]string{"Decimal": "Decimal{args}"}},
			wantErr:  `.*the rounding cast type "Decimal" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a domain without a spelling",
			rounding: &protocol.EngineRounding{Decimal: decimal, Domains: map[string]string{"int32": ""}},
			wantErr:  `.*the rounding domain "int32" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a synonym spelled on two lines",
			rounding: &protocol.EngineRounding{Decimal: decimal, Synonyms: map[string]string{"fixed": "dec\nimal"}},
			wantErr:  `.*the rounding synonym "fixed" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a wrapper in uppercase",
			rounding: &protocol.EngineRounding{Decimal: decimal, Wrappers: []string{"Optional"}},
			wantErr:  `.*the rounding wrapper "Optional" of engine rows needs a lowercase name`,
		},
		{
			name:     "an empty built-in name",
			rounding: &protocol.EngineRounding{Decimal: decimal, BuiltIns: []string{""}},
			wantErr:  `.*the rounding built-in name "" of engine rows needs a lowercase name`,
		},
		{
			name:     "a catalog name that is not a built-in name",
			rounding: &protocol.EngineRounding{Decimal: decimal, BuiltIns: []string{"decimal"}, CatalogNames: []string{"float8"}},
			wantErr:  `.*the rounding name "float8" of engine rows is not one of its built-in names`,
		},
		{
			name: "a synonym that is not a built-in name",
			rounding: &protocol.EngineRounding{
				Decimal: decimal, BuiltIns: []string{"decimal"}, Synonyms: map[string]string{"fixed": "decimal"},
			},
			wantErr: `.*the rounding name "fixed" of engine rows is not one of its built-in names`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(roundingDescription(test.rounding), nil), qt.ErrorMatches, test.wantErr)
		})
	}
}
