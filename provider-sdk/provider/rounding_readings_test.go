package provider_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// readingsDescription is a rounding description whose engine also states
// readings, with RoundingReadingsFeature listed by the provider and the
// engine.
func readingsDescription(rounding *protocol.EngineRounding) *protocol.Description {
	description := roundingDescription(rounding)
	description.Features = append(description.Features, provider.RoundingReadingsFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingReadingsFeature)
	return description
}

// ydbReadings is the rounding of an engine whose bare float holds 32 bits and
// whose datetime keeps whole seconds, as YDB's do, with the readings that say
// so among its built-in names, and a temporal condition in the type the
// column holds, since beside readings no condition compares in {domain}.
func ydbReadings() *protocol.EngineRounding {
	rounding := yqlRounding()
	rounding.Temporal = "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})"
	rounding.Readings = map[string]string{
		"float": "float4", "double": "float8", "datetime": "timestamp(0)", "timestamp": "timestamp(6)",
		"utf8": "text", "string": "bytea",
	}
	rounding.BuiltIns = append(rounding.BuiltIns, "float", "datetime", "timestamp", "utf8", "string")
	return rounding
}

func TestRoundingReadings_HappyPath(t *testing.T) {
	t.Parallel()
	t.Run("an engine that states readings", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(readingsDescription(ydbReadings()), nil), qt.IsNil)
	})
	t.Run("an engine that lists no built-in names reads any lowercase name", func(t *testing.T) {
		c := qt.New(t)
		rounding := &protocol.EngineRounding{
			Decimal: "{column} != CAST({column} AS {type})", Readings: map[string]string{"float": "float4"},
		}
		c.Assert(provider.ValidateDescription(readingsDescription(rounding), nil), qt.IsNil)
	})
	t.Run("a host that lists the feature receives the readings", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(readingsDescription(ydbReadings()), provider.TwoWayFeatures())
		c.Assert(negotiated.Engines[0].GetRounding().GetReadings(), qt.DeepEquals, ydbReadings().GetReadings())
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.RoundingReadingsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.RoundingReadingsFeature)
	})
	t.Run("the readings cross the wire", func(t *testing.T) {
		c := qt.New(t)
		sent := provider.NegotiatedDescription(readingsDescription(ydbReadings()), provider.TwoWayFeatures())
		wire, err := proto.Marshal(sent)
		c.Assert(err, qt.IsNil)
		received := &protocol.Description{}
		c.Assert(proto.Unmarshal(wire, received), qt.IsNil)
		c.Assert(received.Engines[0].GetRounding().GetReadings(), qt.DeepEquals, ydbReadings().GetReadings())
		c.Assert(provider.ValidateDescription(received, nil), qt.IsNil)
	})
	// A host of contract 26.5 reads each type as it is spelled and receives
	// the conditions without the readings.
	t.Run("a host that does not list the feature receives the conditions", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(readingsDescription(ydbReadings()),
			withoutFeature(provider.TwoWayFeatures(), provider.RoundingReadingsFeature))
		rounding := negotiated.Engines[0].GetRounding()
		c.Assert(rounding.GetRoundTrip(), qt.Equals, ydbReadings().GetRoundTrip())
		c.Assert(rounding.GetReadings(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.RoundingFeature)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.RoundingReadingsFeature)
		c.Assert(negotiated.Features, qt.Not(qt.Contains), provider.RoundingReadingsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("a host that does not list the conditions receives no readings", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(readingsDescription(ydbReadings()),
			withoutFeature(provider.TwoWayFeatures(), provider.RoundingFeature))
		c.Assert(negotiated.Engines[0].GetRounding(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.RoundingReadingsFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("the SDK speaks at least contract 26.6", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.CheckContract(provider.Contract(), &protocol.ContractVersion{Major: 26, Minor: 6}), qt.IsNil)
	})
}

func TestRoundingReadings_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := readingsDescription(ydbReadings())
		description.Features = withoutFeature(description.Features, provider.RoundingReadingsFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches,
			`.*engine engine\.rounding-readings requires the provider's`)
	})
	t.Run("the feature without readings", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(readingsDescription(yqlRounding()), nil), qt.ErrorMatches,
			`.*engine rows states rounding readings exactly when it lists engine\.rounding-readings`)
	})
	t.Run("readings without the feature", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(roundingDescription(ydbReadings()), nil), qt.ErrorMatches,
			`.*engine rows states rounding readings exactly when it lists engine\.rounding-readings`)
	})
	t.Run("the feature on an engine that states no rounding", func(t *testing.T) {
		c := qt.New(t)
		description := dataDescription()
		description.Features = append(description.Features, provider.RoundingReadingsFeature)
		description.Engines[0].Features = append(description.Engines[0].Features, provider.RoundingReadingsFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches,
			`.*engine rows states rounding readings exactly when it lists engine\.rounding-readings`)
	})
	const decimal = "{column} != CAST({column} AS {type})"
	for _, test := range []struct {
		name     string
		readings map[string]string
		builtIns []string
		temporal string
		wantErr  string
	}{
		{
			name:     "a name in uppercase",
			readings: map[string]string{"Float": "float4"},
			wantErr:  `.*the rounding reading "Float" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "an empty name",
			readings: map[string]string{"": "float4"},
			wantErr:  `.*the rounding reading "" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a reading without a spelling",
			readings: map[string]string{"float": ""},
			wantErr:  `.*the rounding reading "float" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a spelling on two lines",
			readings: map[string]string{"datetime": "timestamp\n(0)"},
			wantErr:  `.*the rounding reading "datetime" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a spelling with a control character",
			readings: map[string]string{"float": "float\x004"},
			wantErr:  `.*the rounding reading "float" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a spelling longer than a host reads",
			readings: map[string]string{"float": "float4" + strings.Repeat(" ", 512) + "x"},
			wantErr:  `.*the rounding reading "float" of engine rows needs a lowercase name and one line of spelling`,
		},
		{
			name:     "a temporal condition in the declared type's domain",
			readings: map[string]string{"datetime": "timestamp(0)"},
			temporal: "CAST({column} AS {domain}) != CAST(CAST({column} AS {type}) AS {domain})",
			wantErr: `.*the rounding condition for a temporal type of engine rows compares in \{domain\} beside readings; ` +
				`a condition of an engine that states readings compares in \{held\}`,
		},
		{
			name:     "a name with parentheses",
			readings: map[string]string{"timestamp(3)": "timestamp(3)"},
			wantErr:  `.*the rounding reading "timestamp\(3\)" of engine rows names a type with its arguments; a reading names the type alone`,
		},
		{
			name:     "a name with angle brackets",
			readings: map[string]string{"optional<float>": "float4"},
			wantErr:  `.*the rounding reading "optional<float>" of engine rows names a type with its arguments; a reading names the type alone`,
		},
		{
			name:     "a name that is not a built-in name",
			readings: map[string]string{"float": "float4"},
			builtIns: []string{"decimal"},
			wantErr:  `.*the rounding name "float" of engine rows is not one of its built-in names`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			rounding := &protocol.EngineRounding{Decimal: decimal, Temporal: test.temporal, Readings: test.readings, BuiltIns: test.builtIns}
			c.Assert(provider.ValidateDescription(readingsDescription(rounding), nil), qt.ErrorMatches, test.wantErr)
		})
	}
}
