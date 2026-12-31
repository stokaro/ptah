package descriptor_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

// withRounding is a descriptor whose rounding conditions are rounding.
func withRounding(rounding descriptor.Rounding) descriptor.Dialect {
	described := head("alpha")
	described.Rounding = rounding
	return described
}

func TestNewRegistry_Rounding_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		rounding descriptor.Rounding
	}{
		{name: "no condition", rounding: descriptor.Rounding{}},
		{name: "a decimal condition alone", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})"}},
		{name: "both conditions, the cast spellings and the domains", rounding: descriptor.Rounding{
			Decimal:   "{column} <> CAST({column} AS {type})",
			Temporal:  "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})",
			CastTypes: map[string]string{"int": "SIGNED", "timestamp": "DATETIME{args}"},
			Domains:   map[string]string{"datetime": "datetime2(7)"},
		}},
		{name: "a round trip and an array condition", rounding: descriptor.Rounding{
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
			Arrays:    "cardinality(array_remove({column}, NULL)) > 0",
			Domains:   map[string]string{"decimal": "DECIMAL{args}"},
		}},
		{name: "a round trip through wrappers", rounding: descriptor.Rounding{
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
			Wrappers:  []string{"nullable", "lowcardinality"},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			described := withRounding(test.rounding)

			registry, err := descriptor.NewRegistry(described)

			c.Assert(err, qt.IsNil)
			got, found := registry.Lookup("alpha")
			c.Assert(found, qt.IsTrue)
			c.Assert(got.Equal(described), qt.IsTrue)
		})
	}
}

func TestNewRegistry_Rounding_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		rounding descriptor.Rounding
		want     string
	}{
		{
			name:     "a decimal condition with no column",
			rounding: descriptor.Rounding{Decimal: "c <> CAST(c AS {type})"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "c <> CAST(c AS {type})" for a decimal has no {column}`,
		},
		{
			name:     "a decimal condition with no type",
			rounding: descriptor.Rounding{Decimal: "{column} <> ROUND({column})"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "{column} <> ROUND({column})" for a decimal has no {type}`,
		},
		{
			name:     "a temporal condition with no type",
			rounding: descriptor.Rounding{Temporal: "MICROSECOND({column}) <> 0"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "MICROSECOND({column}) <> 0" for a temporal type has no {type}`,
		},
		{
			name:     "a round trip with no held type",
			rounding: descriptor.Rounding{RoundTrip: "{column} <> CAST({column} AS {type})"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "{column} <> CAST({column} AS {type})" for a round trip has no {held}`,
		},
		{
			name:     "a time under a number with no held type",
			rounding: descriptor.Rounding{TimeAndNumber: "{column} <> CAST({column} AS {type})"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "{column} <> CAST({column} AS {type})" for a conversion between a time and a number has no {held}`,
		},
		{
			name:     "an array condition with no column",
			rounding: descriptor.Rounding{RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})", Arrays: "true"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "true" for an array has no {column}`,
		},
		{
			name:     "a code page condition with no column",
			rounding: descriptor.Rounding{CodePage: "1 = 0"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "1 = 0" for a code page has no {column}`,
		},
		{
			name:     "a code page condition with no type",
			rounding: descriptor.Rounding{CodePage: "{column} <> {column} COLLATE {collation}"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "{column} <> {column} COLLATE {collation}" for a code page has no {type}`,
		},
		{
			name:     "a code page condition with no collation",
			rounding: descriptor.Rounding{CodePage: "{column} <> CAST({column} AS {type})"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition "{column} <> CAST({column} AS {type})" for a code page has no {collation}`,
		},
		{
			name:     "an array condition with no round trip",
			rounding: descriptor.Rounding{Arrays: "cardinality({column}) > 0"},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding condition for an array needs a round trip to read its elements`,
		},
		{
			name:     "a cast name in capitals",
			rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})", CastTypes: map[string]string{"INT": "SIGNED"}},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding cast type "INT" -> "SIGNED" needs a lowercase name and a spelling`,
		},
		{
			name:     "a cast name with no spelling",
			rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})", CastTypes: map[string]string{"int": " "}},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding cast type "int" -> " " needs a lowercase name and a spelling`,
		},
		{
			name:     "a domain name in capitals",
			rounding: descriptor.Rounding{Temporal: "{column} <> CAST({column} AS {type})", Domains: map[string]string{"Interval": "interval"}},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding domain "Interval" -> "interval" needs a lowercase name and a spelling`,
		},
		{
			name:     "a wrapper in capitals",
			rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})", Wrappers: []string{"Nullable"}},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding wrapper "Nullable" needs a lowercase name`,
		},
		{
			name:     "a blank wrapper",
			rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})", Wrappers: []string{" "}},
			want:     `invalid dialect descriptor: dialect "alpha": the rounding wrapper " " needs a lowercase name`,
		},
		{
			name: "a catalog name outside the built-in names",
			rounding: descriptor.Rounding{
				Decimal: "{column} <> CAST({column} AS {type})", BuiltIns: []string{"numeric"}, CatalogNames: []string{"float8"},
			},
			want: `invalid dialect descriptor: dialect "alpha": the rounding name "float8" is not one of its built-in names`,
		},
		{
			name: "a synonym outside the built-in names",
			rounding: descriptor.Rounding{
				Decimal: "{column} <> CAST({column} AS {type})", BuiltIns: []string{"numeric"},
				Synonyms: map[string]string{"dec": "numeric"},
			},
			want: `invalid dialect descriptor: dialect "alpha": the rounding name "dec" is not one of its built-in names`,
		},
		{
			name: "a reading, which a descriptor's comparison states instead",
			rounding: descriptor.Rounding{
				RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})", Readings: map[string]string{"float": "float4"},
			},
			want: `invalid dialect descriptor: dialect "alpha": a descriptor states no rounding readings; its comparison's bare ` +
				`types say what its types hold`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			registry, err := descriptor.NewRegistry(withRounding(test.rounding))

			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(registry, qt.IsNil)
		})
	}
}

// TestRounding_Validate_HappyPath accepts conditions that arrive apart from a
// descriptor, as the registry accepts them inside one, and the zero value.
func TestRounding_Validate_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name     string
		rounding descriptor.Rounding
	}{
		{name: "no condition", rounding: descriptor.Rounding{}},
		{name: "a round trip and a decimal condition with built-in names", rounding: descriptor.Rounding{
			Decimal:   "{column} <> CAST({column} AS {type})",
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
			BuiltIns:  []string{"decimal", "real"}, Synonyms: map[string]string{"real precise": "decimal"},
		}},
		{name: "readings of the engine's own names", rounding: descriptor.Rounding{
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
			BuiltIns:  []string{"float", "datetime"}, Readings: map[string]string{"float": "float4", "datetime": "timestamp(0)"},
		}},
		{name: "a temporal condition in the declared type's domain without readings", rounding: descriptor.Rounding{
			Temporal: "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})",
			Domains:  map[string]string{"datetime": "datetime2(7)"},
		}},
		{name: "readings with every condition in the held type", rounding: descriptor.Rounding{
			Decimal:   "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
			Temporal:  "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
			RoundTrip: "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
			Domains:   map[string]string{"decimal": "Decimal{args}"},
			Readings:  map[string]string{"datetime": "timestamp(0)", "timestamp": "timestamp(6)"},
		}},
		{name: "a reading of a name of several words", rounding: descriptor.Rounding{
			RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
			Readings:  map[string]string{"timestamp with time zone": "timestamptz"},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.rounding.Validate(), qt.IsNil)
		})
	}
}

// TestRounding_Validate_FailurePath refuses what the registry refuses inside a
// descriptor, in the same words without the dialect, so a caller that names
// the engine some other way can say whose conditions they are.
func TestRounding_Validate_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		rounding descriptor.Rounding
		want     string
	}{
		{name: "a round trip without its held type", rounding: descriptor.Rounding{RoundTrip: "{column} <> CAST({column} AS {type})"},
			want: `invalid dialect descriptor: the rounding condition "{column} <> CAST({column} AS {type})" for a round trip has no {held}`},
		{name: "a composite without a round trip", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Composites: []string{"tuple"}},
			want: `invalid dialect descriptor: the rounding condition for a composite needs a round trip to read its elements`},
		{name: "a catalog name outside the built-in names", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			BuiltIns: []string{"decimal"}, CatalogNames: []string{"real"}},
			want: `invalid dialect descriptor: the rounding name "real" is not one of its built-in names`},
		{name: "a reading outside the built-in names", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			BuiltIns: []string{"decimal"}, Readings: map[string]string{"float": "float4"}},
			want: `invalid dialect descriptor: the rounding name "float" is not one of its built-in names`},
		{name: "a reading with no spelling", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Readings: map[string]string{"float": " "}},
			want: `invalid dialect descriptor: the rounding reading "float" -> " " needs a lowercase name and a spelling`},
		{name: "a temporal condition in the declared type's domain beside readings", rounding: descriptor.Rounding{
			Temporal:  "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})",
			RoundTrip: "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
			Readings:  map[string]string{"datetime": "timestamp(0)"}},
			want: `invalid dialect descriptor: the rounding condition "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})" ` +
				`for a temporal type compares in {domain}, which with readings may be the type the change converts to; ` +
				`a condition of an engine that states readings compares in {held}`},
		{name: "a round trip that also compares in the domain beside readings", rounding: descriptor.Rounding{
			RoundTrip: "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {held})",
			Readings:  map[string]string{"float": "float4"}},
			want: `invalid dialect descriptor: the rounding condition "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {held})" ` +
				`for a round trip compares in {domain}, which with readings may be the type the change converts to; ` +
				`a condition of an engine that states readings compares in {held}`},
		{name: "a code page condition in the declared type's domain beside readings", rounding: descriptor.Rounding{
			CodePage: "CAST({column} AS {domain}) <> CAST({column} COLLATE {collation} AS {type})",
			Readings: map[string]string{"float": "float4"}},
			want: `invalid dialect descriptor: the rounding condition "CAST({column} AS {domain}) <> CAST({column} COLLATE {collation} AS {type})" ` +
				`for a code page compares in {domain}, which with readings may be the type the change converts to; ` +
				`a condition of an engine that states readings compares in {held}`},
		{name: "a reading named with parentheses", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Readings: map[string]string{"timestamp(3)": "timestamp(3)"}},
			want: `invalid dialect descriptor: the rounding reading "timestamp(3)" names a type with its arguments; ` +
				`a reading names the type alone, which a plan reads without them`},
		{name: "a reading named with brackets", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Readings: map[string]string{"float[]": "float4[]"}},
			want: `invalid dialect descriptor: the rounding reading "float[]" names a type with its arguments; ` +
				`a reading names the type alone, which a plan reads without them`},
		{name: "a reading named with angle brackets", rounding: descriptor.Rounding{Decimal: "{column} <> CAST({column} AS {type})",
			Readings: map[string]string{"optional<float>": "float4"}},
			want: `invalid dialect descriptor: the rounding reading "optional<float>" names a type with its arguments; ` +
				`a reading names the type alone, which a plan reads without them`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := test.rounding.Validate()
			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
		})
	}
}
