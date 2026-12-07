package oraclephysical_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/oraclephysical"
)

// TestCodecs_HappyPath round-trips both representations, the change and the
// operation through their codecs, and checks that a clone is independent.
func TestCodecs_HappyPath(t *testing.T) {
	codecs := append(oraclephysical.Codecs(), oraclephysical.ChangeCodec(), oraclephysical.OperationCodec())
	wire := map[schemaext.Representation]string{
		schemaext.Desired:   `{"pctfree":20,"initrans":4}`,
		schemaext.Observed:  `{"pctfree":0,"initrans":255}`,
		schemaext.Change:    `{"before":{"pctfree":10,"initrans":1},"after":{"pctfree":99,"initrans":4}}`,
		schemaext.Operation: `{"index":"pa_i","change":{"before":{"pctfree":10,"initrans":2},"after":{"pctfree":15,"initrans":3}}}`,
	}
	for _, codec := range codecs {
		t.Run(string(codec.Representation), func(t *testing.T) {
			c := qt.New(t)
			value, err := codec.Decode(json.RawMessage(wire[codec.Representation]))
			c.Assert(err, qt.IsNil)
			encoded, err := codec.Encode(value)
			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, wire[codec.Representation])
			copied, err := codec.Clone(value)
			c.Assert(err, qt.IsNil)
			c.Assert(copied, qt.DeepEquals, value)
			c.Assert(copied, qt.Not(qt.Equals), value)
		})
	}
}

// TestCodecs_FailurePath refuses null, a missing or unknown key, a duplicate
// key, a value of the wrong type and a value outside Oracle's bounds.
func TestCodecs_FailurePath(t *testing.T) {
	for _, codec := range oraclephysical.Codecs() {
		for _, text := range []string{
			`null`, `{}`, `{"pctfree":20}`, `{"pctfree":20,"initrans":4,"maxtrans":255}`,
			`{"pctfree":20,"pctfree":20,"initrans":4}`, `{"pctfree":"20","initrans":4}`,
			`{"pctfree":100,"initrans":4}`, `{"pctfree":-1,"initrans":4}`, `{"pctfree":20,"initrans":0}`, `{"pctfree":20,"initrans":256}`,
		} {
			t.Run(string(codec.Representation)+text, func(t *testing.T) {
				c := qt.New(t)
				value, err := codec.Decode(json.RawMessage(text))
				c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
				c.Assert(value, qt.IsNil)
			})
		}
	}
}

// TestChangeCodec_FailurePath refuses a change between equal attributes, a
// change missing an operand, and an operation naming an empty index.
func TestChangeCodec_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		codec schemaext.Codec
		text  string
	}{
		{name: "equal operands", codec: oraclephysical.ChangeCodec(),
			text: `{"before":{"pctfree":10,"initrans":1},"after":{"pctfree":10,"initrans":1}}`},
		{name: "no before", codec: oraclephysical.ChangeCodec(), text: `{"after":{"pctfree":10,"initrans":1}}`},
		{name: "an operand out of range", codec: oraclephysical.ChangeCodec(),
			text: `{"before":{"pctfree":10,"initrans":1},"after":{"pctfree":10,"initrans":0}}`},
		{name: "an empty index", codec: oraclephysical.OperationCodec(),
			text: `{"index":"","change":{"before":{"pctfree":10,"initrans":2},"after":{"pctfree":15,"initrans":3}}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			value, err := test.codec.Decode(json.RawMessage(test.text))
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(value, qt.IsNil)
		})
	}
}

// TestChange_Reverse swaps the operands.
func TestChange_Reverse(t *testing.T) {
	c := qt.New(t)
	change := &oraclephysical.Change{Before: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}, After: oraclephysical.Attributes{PctFree: 20, IniTrans: 4}}
	inverse, err := change.Reverse()
	c.Assert(err, qt.IsNil)
	c.Assert(inverse, qt.DeepEquals, &oraclephysical.Change{Before: change.After, After: change.Before})
}

// TestWith_LeavesOutTheDefaults adds nothing for the attributes a server
// gives an object that states none, so a source that writes them and one
// that does not hold the same facets.
func TestWith_LeavesOutTheDefaults(t *testing.T) {
	tests := []struct {
		name       string
		kind       objectidentity.Kind
		attributes oraclephysical.Attributes
		want       []schemaext.Kind
	}{
		{name: "table defaults", kind: objectidentity.KindTable, attributes: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}},
		{name: "index defaults", kind: objectidentity.KindIndex, attributes: oraclephysical.Attributes{PctFree: 10, IniTrans: 2}},
		{name: "a table with the index defaults", kind: objectidentity.KindTable, attributes: oraclephysical.Attributes{PctFree: 10, IniTrans: 2},
			want: []schemaext.Kind{oraclephysical.Kind}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, err := oraclephysical.With(schemaext.Facets{}, test.kind, test.attributes)
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Kinds(), qt.DeepEquals, test.want)
			observed, err := oraclephysical.WithObserved(schemaext.Facets{}, test.kind, test.attributes)
			c.Assert(err, qt.IsNil)
			c.Assert(observed.Kinds(), qt.DeepEquals, test.want)
		})
	}
}
