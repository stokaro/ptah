package atlashcl_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/internal/atlashcl"
)

// meterDecoder records what the frontend hands it and declares nothing for
// each claim.
type meterDecoder struct{ requests *[]hclext.Request }

func (d meterDecoder) DecodeHCL(_ context.Context, request hclext.Request) (hclext.Result, error) {
	*d.requests = append(*d.requests, request)
	return hclext.Result{Declarations: make([]hclext.Declaration, len(request.Claims))}, nil
}

// meterOwners registers the owner example.org/custom, whose `meter` block
// reads its capacity as a number, and whose `limit` child does too.
func meterOwners(requests *[]hclext.Request) hclext.Set {
	return must.Must(engine.New(engine.Provider{
		ID:     "example.org/custom",
		Codecs: []schemaext.Codec{gadgetCodec()},
		HCL: []hclext.Extension{{
			Owner: "example.org/custom",
			Kinds: []schemaext.Kind{gadgetKind},
			Blocks: []hclext.Block{{Site: hclext.TopLevel, Type: "meter", Naming: hclext.SchemaAndName,
				Attributes: []hclext.Attribute{{Name: "capacity", Kind: hclext.Number}},
				Children:   []hclext.Child{{Type: "limit", Attributes: []hclext.Attribute{{Name: "value", Kind: hclext.Number}}}}}},
			Decoder: meterDecoder{requests: requests},
		}},
	})).HCL()
}

// TestParseWithOptions_HappyPath_ReadsANumberAsItsExactDecimalText reads a
// number attribute as the decimal text of the number it evaluates to, whatever
// the document spelled: an exponent, a fraction, a sign, a variable or an
// arithmetic expression. A null reads as an absent attribute.
func TestParseWithOptions_HappyPath_ReadsANumberAsItsExactDecimalText(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  map[string]hclext.Value
	}{
		{name: "digits", value: `1000`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "1000"}}},
		{name: "an exponent", value: `1e6`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "1000000"}}},
		{name: "a negative fraction", value: `-2.5`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "-2.5"}}},
		{name: "a decimal fraction a double cannot hold", value: `0.1`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "0.1"}}},
		{name: "a variable", value: `var.size`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "64"}}},
		{name: "an expression", value: `var.size * 2`, want: map[string]hclext.Value{"capacity": {Kind: hclext.Number, Text: "128"}}},
		{name: "a null", value: `null`, want: make(map[string]hclext.Value)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var requests []hclext.Request
			document := "variable \"size\" {\n  type = number\n  default = 64\n}\n\nmeter \"app\" \"m\" {\n  capacity = " + test.value + "\n}\n"

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "schema.hcl", atlashcl.Options{HCL: meterOwners(&requests)})

			c.Assert(err, qt.IsNil)
			c.Assert(db, qt.IsNotNil)
			c.Assert(requests, qt.HasLen, 1)
			c.Assert(requests[0].Claims[0].Attributes, qt.DeepEquals, test.want)
		})
	}
}

// TestParseWithOptions_HappyPath_ReadsAChildsNumber reads a number attribute of
// a child block as it reads one of the block.
func TestParseWithOptions_HappyPath_ReadsAChildsNumber(t *testing.T) {
	c := qt.New(t)
	var requests []hclext.Request
	document := "meter \"app\" \"m\" {\n  limit \"low\" {\n    value = 25e-1\n  }\n}\n"

	_, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "schema.hcl", atlashcl.Options{HCL: meterOwners(&requests)})

	c.Assert(err, qt.IsNil)
	c.Assert(requests[0].Claims[0].Children, qt.HasLen, 1)
	c.Assert(requests[0].Claims[0].Children[0].Attributes, qt.DeepEquals, map[string]hclext.Value{"value": {Kind: hclext.Number, Text: "2.5"}})
}

// TestParseWithOptions_FailurePath_RefusesANumberAttributeThatIsNoNumber
// refuses a value of a number attribute that is not a number, positioned at
// the attribute, rather than handing the owner text where the author had to
// write a number. A string of digits is refused too: it is text.
func TestParseWithOptions_FailurePath_RefusesANumberAttributeThatIsNoNumber(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "a string of digits", value: `"1000"`},
		{name: "a word", value: `"large"`},
		{name: "a bool", value: `true`},
		{name: "a list", value: `[1]`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var requests []hclext.Request

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte("meter \"app\" \"m\" {\n  capacity = "+test.value+"\n}\n"), "schema.hcl",
				atlashcl.Options{HCL: meterOwners(&requests)})

			c.Assert(err, qt.ErrorMatches, `parse HCL schema at schema\.hcl:2,3-11: meter attribute "capacity" must be a number`)
			c.Assert(db, qt.IsNil)
			c.Assert(requests, qt.HasLen, 0)
		})
	}
}
