package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
	"ptah.run/internal/atlashcl"
)

func columnAttributeOwners(requests *[]hclext.Request, attribute string) hclext.Set {
	return must.Must(engine.New(engine.Provider{ID: "example.org/custom", Codecs: []schemaext.Codec{gadgetCodec()},
		HCL: []hclext.Extension{{Owner: "example.org/custom", Kinds: []schemaext.Kind{gadgetKind},
			Blocks:  []hclext.Block{{Site: hclext.ColumnAttributes, Type: "column", Attributes: []hclext.Attribute{{Name: attribute, Kind: hclext.Bool}}}},
			Decoder: tableAttributeDecoder{requests: requests}}},
	})).HCL()
}

// Every column is claimed with its name and its table, whether or not it
// writes the owner's attribute, and the facets the owner returns attach to
// that column alone: equal column names in two tables stay apart.
func TestParse_ColumnAttributesAttachToTheDeclaredColumn(t *testing.T) {
	c := qt.New(t)
	var requests []hclext.Request

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`table "a" {
 column "v" {
  type = int
  cache_hint = true
 }
 column "plain" { type = int }
}
table "b" {
 column "v" {
  type = int
  cache_hint = false
 }
}
`), "schema.hcl", atlashcl.Options{HCL: columnAttributeOwners(&requests, "cache_hint")})

	c.Assert(err, qt.IsNil)
	c.Assert(requests, qt.DeepEquals, []hclext.Request{{Claims: []hclext.Claim{
		{Site: hclext.ColumnAttributes, Block: "column", Name: "v", Attributes: map[string]hclext.Value{"cache_hint": {Kind: hclext.Bool, Bool: true}},
			At: "schema.hcl:2", Table: &hclext.Table{Name: "a", Struct: "a"}},
		{Site: hclext.ColumnAttributes, Block: "column", Name: "plain", Attributes: make(map[string]hclext.Value),
			At: "schema.hcl:6", Table: &hclext.Table{Name: "a", Struct: "a"}},
		{Site: hclext.ColumnAttributes, Block: "column", Name: "v", Attributes: map[string]hclext.Value{"cache_hint": {Kind: hclext.Bool, Bool: false}},
			At: "schema.hcl:9", Table: &hclext.Table{Name: "b", Struct: "b"}},
	}}})
	c.Assert(db.Fields, qt.HasLen, 3)
	first, found, err := schemaext.FacetAs[*gadget](db.Fields[0].Facets, gadgetKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(first.Size, qt.Equals, "true")
	c.Assert(db.Fields[1].Facets.IsZero(), qt.IsTrue)
	third, found, err := schemaext.FacetAs[*gadget](db.Fields[2].Facets, gadgetKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(third.Size, qt.Equals, "false")
}

// An owner attribute named as one of the reader's own column attributes is
// refused: the column would read it twice.
func TestParse_ColumnAttributesCannotReplaceNativeValues(t *testing.T) {
	c := qt.New(t)
	var requests []hclext.Request

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte("table \"t\" {\n column \"v\" { type = int }\n}\n"), "schema.hcl",
		atlashcl.Options{HCL: columnAttributeOwners(&requests, "comment")})

	c.Assert(err, qt.ErrorMatches, `(?s).*owner attribute "comment" conflicts with a column attribute.*`)
	c.Assert(db, qt.IsNil)
	c.Assert(requests, qt.HasLen, 0)
}

// Without the owner, its attribute is an unknown name of the column, refused
// as every other one is.
func TestParse_ColumnAttributesNeedTheirOwner(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), []byte("table \"t\" {\n column \"v\" {\n  type = int\n  cache_hint = true\n }\n}\n"), "schema.hcl",
		atlashcl.Options{HCL: hclext.None()})

	c.Assert(err, qt.ErrorMatches, `(?s).*unsupported column attribute "cache_hint".*`)
	c.Assert(db, qt.IsNil)
}
