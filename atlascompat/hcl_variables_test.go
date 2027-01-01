package atlascompat_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
)

func TestParseAtlasHCLWithDecodedVariables(t *testing.T) {
	for _, tc := range []struct{ name, decl string }{
		{"required", ""}, {"override", `default = "dev"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlascompat.ParseAtlasHCLWithOptions(t.Context(), []byte(`variable "tenant" {
 type = string
 `+tc.decl+`
}
table "t" {
 column "id" {
 type = text
 default = var.tenant
 }
}`), "input.hcl", atlascompat.ParseHCLOptions{Variables: map[string]string{"tenant": "acme,east"}})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields[0].Default, qt.Equals, "acme,east")
		})
	}
}

// A value reaches the schema character for character. cty would write the
// letter and the accent as one character, which names another object.
func TestParseAtlasHCLKeepsTheCharactersOfAVariable(t *testing.T) {
	for _, value := range []string{"cafe\u0301", "\u212b", "\u0301x", "a\ufdd0b", "line\r\nend"} {
		t.Run(strconv.QuoteToASCII(value), func(t *testing.T) {
			c := qt.New(t)

			db, err := atlascompat.ParseAtlasHCLWithOptions(t.Context(), []byte(`variable "tenant" {
 type = string
}
table "t" {
 column "id" {
 type = text
 default = var.tenant
 }
}`), "input.hcl", atlascompat.ParseHCLOptions{Variables: map[string]string{"tenant": value}})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields[0].Default, qt.Equals, value)
		})
	}
}
