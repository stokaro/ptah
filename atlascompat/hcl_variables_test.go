package atlascompat_test

import (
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
