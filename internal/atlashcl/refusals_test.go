package atlashcl_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/atlashcl"
)

// An unselected owner set says nothing about the document.
func TestParseWithOptions_AnUnselectedOwnerSetIsNoParseError(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.ParseWithOptions(c.Context(), []byte("bogus {"), "a.hcl", atlashcl.Options{})

	c.Assert(err, qt.ErrorIs, hclext.ErrUnselected)
	var refusal *ptaherr.ParseError
	c.Assert(err, qt.Not(qt.ErrorAs), &refusal)
}

// The positions of every kind of refusal the document's own expressions raise
// before a block is read.
func TestParse_ExpressionRefusalsArePositioned(t *testing.T) {
	tests := []struct {
		name, document        string
		wantErr, wantParseErr string
	}{
		{name: "a call that fails", document: "locals {\n  a = lowr(\"x\")\n}\n",
			wantErr:      `parse HCL schema: local "a": a\.hcl:2,7-11: Call to unknown function; .*`,
			wantParseErr: `a\.hcl:2:7: local "a": Call to unknown function; .*`},
		{name: "locals in a circle", document: "locals {\n  a = local.b\n  b = local.a\n}\n",
			wantErr:      `parse HCL schema: local dependency cycle: a -> b -> a`,
			wantParseErr: `a\.hcl:2:3: local dependency cycle: a -> b -> a`},
		{name: "a default that fails", document: "variable \"v\" {\n  type = string\n  default = lowr(\"x\")\n}\n",
			wantErr:      `parse HCL schema: variable "v" default: a\.hcl:3,13-17: Call to unknown function; .*`,
			wantParseErr: `a\.hcl:3:13: variable "v" default: Call to unknown function; .*`},
		{name: "a value no rule accepts", document: "variable \"v\" {\n  type = string\n  default = \"x\"\n  validation {\n    condition = false\n    error_message = \"no\"\n  }\n}\n",
			wantErr:      `variable "v" validation at a\.hcl:4,3-13: no`,
			wantParseErr: `a\.hcl:4:3: variable "v" validation: no`},
		{name: "raw SQL of two arguments", document: "table \"t\" {\n  comment = sql(\"a\", \"b\")\n}\n",
			wantErr:      `parse HCL schema at a\.hcl:2,13-26: attribute "comment": sql\(\) takes exactly one string argument, got 2`,
			wantParseErr: `a\.hcl:2:13: attribute "comment": sql\(\) takes exactly one string argument, got 2`},
		{name: "a for_each that is no collection", document: "table \"t\" {\n  dynamic \"column\" {\n    for_each = 1\n    content {}\n  }\n}\n",
			wantErr:      `dynamic for_each at a\.hcl:3,5-17 must be a list, set, map or object`,
			wantParseErr: `a\.hcl:3:5: dynamic for_each must be a list, set, map or object`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := atlashcl.Parse(c.Context(), []byte(test.document), "a.hcl")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal, qt.ErrorMatches, test.wantParseErr)
		})
	}
}

// The names several files of one document declare are read before any file is,
// so a refusal there is typed the same way and names its file.
func TestReadDocumentNames_RefusalsArePositioned(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	first, second := filepath.Join(dir, "a.hcl"), filepath.Join(dir, "b.hcl")
	c.Assert(os.WriteFile(first, []byte("schema \"s\" { name = \"one\" }\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(second, []byte("\nschema \"s\" { name = \"two\" }\n"), 0o600), qt.IsNil)

	_, err := atlashcl.ReadDocumentNames(c.Context(), []string{first, second}, atlashcl.Options{})

	var refusal *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &refusal)
	c.Assert(refusal.File, qt.Equals, second)
	c.Assert(refusal.Line, qt.Equals, 2)
	c.Assert(refusal, qt.ErrorMatches, `the schema blocks labeled "s" declare two names: "one" and "two"`)
}
