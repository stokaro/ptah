package atlascompat_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
	"ptah.run/core/ptaherr"
)

// A refused HCL document is a [ptaherr.ParseError] with the position the
// reader knows. The error's own text stays the reader's sentence, and the
// ParseError states the position once.
func TestParseAtlasHCL_RefusalsArePositioned(t *testing.T) {
	tests := []struct {
		name, document        string
		wantErr, wantParseErr string
		line, column, offset  int
	}{
		{
			name: "an unknown attribute", document: "table \"t\" {\n  bogus = 1\n}\n",
			wantErr:      `parse HCL schema at a\.hcl:1,1-6: unsupported table attribute "bogus"`,
			wantParseErr: `a\.hcl:1:1: unsupported table attribute "bogus"`, line: 1, column: 1,
		},
		{
			name: "invalid HCL", document: "schema \"main\" {\n",
			wantErr:      `parse HCL schema: a\.hcl:1,15-16: Unclosed configuration block; .*`,
			wantParseErr: `a\.hcl:1:15: Unclosed configuration block; .*`, line: 1, column: 15, offset: 14,
		},
		{
			name: "a column counted in characters", document: "table \"e\u0301\" { comment = var.x }\n",
			wantErr:      `parse HCL schema at a\.hcl:1,23-26: unknown variable "var"`,
			wantParseErr: `a\.hcl:1:24: unknown variable "var"`, line: 1, column: 24, offset: 24,
		},
		{
			name: "a variable without a type", document: "variable \"v\" {}\n",
			wantErr:      `parse HCL schema at a\.hcl:1,1-9: variable "v" requires a type`,
			wantParseErr: `a\.hcl:1:1: variable "v" requires a type`, line: 1, column: 1,
		},
		{
			name: "a default of another type", document: "variable \"v\" {\n  type    = int\n  default = \"x\"\n}\n",
			wantErr:      `variable "v": a number is required`,
			wantParseErr: `a\.hcl:3:13: a number is required`, line: 3, column: 13, offset: 43,
		},
		{
			name: "a name nothing binds", document: "table \"t\" {\n  comment = var.x\n}\n",
			wantErr:      `parse HCL schema at a\.hcl:2,13-16: unknown variable "var"`,
			wantParseErr: `a\.hcl:2:13: unknown variable "var"`, line: 2, column: 13, offset: 24,
		},
		{
			name: "an atlas.hcl project file", document: "env \"local\" {}\n",
			wantErr:      `cannot parse project file "a\.hcl" as a schema file: top-level "env" block at a\.hcl:1,1-4 is a project-file construct`,
			wantParseErr: `a\.hcl:1:1: cannot parse a project file as a schema file: the top-level "env" block is a project-file construct`,
			line:         1, column: 1,
		},
		{
			name: "an object declared twice", document: "schema \"main\" {}\ntable \"t\" {\n  schema = schema.main\n}\ntable \"t\" {\n  schema = schema.main\n}\n",
			wantErr:      `parse HCL schema a\.hcl: table "main\.t" is declared more than once; .*`,
			wantParseErr: `parse HCL schema a\.hcl: table "main\.t" is declared more than once; .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := atlascompat.ParseAtlasHCL(c.Context(), []byte(test.document), "a.hcl")

			c.Assert(database, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal, qt.ErrorMatches, test.wantParseErr)
			c.Assert([]int{refusal.Line, refusal.Column, refusal.Offset}, qt.DeepEquals, []int{test.line, test.column, test.offset})
			c.Assert(refusal.File, qt.Equals, "a.hcl")
		})
	}
}

// A document without a name leaves File empty, whatever the text calls it.
func TestParseAtlasHCL_NamesNoFileItWasNotGiven(t *testing.T) {
	c := qt.New(t)

	_, err := atlascompat.ParseAtlasHCL(c.Context(), []byte("bogus {}\n"), "")

	c.Assert(err, qt.ErrorMatches, `parse HCL schema at schema\.hcl:1,1-6: .*`)
	var refusal *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &refusal)
	c.Assert(refusal.File, qt.Equals, "")
	c.Assert(refusal, qt.ErrorMatches, `line 1, column 1: .*`)
}

// What the caller got wrong says nothing about the document.
func TestParseAtlasHCL_CallerErrorsAreNoParseError(t *testing.T) {
	const document = "variable \"v\" {\n  type = int\n}\n"
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name      string
		ctx       context.Context
		variables map[string]string
		wantErr   string
	}{
		{name: "a canceled request", ctx: canceled, wantErr: context.Canceled.Error()},
		{name: "no value for a variable", ctx: t.Context(), wantErr: `missing value for required variable "v"`},
		{name: "a value of another type", ctx: t.Context(), variables: map[string]string{"v": "x"},
			wantErr: `variable "v": a number is required`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := atlascompat.ParseAtlasHCLWithOptions(test.ctx, []byte(document), "a.hcl",
				atlascompat.ParseHCLOptions{Variables: test.variables})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.Not(qt.ErrorAs), &refusal)
		})
	}
}
