package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
)

// TestParseSource_ARefusalNamesItsDirective_FailurePath holds refusals whose
// error comes from another package or from a parser two directives share. Each
// is a ParseError with the file, the line and the attribute, and names the
// directive the author wrote.
func TestParseSource_ARefusalNamesItsDirective_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		annotation    string
		wantDirective string
		wantAttribute string
		wantMessage   string
	}{
		{
			name:       "a reason of a limit",
			annotation: `//ptah:schema:notdescribed kind="views" reason="bogus"`, wantDirective: "ptah:schema:notdescribed", wantAttribute: "reason",
			wantMessage: `invalid not-described reason "bogus" on //ptah:schema:notdescribed at views`,
		},
		{
			name:       "a provenance of a limit",
			annotation: `//ptah:schema:notdescribed kind="views" provenance="bogus"`, wantDirective: "ptah:schema:notdescribed", wantAttribute: "provenance",
			wantMessage: `invalid not-described provenance "bogus" on //ptah:schema:notdescribed at views`,
		},
		{
			name:          "a property of a function the engine's owner reads",
			annotation:    `//ptah:schema:function name="f" returns="int" language="sql" body="select 1" parallel="sometimes"`,
			wantDirective: "ptah:schema:function", wantAttribute: "parallel",
			wantMessage: `invalid feature value: parallel must be SAFE, RESTRICTED or UNSAFE, not "SOMETIMES" on //ptah:schema:function at User`,
		},
		{
			name:          "an empty property of a function",
			annotation:    `//ptah:schema:function name="f" returns="int" language="sql" body="select 1" parallel=" "`,
			wantDirective: "ptah:schema:function", wantAttribute: "parallel",
			wantMessage: `invalid feature value: parallel must be SAFE, RESTRICTED or UNSAFE on //ptah:schema:function at User`,
		},
		{
			name:          "the scope of a procedure",
			annotation:    `//ptah:schema:procedure name="p" language="sql" body="select 1" dialects="bogus"`,
			wantDirective: "ptah:schema:procedure", wantAttribute: "dialects",
			wantMessage: `invalid "dialects" value "bogus" on //ptah:schema:procedure at User: "bogus" names no supported dialect`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := goschema.ParseSource(builtintest.Annotations(), "models.go", "package models\n\n"+test.annotation+"\ntype User struct{}\n")

			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(refusal.File, qt.Equals, "models.go")
			c.Assert(refusal.Line, qt.Equals, 3)
			c.Assert(refusal.Directive, qt.Equals, test.wantDirective)
			c.Assert(refusal.Attribute, qt.Equals, test.wantAttribute)
			c.Assert(refusal.Error(), qt.Equals, test.wantMessage)
		})
	}
}
