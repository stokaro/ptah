package secretmask_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/secretmask"
)

func TestMask_TakesASecretOutAsAProgramQuotesIt(t *testing.T) {
	const hidden = `s3cr'et\p"ss/<w&rd`
	encoded, err := json.Marshal(hidden)
	qt.New(t).Assert(err, qt.IsNil)
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "as it is", text: "got " + hidden, want: "got ***"},
		{name: "a Go string", text: fmt.Sprintf("got %q", hidden), want: `got "***"`},
		{name: "a JSON string", text: "got " + string(encoded), want: `got "***"`},
		{name: "a JSON string without HTML escapes", text: `got "s3cr'et\\p\"ss/<w&rd"`, want: `got "***"`},
		{name: "a JSON string with an escaped slash", text: `got "s3cr'et\\p\"ss\/\u003cw\u0026rd"`, want: `got "***"`},
		{name: "an SQL literal", text: `PASSWORD 's3cr''et\p"ss/<w&rd'`, want: "PASSWORD '***'"},
		{name: "an SQL literal with escaped backslashes", text: `BY 's3cr''et\\p"ss/<w&rd'`, want: "BY '***'"},
		{name: "an SQL literal with an escaped quote", text: `BY 's3cr\'et\\p"ss/<w&rd'`, want: "BY '***'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(secretmask.Mask(test.text, []string{hidden}, nil, "***"), qt.Equals, test.want)
		})
	}
}

// A statement holds the password as a literal, an error quotes the statement, and
// a JSON document quotes the error. Every spelling on the way loses it.
func TestMask_TakesALiteralOutOfAQuotedStatement(t *testing.T) {
	literals := []struct {
		name   string
		escape *strings.Replacer
	}{
		{name: "a doubled quote", escape: strings.NewReplacer("'", "''")},
		{name: "a doubled quote and backslash", escape: strings.NewReplacer("'", "''", `\`, `\\`)},
		{name: "an escaped quote and backslash", escape: strings.NewReplacer("'", `\'`, `\`, `\\`)},
		{name: "a doubled double quote", escape: strings.NewReplacer(`"`, `""`)},
		{name: "an escaped double quote", escape: strings.NewReplacer(`"`, `\"`, `\`, `\\`)},
	}
	for _, literal := range literals {
		for _, hidden := range []string{`x'"\Z`, `s3cr"et\'p@ss/<w`, `Hunter'2"Sup3r`} {
			t.Run(literal.name+"/"+hidden, func(t *testing.T) {
				c := qt.New(t)
				statement := "PASSWORD " + literal.escape.Replace(hidden) + " LOGIN"
				quoted := fmt.Sprintf("refused %q", statement)
				document, err := json.Marshal(quoted)
				c.Assert(err, qt.IsNil)

				c.Assert(secretmask.Mask(statement, []string{hidden}, nil, "***"), qt.Equals, "PASSWORD *** LOGIN")
				c.Assert(secretmask.Mask(quoted, []string{hidden}, nil, "***"), qt.Equals, `refused "PASSWORD *** LOGIN"`)
				c.Assert(secretmask.Mask(string(document), []string{hidden}, nil, "***"), qt.Equals, `"refused \"PASSWORD *** LOGIN\""`)
			})
		}
	}
}

// A secret too short to take out of free text stays there in its quoted
// spelling too, which the escapes make longer.
func TestMask_KeepsAShortSecretsQuotedSpellingInAText(t *testing.T) {
	c := qt.New(t)
	secrets := []string{`a''b`}
	c.Assert(secretmask.Mask(`do a''''b more`, secrets, nil, "***"), qt.Equals, `do a''''b more`)
	c.Assert(secretmask.Mask(`PASSWORD 'a''''b'`, secrets, nil, "***"), qt.Equals, `PASSWORD '***'`)
}
