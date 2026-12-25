package secretmask_test

import (
	"encoding/json"
	"fmt"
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

// A secret too short to take out of free text stays there in its quoted
// spelling too, which the escapes make longer.
func TestMask_KeepsAShortSecretsQuotedSpellingInAText(t *testing.T) {
	c := qt.New(t)
	secrets := []string{`a''b`}
	c.Assert(secretmask.Mask(`do a''''b more`, secrets, nil, "***"), qt.Equals, `do a''''b more`)
	c.Assert(secretmask.Mask(`PASSWORD 'a''''b'`, secrets, nil, "***"), qt.Equals, `PASSWORD '***'`)
}
