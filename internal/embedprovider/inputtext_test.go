package embedprovider_test

import (
	"encoding/json"
	"net/http"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedprovider"
)

// rowText is what the source table holds, as Ptah sends it: two fields of a row,
// one under the other.
const rowText = "Discharge letter for Jane Doe\nDiagnosis: \"acute\" appendicitis, admitted 2026-11-03.\tPřijato café №7"

// refusedWith sends inputs to an endpoint that answers with a status and a body,
// and returns the error.
func refusedWith(c *qt.C, status int, body string, inputs ...string) error {
	c.Helper()
	provider := endpoint(c, 2, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	_, err := provider.Embed(c.Context(), inputs)
	return err
}

// quoted is a JSON string literal of text.
func quoted(c *qt.C, text string) string {
	c.Helper()
	literal, err := json.Marshal(text)
	c.Assert(err, qt.IsNil)
	return string(literal)
}

// A provider that refuses a row quotes it in one way or another. The status and
// the reason stay, and no part of the row does.
func TestOpenAICompatible_AnErrorNeverCarriesTheInput(t *testing.T) {
	c := qt.New(t)
	document := func(message string) string { return `{"error":{"message":` + quoted(c, message) + `}}` }
	tests := []struct {
		name, body, want string
		status           int
	}{
		{"the whole row", document("bad input: " + rowText + " (too long)"), `.* answered 400: bad input: \[input\] \(too long\)`, 400},
		{"the start of it", document("input 0 starts with 'Discharge letter f...' and is refused"), `.* answered 422: input 0 starts with '\[input\]\.\.\.' and is refused`, 422},
		{"both ends of it", document("Input should be valid [input_value='Discharge letter for Ja...2026-11-03.\\tPřijato café №7', input_type=str]"),
			`.* answered 422: Input should be valid \[input_value='\[input\]', input_type=str\]`, 422},
		{"the row as a JSON string", document("cannot tokenize " + quoted(c, rowText)), `.* answered 500: cannot tokenize "\[input\]"`, 500},
		{"the row in capitals", document("REFUSED: DISCHARGE LETTER FOR JANE DOE"), `.* answered 400: REFUSED: \[input\]`, 400},
		{"escaped characters", document(`refused 'P\u0159ijato caf\u00e9 \u21167'`), `.* answered 400: refused '\[input\]'`, 400},
		{"a body that is not JSON", "upstream refused: " + rowText, `.* answered 502: upstream refused: \[input\]`, 502},
		{"an unauthorized answer", document("no access to classify Diagnosis: \"acute\" appendicitis"), `.* answered 403: no access to classify \[input\]`, 403},
		{"an error inside a success", document("moderation stopped " + rowText), `.*: moderation stopped \[input\]`, 200},
		{"a message without the row", document("This model's maximum context length is 8192 tokens"), `.* answered 400: This model's maximum context length is 8192 tokens`, 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			err := refusedWith(c, tt.status, tt.body, "another row", rowText)

			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(err, qt.Not(qt.ErrorMatches), "(?is).*(jane|doe|appendicitis|café|caf.u00e9).*")
		})
	}
}

// A short input is taken out where it stands alone. Inside a word of the provider
// it is a coincidence.
func TestOpenAICompatible_AShortInputIsOneWordOfAnError(t *testing.T) {
	tests := []struct{ name, input, message, want string }{
		{"in quotes", "Jane Doe", "refused 'Jane Doe'", `refused '\[input\]'`},
		{"escaped", "Jane Doe", `refused '\nJane Doe\n'`, `refused '\\n\[input\]\\n'`},
		{"twice", "Jo", "Jo is not Job, Jo", `\[input\] is not Job, \[input\]`},
		{"part of a word", "put", "the input is refused", "the input is refused"},
		{"no letter", "--", "a -- b", "a -- b"},
		{"a word of another script", "Иван", "refused Иван.", `refused \[input\]\.`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			err := refusedWith(c, http.StatusBadRequest, `{"error":{"message":`+quoted(c, tt.message)+`}}`, tt.input)
			c.Assert(err, qt.ErrorIs, embedprovider.ErrProvider)
			c.Assert(err, qt.ErrorMatches, ".* answered 400: "+tt.want)
		})
	}
}
