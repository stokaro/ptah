package modelendpoint_test

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/modelendpoint"
)

func TestCredential_DropsWhatSurroundsTheKey(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "a trailing newline", raw: "sk-good\n", want: "sk-good"},
		{name: "a Windows line end", raw: "sk-good\r\n", want: "sk-good"},
		{name: "a space inside", raw: " two words ", want: "two words"},
		{name: "a tab inside", raw: "two\twords", want: "two\twords"},
		{name: "only a newline", raw: "\n", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := modelendpoint.Credential(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestCredential_RefusesWhatAHeaderCannotCarry(t *testing.T) {
	for _, raw := range []string{"sk-go\nod", "sk-go\rod", "sk-\x00", "sk-\x7fgood"} {
		t.Run(raw, func(t *testing.T) {
			c := qt.New(t)
			got, err := modelendpoint.Credential(raw)
			c.Assert(err, qt.ErrorIs, modelendpoint.ErrUnsendable)
			c.Assert(err.Error(), qt.Not(qt.Contains), "sk-")
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestLimitReader_ReadsAnAnswerUpToTheLimitWhole(t *testing.T) {
	for _, body := range []string{"", "1234567", "12345678"} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			read, err := io.ReadAll(modelendpoint.LimitReader(iotest.OneByteReader(strings.NewReader(body)), "the answer", 8))
			c.Assert(err, qt.IsNil)
			c.Assert(string(read), qt.Equals, body)
		})
	}
}

func TestLimitReader_NamesAnAnswerPastTheLimit(t *testing.T) {
	c := qt.New(t)
	document := `"` + strings.Repeat("x", 1<<20) + `"`
	var decoded string

	err := json.NewDecoder(modelendpoint.LimitReader(strings.NewReader(document), "the answer", 1<<20)).Decode(&decoded)

	tooLarge, is := errors.AsType[*modelendpoint.TooLargeError](err)
	c.Assert(is, qt.IsTrue)
	c.Assert(tooLarge.Limit, qt.Equals, int64(1<<20))
	c.Assert(err, qt.ErrorMatches, "the answer is larger than 1 MiB, the most this client reads")
}

func TestLimitReader_KeepsTheReadersOwnFailure(t *testing.T) {
	c := qt.New(t)
	lost := errors.New("connection reset")

	_, err := io.ReadAll(modelendpoint.LimitReader(iotest.ErrReader(lost), "the answer", 8))

	c.Assert(err, qt.ErrorIs, lost)
}

func TestReported_ReadsTheShapesEndpointsSend(t *testing.T) {
	tests := []struct {
		name string
		body string
		want modelendpoint.Reported
	}{
		{name: "a class", body: `{"type":"overloaded_error","message":"Overloaded"}`,
			want: modelendpoint.Reported{Message: "Overloaded", Type: "overloaded_error"}},
		{name: "a named code", body: `{"message":"too long","type":"invalid_request_error","code":"context_length_exceeded"}`,
			want: modelendpoint.Reported{Message: "too long", Type: "invalid_request_error", Code: "context_length_exceeded"}},
		{name: "a status as the code", body: `{"message":"upstream","code":502}`,
			want: modelendpoint.Reported{Message: "upstream", Code: "502"}},
		{name: "no code", body: `{"message":"upstream","code":null}`, want: modelendpoint.Reported{Message: "upstream"}},
		{name: "a bare string", body: `"model not found"`, want: modelendpoint.Reported{Message: "model not found"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var got modelendpoint.Reported
			c.Assert(json.Unmarshal([]byte(test.body), &got), qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestErrorText_ReadsTheEndpointsOwnWords(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "an indented object", body: "{\n  \"error\": {\n    \"message\": \"quota used up\"\n  }\n}", want: "quota used up"},
		{name: "an error string", body: `{"error":"model not found"}`, want: "model not found"},
		{name: "a flat message", body: `{"message":"no such route"}`, want: "no such route"},
		{name: "a detail", body: `{"detail":"Not authenticated"}`, want: "Not authenticated"},
		{name: "another JSON shape", body: `{"reason":"busy"}`, want: `{"reason":"busy"}`},
		{name: "plain text", body: "\nupstream connect error\n", want: "upstream connect error"},
		{name: "nothing", body: "", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := modelendpoint.ErrorText(strings.NewReader(test.body), nil, strings.TrimSpace)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestErrorText_StopsAfterAFewKiB(t *testing.T) {
	c := qt.New(t)
	body := strings.NewReader(strings.Repeat("я", 1<<20))

	got := modelendpoint.ErrorText(body, []string{"secret"}, strings.TrimSpace)

	c.Assert(got, qt.Equals, strings.Repeat("я", 2<<10))
	c.Assert(body.Len() > 1<<20, qt.IsTrue, qt.Commentf("the rest of the body stays unread"))
}

func TestOneLine_FoldsAndCutsAtACharacter(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "short", text: "refused", want: "refused"},
		{name: "several lines", text: "<html>\r\n  <h1>502</h1>\n", want: "<html> <h1>502</…"},
		{name: "a limit inside a character", text: "a" + strings.Repeat("я", 20), want: "a" + strings.Repeat("я", 7) + "…"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(modelendpoint.OneLine(test.text, 16), qt.Equals, test.want)
		})
	}
}
