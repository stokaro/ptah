package aiprovider_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/aiprovider"
)

// flood serves head and then filler until the client stops reading, and counts
// the bytes it sent. The 300 MiB end is far past every limit.
func flood(c *qt.C, status int, head, filler string) (base string, sent *atomic.Int64) {
	c.Helper()
	sent = new(atomic.Int64)
	chunk := strings.Repeat(filler, 1+(64<<10)/len(filler))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		w.WriteHeader(status)
		_, err := io.WriteString(w, head)
		for err == nil && sent.Load() < 300<<20 {
			var n int
			n, err = io.WriteString(w, chunk)
			sent.Add(int64(n))
		}
	}))
	c.Cleanup(server.Close)
	return server.URL, sent
}

// The endpoint decides how long its answer is, and this process pays for it.
// The error says that the answer is too large, because a JSON error would send
// the reader to look for a protocol the endpoint does speak.
func TestAnAnswerWithoutEnd_IsRefusedAtALimit(t *testing.T) {
	text := strings.Repeat("x", 1<<10)
	tests := []struct {
		name    string
		adapter string
		request aiprovider.Request
		head    string
		filler  string
		want    string
	}{
		{name: "a chat body", adapter: "chat completions", request: hello(),
			head: `{"choices":[{"message":{"content":"`, filler: text, want: "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "a messages body", adapter: "messages", request: hello(),
			head: `{"content":[{"type":"text","text":"`, filler: text, want: "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "streamed text", adapter: "chat completions", request: streamRequest(),
			filler: `data: {"choices":[{"delta":{"content":"` + text + `"}}]}` + "\n\n", want: "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "streamed messages text", adapter: "messages", request: streamRequest(),
			head:   messagesPart,
			filler: `data: {"type":"content_block_delta","index":0,"delta":{"text":"` + text + `"}}` + "\n\n", want: "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "streamed arguments", adapter: "chat completions", request: streamRequest(),
			filler: `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"` + strings.Repeat(text, 64) + `"}}]}}]}` + "\n\n",
			want:   "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "tool calls without content", adapter: "messages", request: streamRequest(),
			filler: `data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use"}}` + "\n\n", want: "the endpoint's answer is larger than 16 MiB, .*"},
		{name: "one line of a stream", adapter: "chat completions", request: streamRequest(),
			head: `data: {"choices":[{"delta":{"content":"`, filler: text, want: "one event of the endpoint's stream is larger than 8 MiB, .*"},
		{name: "one event of many lines", adapter: "messages", request: streamRequest(),
			filler: "data: " + text + "\n", want: "one event of the endpoint's stream is larger than 8 MiB, .*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			base, sent := flood(c, http.StatusOK, test.head, test.filler)
			cfg := openAIConfig(base)
			cfg.MaxRetries = 2
			// The limit is under test, so the clock must not end the answer
			// first. A race-enabled run needs far longer than the default here.
			cfg.Timeout = 2 * time.Minute

			_, err := adapters[test.adapter](cfg).Chat(t.Context(), test.request)

			c.Assert(err, qt.ErrorMatches, `local \(malformed_response, HTTP 200\): `+test.want)
			c.Assert(sent.Load() < 300<<20, qt.IsTrue, qt.Commentf("the client read the answer to its end"))
		})
	}
}

func TestALongAnswer_IsReadWhole(t *testing.T) {
	c := qt.New(t)
	text := strings.Repeat("word ", 1<<20)
	whole := &recorder{body: `{"choices":[{"finish_reason":"stop","message":{"content":"` + text + `"}}]}`}

	answer, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, whole.handler()))).Chat(t.Context(), hello())

	c.Assert(err, qt.IsNil)
	c.Assert(answer.Message.Content, qt.Equals, text)

	events := strings.Repeat(`data: {"choices":[{"delta":{"content":"word "}}]}`+"\n\n", 1<<16) + "data: [DONE]\n\n"
	base, _ := sseServer(c, events)

	answer, err = aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), streamRequest())

	c.Assert(err, qt.IsNil)
	c.Assert(answer.Message.Content, qt.Equals, text[:5<<16])
}

func TestAnErrorBodyWithoutEnd_IsReadUpToAFewKiB(t *testing.T) {
	c := qt.New(t)
	base, sent := flood(c, http.StatusBadGateway, "upstream connect error ", "x")
	cfg := openAIConfig(base)

	_, err := aiprovider.NewOpenAICompatible(cfg).Chat(t.Context(), hello())

	c.Assert(err, qt.ErrorMatches, `local \(unavailable, HTTP 502\): upstream connect error x+`)
	c.Assert(len(err.Error()) < 5<<10, qt.IsTrue)
	c.Assert(sent.Load() < 300<<20, qt.IsTrue)
}
