package aiprovider_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/aiprovider"
)

const (
	openAIPart    = `data: {"choices":[{"delta":{"content":"partial"}}]}` + "\n\n"
	messagesStart = `data: {"type":"message_start","message":{"id":"m"}}` + "\n\n"
	messagesPart  = messagesStart +
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text"}}` + "\n\n" +
		`data: {"type":"content_block_delta","index":0,"delta":{"text":"partial"}}` + "\n\n"
)

// adapters are the two clients, so a rule of the shared transport is held for
// each of them.
var adapters = map[string]func(aiprovider.Config) aiprovider.Provider{
	"chat completions": func(cfg aiprovider.Config) aiprovider.Provider { return aiprovider.NewOpenAICompatible(cfg) },
	"messages":         func(cfg aiprovider.Config) aiprovider.Provider { return aiprovider.NewAnthropic(cfg) },
}

// stalled serves the beginning of an answer and then nothing, until the client
// is gone. It counts the requests and calls started after each one.
func stalled(c *qt.C, beginning string, started func()) (base string, requests *atomic.Int32) {
	c.Helper()
	requests = new(atomic.Int32)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, request.Body)
		_, _ = w.Write([]byte(beginning))
		_ = http.NewResponseController(w).Flush()
		started()
		select {
		case <-request.Context().Done():
		case <-release:
		}
	}))
	c.Cleanup(server.Close)
	c.Cleanup(func() { close(release) })
	return server.URL, requests
}

// The request timeout covers the whole answer, so it also expires while the
// body arrives. That is a timeout and not an endpoint that speaks another
// protocol. A caller that has seen a part of the answer is not sent another.
func TestATimeoutWhileTheAnswerArrives_IsATimeout(t *testing.T) {
	tests := []struct {
		name      string
		adapter   string
		beginning string
		request   aiprovider.Request
		requests  int
	}{
		{name: "a body", adapter: "chat completions", beginning: `{"choices":[`, request: hello(), requests: 2},
		{name: "a messages body", adapter: "messages", beginning: `{"content":[`, request: hello(), requests: 2},
		{name: "a stream before any text", adapter: "messages", beginning: messagesStart, request: streamRequest(), requests: 2},
		{name: "a stream after some text", adapter: "messages", beginning: messagesPart, request: streamRequest(), requests: 1},
		{name: "a chat stream after some text", adapter: "chat completions", beginning: openAIPart, request: streamRequest(), requests: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := qt.New(t)
				endpoint := &slowEndpoint{beginning: test.beginning}
				cfg := openAIConfig("http://slow.invalid/v1")
				cfg.HTTPClient = &http.Client{Timeout: time.Minute, Transport: endpoint}
				cfg.MaxRetries = 1

				_, err := adapters[test.adapter](cfg).Chat(t.Context(), test.request)

				c.Assert(aiprovider.KindOf(err), qt.Equals, aiprovider.KindTimeout)
				c.Assert(err, qt.ErrorMatches, `local \(timeout, HTTP 200\): the endpoint did not finish its answer in time: .*`)
				c.Assert(endpoint.requests, qt.Equals, test.requests)
			})
		})
	}
}

// slowEndpoint answers with the beginning of a body and then nothing until the
// request ends. It is a transport rather than a server, so the client's timeout
// runs on the clock of the test.
type slowEndpoint struct {
	beginning string
	requests  int
}

func (e *slowEndpoint) RoundTrip(request *http.Request) (*http.Response, error) {
	e.requests++
	rest, stop := io.Pipe()
	context.AfterFunc(request.Context(), func() { _ = stop.CloseWithError(request.Context().Err()) })
	return &http.Response{
		StatusCode: http.StatusOK,
		Body: struct {
			io.Reader
			io.Closer
		}{io.MultiReader(strings.NewReader(e.beginning), rest), rest},
		Request: request,
	}, nil
}

// An interrupt says nothing about the endpoint, so it is no provider error, and
// the request is not sent again.
func TestAnInterrupt_IsACancellationAndIsNotRetried(t *testing.T) {
	tests := []struct {
		name      string
		beginning string
		request   aiprovider.Request
	}{
		{name: "a body", beginning: `{"id":`, request: hello()},
		{name: "a stream", beginning: ": keep-alive\n\n", request: streamRequest()},
	}
	for name, build := range adapters {
		for _, test := range tests {
			t.Run(name+", "+test.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, interrupt := context.WithCancel(t.Context())
				c.Cleanup(interrupt)
				base, requests := stalled(c, test.beginning, interrupt)
				cfg := openAIConfig(base)
				cfg.MaxRetries = 2

				_, err := build(cfg).Chat(ctx, test.request)

				c.Assert(err, qt.ErrorIs, context.Canceled)
				c.Assert(err, qt.ErrorMatches, "the request to local was canceled")
				var classified *aiprovider.Error
				c.Assert(err, qt.Not(qt.ErrorAs), &classified)
				c.Assert(requests.Load(), qt.Equals, int32(1))
			})
		}
	}
}

func TestAnInterruptWhileWaitingToRetry_IsACancellation(t *testing.T) {
	c := qt.New(t)
	stub := &recorder{status: http.StatusServiceUnavailable, body: "busy"}
	ctx, interrupt := context.WithCancel(t.Context())
	c.Cleanup(interrupt)
	cfg := openAIConfig(serve(c, stub.handler()))
	cfg.MaxRetries = 2
	cfg.Sleep = nil
	cfg.OnRetry = func(time.Duration) { interrupt() }

	_, err := aiprovider.NewOpenAICompatible(cfg).Chat(ctx, hello())

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err, qt.ErrorMatches, "the request to local was canceled")
	c.Assert(stub.requests, qt.HasLen, 1)
}

// An interrupted check found nothing out about the endpoint, so it reports no
// finding.
func TestAnInterruptedProbe_ReportsNoFinding(t *testing.T) {
	for name, build := range adapters {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			ctx, interrupt := context.WithCancel(t.Context())
			c.Cleanup(interrupt)
			base, _ := stalled(c, "{", interrupt)

			probe, err := build(openAIConfig(base)).Probe(ctx)

			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(strings.Join(probe.Notes, " "), qt.Not(qt.Contains), "the endpoint")
		})
	}
}

// The Messages API and the gateways in front of an OpenAI-compatible one report
// a failure inside a stream that began as a success. It keeps the class and the
// words it has as an answer of its own.
func TestAnErrorInsideASuccess_HasTheClassOfItsStatus(t *testing.T) {
	tests := []struct {
		name    string
		adapter string
		failure string
		want    string
	}{
		{name: "an overload", adapter: "messages", failure: `{"type":"overloaded_error","message":"Overloaded"}`, want: `local \(unavailable\): Overloaded`},
		{name: "a rate limit", adapter: "messages", failure: `{"type":"rate_limit_error","message":"slow down"}`, want: `local \(rate_limited\): slow down`},
		{name: "a refused key", adapter: "messages", failure: `{"type":"authentication_error","message":"bad key"}`, want: `local \(auth\): bad key`},
		{name: "a long prompt", adapter: "messages",
			failure: `{"type":"invalid_request_error","message":"prompt is too long: 208310 tokens > 200000 maximum"}`,
			want:    `local \(too_large\): prompt is too long: .*`},
		{name: "a class this client does not know", adapter: "messages", failure: `{"type":"billing_error","message":"no funds"}`, want: `local \(provider_error\): no funds`},
		{name: "no message", adapter: "messages", failure: `{"type":"api_error"}`, want: `local \(unavailable\): the endpoint reported an error without a message`},
		{name: "a message alone", adapter: "chat completions", failure: `{"message":"upstream quota exceeded"}`, want: `local \(provider_error\): upstream quota exceeded`},
		{name: "a bare string", adapter: "chat completions", failure: `"model crashed"`, want: `local \(provider_error\): model crashed`},
		{name: "a status from upstream", adapter: "chat completions", failure: `{"message":"upstream busy","code":502}`, want: `local \(unavailable\): upstream busy`},
		{name: "a code that is no status", adapter: "chat completions", failure: `{"message":"code 1302","code":1302}`, want: `local \(provider_error\): code 1302`},
		{name: "a code next to a type", adapter: "chat completions",
			failure: `{"message":"too many","type":"invalid_request_error","code":"context_length_exceeded"}`, want: `local \(too_large\): too many`},
	}
	for _, test := range tests {
		for _, prefix := range []string{"", ": keep-alive\n\n"} {
			t.Run(test.name+prefix, func(t *testing.T) {
				c := qt.New(t)
				base, _ := sseServer(c, prefix+`data: {"type":"error","error":`+test.failure+"}\n\n")
				_, err := adapters[test.adapter](openAIConfig(base)).Chat(t.Context(), streamRequest())
				c.Assert(err, qt.ErrorMatches, test.want)

				stub := &recorder{body: `{"type":"error","error":` + test.failure + `}`}
				_, err = adapters[test.adapter](openAIConfig(serve(c, stub.handler()))).Chat(t.Context(), hello())
				c.Assert(err, qt.ErrorMatches, test.want)
			})
		}
	}
}

func TestAnOverloadInsideAStream_IsRetriedBeforeAnyText(t *testing.T) {
	const (
		messagesCall = messagesStart + `data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"lost","name":"lost"}}` + "\n\n"
		messagesFail = `data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}` + "\n\n"
		messagesDone = messagesPart + `data: {"type":"message_stop"}` + "\n\n"
		chatCall     = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"lost","function":{"name":"lost"}}]}}]}` + "\n\n"
		chatFail     = `data: {"error":{"message":"Overloaded","code":503}}` + "\n\n"
		chatDone     = openAIPart + "data: [DONE]\n\n"
	)
	tests := []struct {
		name    string
		adapter string
		first   string
		then    string
	}{
		{name: "the first event", adapter: "messages", first: messagesFail, then: messagesDone},
		{name: "a chat stream's first event", adapter: "chat completions", first: chatFail, then: chatDone},
		{name: "after a tool call began", adapter: "messages", first: messagesCall + messagesFail, then: messagesDone},
		{name: "after a chat tool call began", adapter: "chat completions", first: chatCall + chatFail, then: chatDone},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stub := &flaky{statuses: []int{http.StatusOK, http.StatusOK}, bodies: []string{test.first, test.then}}
			cfg := openAIConfig(serve(c, stub.handler()))
			cfg.MaxRetries = 2

			answer, err := adapters[test.adapter](cfg).Chat(t.Context(), streamRequest())

			c.Assert(err, qt.IsNil)
			c.Assert(stub.calls, qt.Equals, 2)
			c.Assert(answer.Message.Content, qt.Equals, "partial")
			c.Assert(answer.Message.ToolCalls, qt.HasLen, 0, qt.Commentf("the abandoned attempt leaves nothing behind"))
		})
	}
}

func TestAnOverloadInsideAStream_IsNotRetriedAfterText(t *testing.T) {
	tests := []struct {
		adapter string
		events  string
	}{
		{adapter: "messages", events: messagesPart + `data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}` + "\n\n"},
		{adapter: "chat completions", events: openAIPart + `data: {"error":{"message":"Overloaded","code":503}}` + "\n\n"},
	}
	for _, test := range tests {
		t.Run(test.adapter, func(t *testing.T) {
			c := qt.New(t)
			stub := &flaky{statuses: []int{http.StatusOK}, bodies: []string{test.events}}
			cfg := openAIConfig(serve(c, stub.handler()))
			cfg.MaxRetries = 2

			_, err := adapters[test.adapter](cfg).Chat(t.Context(), streamRequest())

			c.Assert(err, qt.ErrorMatches, `local \(unavailable\): Overloaded`)
			c.Assert(stub.calls, qt.Equals, 1)
		})
	}
}

func TestAPromptPastTheContextWindow_IsTooLarge(t *testing.T) {
	for _, message := range []string{
		"prompt is too long: 208310 tokens > 200000 maximum",
		"input length and `max_tokens` exceed context limit: 188240 + 21333 > 200000",
	} {
		t.Run(message, func(t *testing.T) {
			c := qt.New(t)
			stub := &recorder{status: http.StatusBadRequest, body: `{"type":"error","error":{"type":"invalid_request_error","message":"` + message + `"}}`}

			_, err := aiprovider.NewAnthropic(anthropicConfig(serve(c, stub.handler()))).Chat(t.Context(), hello())

			c.Assert(aiprovider.KindOf(err), qt.Equals, aiprovider.KindTooLarge)
		})
	}
}
