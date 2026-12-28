package aiprovider_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/aiprovider"
)

func streamRequest() aiprovider.Request {
	req := hello()
	req.OnText = func(string) {}
	return req
}

func TestParallelCallsKeepTheirIDs(t *testing.T) {
	for _, index := range []string{"", `"index":0,`} {
		t.Run("index="+index, func(t *testing.T) {
			c := qt.New(t)
			events := strings.ReplaceAll(`data: {"choices":[{"delta":{"tool_calls":[{INDEX"id":"a","function":{"name":"first","arguments":"{}"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{INDEX"id":"b","function":{"name":"second","arguments":"{"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"}"}}]}}]}

data: [DONE]

`, "INDEX", index)
			base, _ := sseServer(c, events)
			answer, err := aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), streamRequest())
			c.Assert(err, qt.IsNil)
			c.Assert(answer.Message.ToolCalls, qt.DeepEquals, []aiprovider.ToolCall{
				{ID: "a", Name: "first", Arguments: json.RawMessage("{}")},
				{ID: "b", Name: "second", Arguments: json.RawMessage("{}")},
			})
		})
	}
}

func TestStreamMustFinish(t *testing.T) {
	c := qt.New(t)
	base, _ := sseServer(c, "data: "+`{"choices":[{"delta":{"content":"partial"}}]}`+"\n\n")
	_, err := aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), streamRequest())
	c.Assert(err, qt.ErrorMatches, ".*ended without.*")
	base, _ = sseServer(c, "data: "+`{"type":"message_start","message":{"id":"m"}}`+"\n\n")
	_, err = aiprovider.NewAnthropic(anthropicConfig(base)).Chat(t.Context(), streamRequest())
	c.Assert(err, qt.ErrorMatches, ".*ended without.*")
}

func TestInBandGatewayError(t *testing.T) {
	const failure = `{"error":{"message":"upstream overloaded","code":502},"choices":[]}`
	for _, prefix := range []string{"", "data: " + `{"choices":[{"delta":{"content":"partial"}}]}` + "\n\n"} {
		t.Run("stream"+prefix, func(t *testing.T) {
			c := qt.New(t)
			base, _ := sseServer(c, prefix+"data: "+failure+"\n\n")
			_, err := aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), streamRequest())
			c.Assert(err, qt.ErrorMatches, ".*upstream overloaded.*")
		})
	}
	c := qt.New(t)
	stub := &recorder{body: failure}
	_, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, stub.handler()))).Chat(t.Context(), hello())
	c.Assert(err, qt.ErrorMatches, ".*upstream overloaded.*")
}

func TestCutOffArgumentsCanBeRecorded(t *testing.T) {
	c := qt.New(t)
	base, _ := sseServer(c, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"preview_patch","arguments":"{\"artifact\":\"migr"}}]}}]}

data: {"choices":[{"finish_reason":"length","delta":{}}]}

data: [DONE]

`)
	answer, err := aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), streamRequest())
	c.Assert(err, qt.IsNil)
	c.Assert(answer.StopReason, qt.Equals, aiprovider.StopMaxTokens)
	_, err = json.Marshal(answer.Message.ToolCalls)
	c.Assert(err, qt.IsNil)
}

func TestProbeUsesNormalLimits(t *testing.T) {
	c := qt.New(t)
	open := &recorder{body: `{"choices":[{"finish_reason":"length","message":{}}]}`}
	probe, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, open.handler()))).Probe(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(open.bodies, qt.HasLen, 2)
	c.Assert(open.bodies[1], qt.Not(qt.Contains), "max_tokens")
	c.Assert(strings.Join(probe.Notes, " "), qt.Contains, "output limit")

	messages := &recorder{body: `{"stop_reason":"max_tokens","content":[]}`}
	probe, err = aiprovider.NewAnthropic(anthropicConfig(serve(c, messages.handler()))).Probe(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(probe.Notes, " "), qt.Contains, "output limit")
}

func TestRefusedParameterIsNotAnUnknownModel(t *testing.T) {
	c := qt.New(t)
	stub := &recorder{status: http.StatusBadRequest, body: "Unsupported parameter: 'max_tokens' is not supported with this model."}
	_, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, stub.handler()))).Chat(t.Context(), hello())
	c.Assert(aiprovider.KindOf(err), qt.Equals, aiprovider.KindProvider)
}

func TestRetriesDeclineLongWaits(t *testing.T) {
	for _, header := range []string{"86400", time.Now().UTC().Add(24 * time.Hour).Format(http.TimeFormat), "9223372036854775807"} {
		t.Run(header, func(t *testing.T) {
			c := qt.New(t)
			stub := &recorder{status: http.StatusTooManyRequests, body: "slow down", headers: map[string]string{"Retry-After": header}}
			cfg := openAIConfig(serve(c, stub.handler()))
			cfg.MaxRetries = 1
			var waits []time.Duration
			cfg.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }
			p := aiprovider.NewOpenAICompatible(cfg)
			for _, req := range []aiprovider.Request{hello(), streamRequest()} {
				_, err := p.Chat(t.Context(), req)
				c.Assert(aiprovider.KindOf(err), qt.Equals, aiprovider.KindRateLimited)
				c.Assert(waits, qt.HasLen, 0)
				c.Assert(err, qt.ErrorMatches, ".*Retry-After.*")
			}
			c.Assert(stub.requests, qt.HasLen, 2)
		})
	}
}

func TestStreamedRefusalOverridesStop(t *testing.T) {
	c := qt.New(t)
	base, _ := sseServer(c, `data: {"choices":[{"delta":{"content":null,"refusal":"I cannot "}}]}

data: {"choices":[{"delta":{"refusal":"answer."}}]}

data: {"choices":[{"finish_reason":"stop","delta":{}}]}

data: [DONE]

`)
	var text strings.Builder
	req := hello()
	req.OnText = func(fragment string) { text.WriteString(fragment) }
	answer, err := aiprovider.NewOpenAICompatible(openAIConfig(base)).Chat(t.Context(), req)
	c.Assert(err, qt.IsNil)
	c.Check(answer.StopReason, qt.Equals, aiprovider.StopFiltered)
	c.Check(answer.Message.Content, qt.Equals, "I cannot answer.")
	c.Check(text.String(), qt.Equals, answer.Message.Content)
}

func TestEmptyRefusalKeepsAnswer(t *testing.T) {
	c := qt.New(t)
	stub := &recorder{body: `{"choices":[{"finish_reason":"stop","message":{"content":"yes","refusal":null}}]}`}
	response, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, stub.handler()))).Chat(t.Context(), hello())
	c.Assert(err, qt.IsNil)
	c.Assert(response.StopReason, qt.Equals, aiprovider.StopEnd)
	c.Assert(response.Message.Content, qt.Equals, "yes")
}
