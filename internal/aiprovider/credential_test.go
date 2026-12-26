package aiprovider_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/aiprovider"
)

// quotedKey is a key whose characters each quoting writes in its own way.
const quotedKey = `s3cr%et/p@ss"word&more`

// A provider or a gateway that refuses a key often quotes it. The key is taken
// out and the rest of the sentence stays, whatever body the key arrives in.
func TestProviderErrors_NeverCarryTheCredential(t *testing.T) {
	encoded, err := json.Marshal("Incorrect API key provided: " + quotedKey + ", ask ops")
	qt.New(t).Assert(err, qt.IsNil)
	tests := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "an error object", status: http.StatusUnauthorized, body: `{"error":{"message":` + string(encoded) + `}}`,
			want: "Incorrect API key provided: [redacted], ask ops"},
		{name: "a JSON body of another shape", status: http.StatusForbidden, body: `{"reason":` + string(encoded) + `}`,
			want: `{"reason":"Incorrect API key provided: [redacted], ask ops"}`},
		{name: "plain text", status: http.StatusBadGateway, body: "x-api-key " + quotedKey + " refused upstream",
			want: "x-api-key [redacted] refused upstream"},
		{name: "a header the gateway printed", status: http.StatusBadRequest, body: `got header "Bearer gw/tok%en?1"`,
			want: `got header "[redacted]"`},
		{name: "a token the gateway printed", status: http.StatusBadRequest, body: "token gw/tok%en?1 expired",
			want: "token [redacted] expired"},
		{name: "a query parameter the gateway printed", status: http.StatusBadRequest, body: "GET /v1/models?api-version=7&subscription-key=qu%2Fery%25key",
			want: "GET /v1/models?api-version=7&subscription-key=[redacted]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stub := &recorder{status: test.status, body: test.body}
			cfg := openAIConfig(serve(c, stub.handler()))
			cfg.APIKey = quotedKey
			cfg.Headers = map[string]string{"X-Gateway-Authorization": "Bearer gw/tok%en?1", "Authorization": "Bearer gw/tok%en?1"}
			cfg.Query = map[string]string{"api-version": "7", "subscription-key": "qu/ery%key"}
			cfg.MaxRetries = 0

			for _, provider := range []aiprovider.Provider{aiprovider.NewOpenAICompatible(cfg), aiprovider.NewAnthropic(cfg)} {
				_, err := provider.Chat(context.Background(), hello())

				c.Assert(err, qt.IsNotNil)
				c.Assert(err.Error(), qt.Equals, fmt.Sprintf("local (%s, HTTP %d): %s", aiprovider.KindOf(err), test.status, test.want))
			}
		})
	}
}

// The body of a failed answer is read up to a limit, and a key the limit cuts
// is a part of a key.
func TestProviderErrors_HoldNoPartOfACredentialTheLimitCuts(t *testing.T) {
	c := qt.New(t)
	for padding := 4<<10 - len(quotedKey) - 2; padding <= 4<<10+7*len(quotedKey); padding++ {
		stub := &recorder{status: http.StatusBadGateway, body: "refused " + strings.Repeat(".", padding-len("refused ")) + quotedKey + strings.Repeat("-", 9000)}
		cfg := openAIConfig(serve(c, stub.handler()))
		cfg.APIKey = quotedKey
		cfg.MaxRetries = 0

		_, err := aiprovider.NewOpenAICompatible(cfg).Chat(context.Background(), hello())

		c.Assert(err, qt.IsNotNil)
		c.Assert(err.Error(), qt.Contains, "refused ....")
		c.Assert(err.Error(), qt.Not(qt.Contains), "s3", qt.Commentf("the key starts at byte %d", padding))
	}
}

// A stream reports its failure inside an answer with status 200.
func TestProviderErrors_AStreamedErrorHasNoCredential(t *testing.T) {
	c := qt.New(t)
	encoded, err := json.Marshal("Incorrect API key provided: " + quotedKey)
	c.Assert(err, qt.IsNil)
	base, _ := sseServer(c, "event: error\ndata: "+`{"type":"error","error":{"type":"authentication_error","message":`+string(encoded)+"}}\n\n")
	cfg := openAIConfig(base)
	cfg.APIKey = quotedKey
	cfg.MaxRetries = 0
	request := hello()
	request.OnText = func(string) {}

	_, err = aiprovider.NewAnthropic(cfg).Chat(context.Background(), request)

	c.Assert(err, qt.ErrorMatches, `local \(provider_error\): Incorrect API key provided: \[redacted\]`)
}

// A transport error names the request's address, which carries the configured
// query parameters and can carry a user.
func TestProviderErrors_AnAddressHasNoCredential(t *testing.T) {
	c := qt.New(t)
	cfg := openAIConfig("http://app:s3cr%25et%2Fpw@127.0.0.1:1/v1")
	cfg.Query = map[string]string{"api-version": "7", "subscription-key": "qu/ery%key"}
	cfg.MaxRetries = 0

	_, err := aiprovider.NewOpenAICompatible(cfg).Chat(context.Background(), hello())

	c.Assert(aiprovider.KindOf(err), qt.Equals, aiprovider.KindUnreachable)
	c.Assert(err, qt.ErrorMatches, `local \(unreachable\): the endpoint could not be reached: Post `+
		`"http://app:\*\*\*@127.0.0.1:1/v1/chat/completions\?api-version=7&subscription-key=\*\*\*": dial tcp .*`)
}

func TestProviderErrors_AnInvalidBaseURLHasNoPassword(t *testing.T) {
	tests := []struct {
		name string
		base string
		want string
	}{
		{name: "a slash in the password", base: "https://app:" + "s3cr/et" + "@gateway.example/v1", want: `.*invalid base URL: parse "https://app:\*\*\*@gateway.example/v1": .*`},
		{name: "a percent sign in the password", base: "https://app:" + "s3cr%et" + "@gateway.example/v1", want: `.*invalid base URL: parse "https://app:\*\*\*@gateway.example/v1": .*`},
		{name: "no scheme", base: "gateway.example/v1", want: `.*invalid base URL "gateway.example/v1": want a scheme and a host`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := aiprovider.NewOpenAICompatible(openAIConfig(test.base)).Chat(context.Background(), hello())

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "s3cr")
		})
	}
}

// The operator configured one recipient. A redirect to another host, or to
// another port of the same host, would send it the key, the configured headers
// and the prompt.
func TestProviders_RefuseARedirectToAnotherOrigin(t *testing.T) {
	builds := map[string]func(aiprovider.Config) aiprovider.Provider{
		"chat completions": func(cfg aiprovider.Config) aiprovider.Provider { return aiprovider.NewOpenAICompatible(cfg) },
		"messages":         func(cfg aiprovider.Config) aiprovider.Provider { return aiprovider.NewAnthropic(cfg) },
	}
	for name, build := range builds {
		for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			t.Run(fmt.Sprintf("%s, %d", name, status), func(t *testing.T) {
				c := qt.New(t)
				var received, asked atomic.Int32
				other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { received.Add(1) }))
				c.Cleanup(other.Close)
				base := serve(c, http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
					asked.Add(1)
					http.Redirect(w, request, other.URL+"/v1/stolen?sig=s3cret", status)
				}))
				cfg := openAIConfig(base)
				cfg.Headers = map[string]string{"api-key": "s3cr%et/p@ss word"}

				_, err := build(cfg).Chat(context.Background(), hello())

				c.Assert(err, qt.ErrorMatches, `local \(provider_error\): the endpoint sent the request elsewhere: redirect refused: `+
					`http://127.0.0.1:\d+ redirects to another origin, `+other.URL+`; configure that address if it is the one to use`)
				c.Assert(received.Load(), qt.Equals, int32(0))
				c.Assert(asked.Load(), qt.Equals, int32(1), qt.Commentf("the same request is refused the same way, so it is not repeated"))
			})
		}
	}
}

func TestProviders_FollowARedirectInsideTheOrigin(t *testing.T) {
	c := qt.New(t)
	stub := &recorder{body: `{"id":"c1","model":"a-model","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"moved here"}}]}`}
	mux := http.NewServeMux()
	mux.Handle("/v1/", http.RedirectHandler("/v2/chat/completions", http.StatusTemporaryRedirect))
	mux.Handle("/v2/chat/completions", stub.handler())

	answer, err := aiprovider.NewOpenAICompatible(openAIConfig(serve(c, mux))).Chat(context.Background(), hello())

	c.Assert(err, qt.IsNil)
	c.Assert(answer.Message.Content, qt.Equals, "moved here")
}
