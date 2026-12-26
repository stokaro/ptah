package httpguard_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/httpguard"
)

// post sends a body and a credential to address through a client that follows
// redirects by the policy under test.
func post(c *qt.C, address string) (*http.Response, error) {
	c.Helper()
	request, err := http.NewRequestWithContext(c.Context(), http.MethodPost, address, strings.NewReader("source text"))
	c.Assert(err, qt.IsNil)
	request.Header.Set("X-Api-Key", "s3cr%et/p@ss word")
	client := &http.Client{CheckRedirect: httpguard.SameOrigin}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	c.Cleanup(func() { c.Assert(response.Body.Close(), qt.IsNil) })
	return response, nil
}

func TestSameOrigin_FollowsARedirectInsideTheOrigin(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			c := qt.New(t)
			var body, key string
			mux := http.NewServeMux()
			mux.Handle("/old", http.RedirectHandler("/new", status))
			mux.HandleFunc("/new", func(_ http.ResponseWriter, request *http.Request) {
				read, _ := io.ReadAll(request.Body)
				body, key = string(read), request.Header.Get("X-Api-Key")
			})
			server := httptest.NewServer(mux)
			c.Cleanup(server.Close)

			response, err := post(c, server.URL+"/old")

			c.Assert(err, qt.IsNil)
			c.Assert(response.StatusCode, qt.Equals, http.StatusOK)
			c.Assert(body, qt.Equals, "source text")
			c.Assert(key, qt.Equals, "s3cr%et/p@ss word")
		})
	}
}

func TestSameOrigin_RefusesARedirectToAnotherOrigin(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			c := qt.New(t)
			var received atomic.Int32
			other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { received.Add(1) }))
			c.Cleanup(other.Close)
			server := httptest.NewServer(http.RedirectHandler(other.URL+"/v1?token=s3cr%2Fet", status))
			c.Cleanup(server.Close)

			_, err := post(c, server.URL)

			c.Assert(err, qt.ErrorIs, httpguard.ErrRedirect)
			refused, ok := errors.AsType[*url.Error](err)
			c.Assert(ok, qt.IsTrue)
			c.Assert(refused.Err, qt.ErrorMatches,
				`redirect refused: `+server.URL+` redirects to another origin, `+other.URL+`; configure that address if it is the one to use`)
			c.Assert(received.Load(), qt.Equals, int32(0))
		})
	}
}

func TestSameOrigin_RefusesARedirectWithoutEnd(t *testing.T) {
	c := qt.New(t)
	var received atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		received.Add(1)
		http.Redirect(w, request, "/again", http.StatusTemporaryRedirect)
	}))
	c.Cleanup(server.Close)

	_, err := post(c, server.URL)

	c.Assert(err, qt.ErrorIs, httpguard.ErrRedirect)
	c.Assert(err, qt.ErrorMatches, `(?s).* redirected 10 times`)
	c.Assert(received.Load(), qt.Equals, int32(10))
}

// A redirect target is an address a server wrote, so its error is the one
// place where a presigned URL reaches a log.
func TestRedactError_HidesTheCredentialsOfAnAddress(t *testing.T) {
	tests := []struct {
		name     string
		location string
		want     string
	}{
		{
			name:     "a signed query",
			location: "http://127.0.0.1:1/obj?X-Amz-Signature=s3cr%2Fet&part=1",
			want:     `Post "http://127.0.0.1:1/obj\?REDACTED": dial tcp 127.0.0.1:1: .*`,
		},
		{
			name:     "a token as the user",
			location: "http://s3cr%25et@127.0.0.1:1/obj",
			want:     `Post "http://REDACTED@127.0.0.1:1/obj": dial tcp 127.0.0.1:1: .*`,
		},
		{
			name:     "a password",
			location: "http://app:" + "s3cr%40et" + "@127.0.0.1:1/obj",
			want:     `Post "http://REDACTED@127.0.0.1:1/obj": dial tcp 127.0.0.1:1: .*`,
		},
		{
			name:     "an address that does not parse",
			location: "http://app:" + "s3cr%et" + "@127.0.0.1:1/obj?sig=s3cret",
			want:     `Post "http://127.0.0.1:[0-9]+": failed to parse Location header of the answer`,
		},
		{
			name:     "an address with nothing to hide",
			location: "http://127.0.0.1:1/a@b/obj",
			want:     `Post "http://127.0.0.1:1/a@b/obj": dial tcp 127.0.0.1:1: .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", test.location)
				w.WriteHeader(http.StatusTemporaryRedirect)
			}))
			c.Cleanup(server.Close)
			request, err := http.NewRequestWithContext(c.Context(), http.MethodPost, server.URL, http.NoBody)
			c.Assert(err, qt.IsNil)

			_, err = http.DefaultClient.Do(request) //nolint:bodyclose // the request fails, so there is no body

			got := httpguard.RedactError(err)
			c.Assert(got, qt.ErrorMatches, test.want)
			c.Assert(got.Error(), qt.Not(qt.Contains), "s3cr")
		})
	}
}

func TestRedactError_ReachesEveryErrorOfTheChain(t *testing.T) {
	c := qt.New(t)
	first := &url.Error{Op: "Get", URL: "https://a.example/x?sig=s3cret", Err: errors.New("no route")}
	second := &url.Error{Op: "Get", URL: "https://b.example/y", Err: errors.New("no answer")}

	got := httpguard.RedactError(errors.Join(first, second))

	c.Assert(got.Error(), qt.Equals, "Get \"https://a.example/x?REDACTED\": no route\nGet \"https://b.example/y\": no answer")
	c.Assert(httpguard.RedactError(nil), qt.IsNil)
}
