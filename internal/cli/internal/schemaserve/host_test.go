package schemaserve_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/schemaserve"
)

func TestGuardHost(t *testing.T) {
	tests := []struct {
		name, bound, host string
		want              int
	}{
		{name: "foreign name", bound: "127.0.0.1", host: "elsewhere.example:7070", want: http.StatusForbidden},
		{name: "foreign address", bound: "::1", host: "192.0.2.1", want: http.StatusForbidden},
		{name: "IPv4", bound: "127.0.0.1", host: "127.0.0.1:7070", want: http.StatusNoContent},
		{name: "IPv6", bound: "::1", host: "[::1]:7070", want: http.StatusNoContent},
		{name: "IPv6 without port", bound: "::1", host: "[::1]", want: http.StatusNoContent},
		{name: "local name", bound: "::1", host: "LOCALHOST:7070", want: http.StatusNoContent},
		{name: "configured name", bound: "127.0.0.1", host: "schema.test", want: http.StatusNoContent},
		{name: "explicit wider bind", bound: "0.0.0.0", host: "elsewhere.example", want: http.StatusNoContent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			called := false
			next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				w.WriteHeader(http.StatusNoContent)
			})
			handler := schemaserve.GuardHost(&net.TCPAddr{IP: net.ParseIP(tt.bound)}, "schema.test:7070", next)
			recorder := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tt.host
			handler.ServeHTTP(recorder, req)
			c.Assert(recorder.Code, qt.Equals, tt.want)
			c.Assert(called, qt.Equals, tt.want == http.StatusNoContent)
		})
	}
}
