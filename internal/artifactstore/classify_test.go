package artifactstore_test

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/testutils"
)

// closingAddress is a listener that accepts each connection and closes it
// before reading a byte: a server that goes away mid-request, and a TLS
// endpoint that ends the handshake.
func closingAddress(c *qt.C) string {
	c.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	return listener.Addr().String()
}

// transportError is the error net/http returns for one GET of target, through
// proxy when proxy is not empty.
func transportError(c *qt.C, target, proxy string) error {
	c.Helper()
	transport := &http.Transport{}
	if proxy != "" {
		proxyURL, err := url.Parse(proxy)
		c.Assert(err, qt.IsNil)
		transport.Proxy = http.ProxyURL(proxyURL)
	}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, target, http.NoBody)
	c.Assert(err, qt.IsNil)
	response, err := client.Do(request)
	if response != nil {
		_ = response.Body.Close()
	}
	return err
}

// The errors net/http itself returns, so the rows read the shapes the
// classification meets rather than shapes a test assembled.
func TestIsUnavailable_TransportErrors(t *testing.T) {
	tests := []struct {
		name   string
		scheme string
		proxy  bool
		want   bool
	}{
		{name: "a server that closes the connection without answering", scheme: "http", want: true},
		{name: "a TLS handshake the server ends", scheme: "https", want: true},
		{name: "a proxy that is not listening", scheme: "http", proxy: true, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			proxies := map[bool]string{false: "", true: "http://" + testutils.RefusedAddress(c)}

			err := transportError(c, test.scheme+"://"+closingAddress(c)+"/app", proxies[test.proxy])

			c.Assert(err, qt.IsNotNil)
			c.Assert(artifactstore.IsUnavailable(err), qt.Equals, test.want, qt.Commentf("%v", err))
		})
	}
}
