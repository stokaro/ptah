package mysqlconnect_test

import (
	"crypto/tls"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/testpki"
)

// ssl-mode=REQUIRED asks for encryption and verifies nothing about the server,
// so each server here presents a certificate no other level accepts.

// TestConnect_Required_HappyPath accepts any certificate, in every URL form and
// spelling.
func TestConnect_Required_HappyPath(t *testing.T) {
	c := qt.New(t)
	selfSigned, err := testpki.SelfSigned(anotherHost)
	c.Assert(err, qt.IsNil)
	server := startFakeServer(c, selfSigned.TLS)
	tests := []struct {
		name string
		url  string
	}{
		{name: "URL form", url: "mysql://app@" + server.address + "/shop?ssl-mode=REQUIRED"},
		{name: "driver form", url: "maria://app@tcp(" + server.address + ")/shop?ssl-mode=REQUIRED"},
		{name: "another spelling", url: "mariadb://app@" + server.address + "/shop?SSL_MODE=required"},
		{name: "beside tls=skip-verify", url: "mysql://app@" + server.address + "/shop?tls=skip-verify&ssl-mode=REQUIRED"},
		{name: "a port with no host", url: "mysql://app@" + server.at(c, "") + "/shop?ssl-mode=REQUIRED"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := server.handshakes.Load()

			err := connect(c, test.url)

			refusedLogin(c, err)
			c.Assert(server.handshakes.Load(), qt.Equals, before+1)
		})
	}
}

// startMutualServer starts a server that presents a self-signed certificate and
// completes a handshake only with a client whose certificate authority signed.
func startMutualServer(c *qt.C, authority *testpki.Authority) *fakeServer {
	c.Helper()
	selfSigned, err := testpki.SelfSigned(anotherHost)
	c.Assert(err, qt.IsNil)
	return startTLSServer(c, "127.0.0.1", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{selfSigned.TLS},
		ClientCAs:    authority.Pool(),
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
}

// TestConnect_Required_HappyPath_ClientCertificate presents the client
// certificate to a server nobody can verify, and keeps both in the URL of
// another database on that server.
func TestConnect_Required_HappyPath_ClientCertificate(t *testing.T) {
	c := qt.New(t)
	authority, _ := newAuthority(c, "mysqlconnect required clients")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	query := "/shop?ssl-mode=REQUIRED&" + clientParams(c, client).Encode()
	server := startMutualServer(c, authority)
	for _, test := range []struct{ name, url string }{
		{name: "URL form", url: "mysql://app@" + server.address + query},
		{name: "driver form", url: "mariadb://app@tcp(" + server.address + ")" + query},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := server.handshakes.Load()
			parsed, err := atlasurl.ParseMySQLURL(test.url)
			c.Assert(err, qt.IsNil)

			refusedLogin(c, connect(c, test.url))
			refusedLogin(c, connect(c, parsed.WithDatabase("scratch")))
			refusedLogin(c, connect(c, parsed.URL().String()))

			c.Assert(server.handshakes.Load(), qt.Equals, before+3)
		})
	}
}

// TestConnect_ClientCertificate_FailurePath_NoMode verifies the server where
// the URL names a client certificate and no mode: the certificate alone does
// not ask for less.
func TestConnect_ClientCertificate_FailurePath_NoMode(t *testing.T) {
	c := qt.New(t)
	authority, _ := newAuthority(c, "mysqlconnect pair alone")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	server := startMutualServer(c, authority)

	err = connect(c, "mysql://app@"+server.address+"/shop?"+clientParams(c, client).Encode())

	c.Assert(err, qt.ErrorAs, new(*tls.CertificateVerificationError))
	c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
}
