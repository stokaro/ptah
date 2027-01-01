package mysqlconnect_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/testpki"
)

// ssl-mode=VERIFY_CA leaves out one check, the host name. Each test here runs
// against the fake server of ca_bundle_test.go, whose access-denied answer
// arrives only over a TLS connection the client verified.

// anotherHost is the host the certificates name. The URLs dial 127.0.0.1.
const anotherHost = "db.example.test"

// modeURL is caURL with ssl-mode set to mode.
func modeURL(scheme, address, bundle, mode string) string {
	return caURL(scheme, address, bundle, "ssl-mode="+mode+"&")
}

// withIntermediate is leaf as a server presents it beside the certificate of
// the intermediate authority that signed it.
func withIntermediate(leaf tls.Certificate, intermediate *testpki.Authority) tls.Certificate {
	block, _ := pem.Decode(intermediate.CertificatePEM())
	leaf.Certificate = append(leaf.Certificate, block.Bytes)
	return leaf
}

// refusedLogin is the outcome of a connection whose server was verified.
func refusedLogin(c *qt.C, err error) {
	c.Helper()
	var refused *mysqldriver.MySQLError
	c.Assert(err, qt.ErrorAs, &refused)
	c.Assert(refused.Number, qt.Equals, uint16(accessDenied))
}

// TestConnect_VerifyCA_HappyPath accepts a certificate for another host that
// the bundle's authority signed, in every URL form and spelling.
func TestConnect_VerifyCA_HappyPath(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect verify CA")
	server := startFakeServer(c, issue(c, authority, anotherHost))
	tests := []struct {
		name string
		url  string
	}{
		{name: "URL form", url: modeURL("mysql", server.address, bundle, "VERIFY_CA")},
		{name: "driver form", url: modeURL("maria", "tcp("+server.address+")", bundle, "VERIFY_CA")},
		{name: "lowercase with a hyphen", url: modeURL("mariadb", server.address, bundle, "verify-ca")},
		{name: "beside tls=true", url: modeURL("mysql", server.address, bundle, "VERIFY_CA&tls=true")},
		{name: "another spelling of the name", url: caURL("mysql", server.address, bundle, "SSL_MODE=Verify_CA&")},
		{name: "a port with no host", url: modeURL("mysql", server.at(c, ""), bundle, "VERIFY_CA")},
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

// TestConnect_VerifyCA_HappyPath_Database keeps the mode in the URL of another
// database on the same server, as a scratch database is reached.
func TestConnect_VerifyCA_HappyPath_Database(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect verify CA scratch")
	server := startFakeServer(c, issue(c, authority, anotherHost))
	for _, test := range []struct{ name, address string }{
		{name: "URL form", address: server.address},
		{name: "driver form", address: "tcp(" + server.address + ")"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := atlasurl.ParseMySQLURL(modeURL("mysql", test.address, bundle, "VERIFY_CA"))
			c.Assert(err, qt.IsNil)

			refusedLogin(c, connect(c, parsed.WithDatabase("scratch")))
			refusedLogin(c, connect(c, parsed.URL().String()))
		})
	}
}

// TestConnect_VerifyCA_HappyPath_Intermediate links the server's certificate to
// the bundle through an intermediate authority the server presents.
func TestConnect_VerifyCA_HappyPath_Intermediate(t *testing.T) {
	c := qt.New(t)
	root, bundle := newAuthority(c, "mysqlconnect root")
	intermediate, err := root.NewIntermediate("mysqlconnect intermediate")
	c.Assert(err, qt.IsNil)
	server := startFakeServer(c, withIntermediate(issue(c, intermediate, anotherHost), intermediate))

	err = connect(c, modeURL("mysql", server.address, bundle, "VERIFY_CA"))

	refusedLogin(c, err)
	c.Assert(server.handshakes.Load(), qt.Equals, int32(1))
}

// TestConnect_VerifyCA_HappyPath_ClientCertificate sends the client identity to
// a server whose certificate names another host.
func TestConnect_VerifyCA_HappyPath_ClientCertificate(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect verify CA mutual")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	server := startTLSServer(c, "127.0.0.1", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{issue(c, authority, anotherHost)},
		ClientCAs:    authority.Pool(),
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})

	err = connect(c, modeURL("mysql", server.address, bundle, "VERIFY_CA&"+clientParams(c, client).Encode()))

	refusedLogin(c, err)
	c.Assert(server.handshakes.Load(), qt.Equals, int32(1))
}

// TestConnect_VerifyIdentity_HappyPath spells out what a URL without ssl-mode
// does.
func TestConnect_VerifyIdentity_HappyPath(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect verify identity")
	server := startFakeServer(c, issue(c, authority, "127.0.0.1"))

	err := connect(c, modeURL("mysql", server.address, bundle, "VERIFY_IDENTITY"))

	refusedLogin(c, err)
	c.Assert(server.handshakes.Load(), qt.Equals, int32(1))
}

// TestConnect_VerifyIdentity_FailurePath compares the host name where the URL
// does not ask to leave that out. The same server is accepted with VERIFY_CA.
func TestConnect_VerifyIdentity_FailurePath(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect verify identity mismatch")
	server := startFakeServer(c, issue(c, authority, anotherHost))
	for _, test := range []struct{ name, extra string }{
		{name: "no ssl-mode"},
		{name: "tls=true", extra: "tls=true&"},
		{name: "ssl-mode", extra: "ssl-mode=VERIFY_IDENTITY&"},
		{name: "ssl-mode beside tls=true", extra: "ssl_mode=verify-identity&tls=true&"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := connect(c, caURL("mysql", server.address, bundle, test.extra))

			c.Assert(err, qt.ErrorAs, new(x509.HostnameError))
			c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
		})
	}
}

// TestConnect_VerifyIdentity_FailurePath_SystemRoots verifies against the
// authorities of the system when the URL names no bundle. The server's private
// authority is none of them.
func TestConnect_VerifyIdentity_FailurePath_SystemRoots(t *testing.T) {
	c := qt.New(t)
	authority, _ := newAuthority(c, "mysqlconnect verify identity private")
	server := startFakeServer(c, issue(c, authority, "127.0.0.1"))
	for _, test := range []struct{ name, address string }{
		{name: "URL form", address: server.address},
		{name: "driver form", address: "tcp(" + server.address + ")"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := connect(c, "mysql://app@"+test.address+"/shop?ssl-mode=VERIFY_IDENTITY")

			c.Assert(err, qt.ErrorAs, new(*tls.CertificateVerificationError))
			c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
		})
	}
}

// TestConnect_VerifyCA_FailurePath_Authority refuses a server the bundle does
// not vouch for: the host name is the only check the mode leaves out.
func TestConnect_VerifyCA_FailurePath_Authority(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect trusted")
	other, _ := newAuthority(c, "mysqlconnect other")
	intermediate, err := authority.NewIntermediate("mysqlconnect unsent intermediate")
	c.Assert(err, qt.IsNil)
	selfSigned, err := testpki.SelfSigned("127.0.0.1")
	c.Assert(err, qt.IsNil)
	tests := []struct {
		name string
		// presented names the dialed host where it can, so the host name is
		// never the reason of a refusal.
		presented tls.Certificate
	}{
		{name: "another authority", presented: issue(c, other, "127.0.0.1")},
		{name: "another authority the server presents itself", presented: withIntermediate(issue(c, other, "127.0.0.1"), other)},
		{name: "self-signed", presented: selfSigned.TLS},
		{name: "an intermediate the server does not present", presented: issue(c, intermediate, "127.0.0.1")},
		{name: "another authority beside the trusted one", presented: withIntermediate(issue(c, other, "127.0.0.1"), authority)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := startFakeServer(c, test.presented)

			err := connect(c, modeURL("mysql", server.address, bundle, "VERIFY_CA"))

			c.Assert(err, qt.ErrorAs, new(x509.UnknownAuthorityError))
			c.Assert(err, qt.ErrorAs, new(*tls.CertificateVerificationError))
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*`+password+`.*`)
			c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
		})
	}
}

// TestConnect_VerifyCA_FailurePath_Certificate refuses a certificate the
// bundle's authority signed and a server must not present.
func TestConnect_VerifyCA_FailurePath_Certificate(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect refused certificate")
	expired, err := authority.IssueExpired("127.0.0.1")
	c.Assert(err, qt.IsNil)
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	tests := []struct {
		name      string
		presented tls.Certificate
		want      x509.InvalidReason
	}{
		{name: "expired", presented: expired.TLS, want: x509.Expired},
		{name: "for client authentication only", presented: client.TLS, want: x509.IncompatibleUsage},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := startFakeServer(c, test.presented)

			err := connect(c, modeURL("mysql", server.address, bundle, "VERIFY_CA"))

			var invalid x509.CertificateInvalidError
			c.Assert(err, qt.ErrorAs, &invalid)
			c.Assert(invalid.Reason, qt.Equals, test.want)
			c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
		})
	}
}

// TestConnect_SSLMode_FailurePath_Plaintext never continues without TLS when
// the server offers none.
func TestConnect_SSLMode_FailurePath_Plaintext(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "mysqlconnect no TLS")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	server := startPlaintextServer(c)
	for _, test := range []struct{ name, query string }{
		{name: "VERIFY_IDENTITY with the system's authorities", query: "ssl-mode=VERIFY_IDENTITY"},
		{name: "VERIFY_IDENTITY with a bundle", query: "ssl-mode=VERIFY_IDENTITY&ssl-ca=" + url.QueryEscape(bundle)},
		{name: "VERIFY_CA", query: "ssl-mode=VERIFY_CA&ssl-ca=" + url.QueryEscape(bundle)},
		{name: "REQUIRED", query: "ssl-mode=REQUIRED"},
		{name: "REQUIRED with a client certificate", query: "ssl-mode=REQUIRED&" + clientParams(c, client).Encode()},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := connect(c, "mysql://app@"+server.address+"/shop?"+test.query)

			c.Assert(err, qt.ErrorIs, mysqldriver.ErrNoTLS)
			c.Assert(server.logins.Load(), qt.Equals, int32(0))
		})
	}
}
