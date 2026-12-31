package mysqlconnect_test

import (
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/testpki"
)

func clientParams(c *qt.C, client testpki.Leaf) url.Values {
	c.Helper()
	dir := c.TempDir()
	cert, key := filepath.Join(dir, "client+1.pem"), filepath.Join(dir, "client key.pem")
	c.Assert(os.WriteFile(cert, client.CertificatePEM, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(key, client.KeyPEM, 0o600), qt.IsNil)
	return url.Values{"ssl-cert": {cert}, "ssl-key": {key}}
}

func TestConnect_ClientCertificate_HappyPath(t *testing.T) {
	c := qt.New(t)
	serverCA, bundle := newAuthority(c, "server CA")
	clientCA, _ := newAuthority(c, "client CA")
	client, err := clientCA.IssueClient("application")
	c.Assert(err, qt.IsNil)
	client.CertificatePEM = append(client.CertificatePEM, clientCA.CertificatePEM()...)
	params := clientParams(c, client)
	server := startTLSServer(c, "127.0.0.1", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{issue(c, serverCA, "127.0.0.1")},
		ClientCAs:    clientCA.Pool(),
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	for _, test := range []struct{ scheme, address string }{
		{"mysql", server.address},
		{"mariadb", server.address},
		{"maria", "tcp(" + server.address + ")"},
	} {
		t.Run(test.scheme, func(t *testing.T) {
			c := qt.New(t)
			before := server.handshakes.Load()
			raw := caURL(test.scheme, test.address, bundle, params.Encode()+"&tls=true&")
			parsed, err := atlasurl.ParseMySQLURL(raw)
			c.Assert(err, qt.IsNil)
			// This server reports a login error only after it verifies the client.
			for _, target := range []string{raw, parsed.WithDatabase("scratch")} {
				err := connect(c, target)
				var refused *mysqldriver.MySQLError
				c.Assert(err, qt.ErrorAs, &refused)
				c.Assert(refused.Number, qt.Equals, uint16(accessDenied))
			}
			c.Assert(server.handshakes.Load(), qt.Equals, before+2)
		})
	}
}

func TestConnect_ClientCertificate_FailurePath_Server(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "private CA")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	params := clientParams(c, client)
	server := startFakeServer(c, issue(c, authority, "wrong.invalid"))
	err = connect(c, caURL("mysql", server.address, bundle, params.Encode()+"&"))
	c.Assert(err, qt.ErrorAs, new(x509.HostnameError))
	c.Assert(server.handshakes.Load(), qt.Equals, int32(0))
	untrusted := startFakeServer(c, issue(c, authority, "127.0.0.1"))
	_, unrelated := newAuthority(c, "unrelated CA")
	err = connect(c, caURL("maria", untrusted.address, unrelated, params.Encode()+"&"))
	c.Assert(err, qt.ErrorAs, new(x509.UnknownAuthorityError))
	// System trust stores can report a platform-specific cause inside the TLS error.
	err = connect(c, "maria://app@"+untrusted.address+"/shop?"+params.Encode())
	c.Assert(err, qt.ErrorAs, new(*tls.CertificateVerificationError))
	c.Assert(untrusted.handshakes.Load(), qt.Equals, int32(0))
}

func TestConnect_ClientCertificate_FailurePath_Files(t *testing.T) {
	c := qt.New(t)
	authority, bundle := newAuthority(c, "private CA")
	client, err := authority.IssueClient("application")
	c.Assert(err, qt.IsNil)
	other, err := authority.IssueClient("another application")
	c.Assert(err, qt.IsNil)
	files := clientParams(c, client)
	wrong := clientParams(c, other)
	missing := filepath.Join(c.TempDir(), "absent.pem")
	damaged := filepath.Join(c.TempDir(), "damaged.pem")
	c.Assert(os.WriteFile(damaged, []byte("private test data"), 0o600), qt.IsNil)
	broken := filepath.Join(c.TempDir(), "broken-chain.pem")
	truncated := filepath.Join(c.TempDir(), "truncated-chain.pem")
	truncatedKey := filepath.Join(c.TempDir(), "truncated-key.pem")
	c.Assert(os.WriteFile(broken, append(client.CertificatePEM, []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")...), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(truncated, append(client.CertificatePEM, []byte("-----BEGIN CERTIFICATE-----\nMIIB")...), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(truncatedKey, append(client.KeyPEM, []byte("-----BEGIN PRIVATE KEY-----\nprivate test data")...), 0o600), qt.IsNil)
	for _, test := range []struct{ name, cert, key string }{
		{"missing key", files.Get("ssl-cert"), missing},
		{"missing certificate", missing, files.Get("ssl-key")},
		{"damaged key", files.Get("ssl-cert"), damaged},
		{"damaged certificate", damaged, files.Get("ssl-key")},
		{"unmatched pair", files.Get("ssl-cert"), wrong.Get("ssl-key")},
		{"damaged intermediate", broken, files.Get("ssl-key")},
		{"truncated certificate after leaf", truncated, files.Get("ssl-key")},
		{"truncated block after key", files.Get("ssl-cert"), truncatedKey},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := startFakeServer(c, issue(c, authority, "127.0.0.1"))
			query := url.Values{"ssl-cert": {test.cert}, "ssl-key": {test.key}}
			err := connect(c, caURL("mysql", server.address, bundle, query.Encode()+"&"))
			c.Check(server.accepted.Load(), qt.Equals, int32(0))
			c.Assert(err, qt.ErrorMatches, `.*ssl-cert and ssl-key.*`)
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*(PRIVATE KEY|private test data|`+password+`).*`)
		})
	}
}
