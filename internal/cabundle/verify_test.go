package cabundle_test

import (
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cabundle"
	"ptah.run/internal/testpki"
)

// anotherHost is the host the server certificates here name. No client below
// dials it.
const anotherHost = "db.example.test"

// startServer starts a TLS server on the loopback address that answers each
// connection with one byte, until the test ends.
func startServer(c *qt.C, certificate tls.Certificate) string {
	c.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
	})
	c.Assert(err, qt.IsNil)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = conn.Write([]byte{1})
			}()
		}
	}()
	c.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().String()
}

// handshake connects with config and reads the server's byte, which is also
// when a TLS 1.3 client receives the ticket of its session.
func handshake(c *qt.C, address string, config *tls.Config) (tls.ConnectionState, error) {
	c.Helper()
	dialer := &tls.Dialer{NetDialer: &net.Dialer{}, Config: config}
	conn, err := dialer.DialContext(c.Context(), "tcp", address)
	if err != nil {
		return tls.ConnectionState{}, err
	}
	defer func() { _ = conn.Close() }()
	_, err = io.ReadFull(conn, make([]byte, 1))
	c.Assert(err, qt.IsNil)
	return conn.(*tls.Conn).ConnectionState(), nil
}

// authorityOnly is a client that trusts roots and compares no host name.
func authorityOnly(roots *x509.CertPool, version uint16, sessions tls.ClientSessionCache) *tls.Config {
	config := &tls.Config{
		ServerName:         "127.0.0.1",
		MinVersion:         version,
		MaxVersion:         version,
		RootCAs:            roots,
		ClientSessionCache: sessions,
	}
	cabundle.VerifyAuthorityOnly(config)
	return config
}

var tlsVersions = []struct {
	name    string
	version uint16
}{
	{name: "TLS 1.2", version: tls.VersionTLS12},
	{name: "TLS 1.3", version: tls.VersionTLS13},
}

func TestVerifyAuthorityOnly_HappyPath(t *testing.T) {
	for _, test := range tlsVersions {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			trusted, err := testpki.NewAuthority("cabundle trusted")
			c.Assert(err, qt.IsNil)
			leaf, err := trusted.Issue(anotherHost)
			c.Assert(err, qt.IsNil)

			state, err := handshake(c, startServer(c, leaf.TLS), authorityOnly(trusted.Pool(), test.version, nil))

			c.Assert(err, qt.IsNil)
			c.Assert(state.Version, qt.Equals, test.version)
		})
	}
}

// TestVerifyAuthorityOnly_HappyPath_KeyOutsideFIPS accepts an authority whose
// key FIPS 140-3 mode does not allow, because this process does not run in it.
func TestVerifyAuthorityOnly_HappyPath_KeyOutsideFIPS(t *testing.T) {
	c := qt.New(t)
	authority, err := testpki.NewAuthorityOnCurve("cabundle P-224", elliptic.P224())
	c.Assert(err, qt.IsNil)
	leaf, err := authority.Issue(anotherHost)
	c.Assert(err, qt.IsNil)

	_, err = handshake(c, startServer(c, leaf.TLS), authorityOnly(authority.Pool(), tls.VersionTLS13, nil))

	c.Assert(err, qt.IsNil)
}

// TestVerifyAuthorityOnly_FailurePath_ResumedSession verifies the server of a
// resumed session again. The client below resumes a session it opened under one
// authority after it trusts only another, and a check made on full handshakes
// alone would let the server in.
func TestVerifyAuthorityOnly_FailurePath_ResumedSession(t *testing.T) {
	for _, test := range tlsVersions {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			trusted, err := testpki.NewAuthority("cabundle trusted")
			c.Assert(err, qt.IsNil)
			other, err := testpki.NewAuthority("cabundle other")
			c.Assert(err, qt.IsNil)
			leaf, err := trusted.Issue(anotherHost)
			c.Assert(err, qt.IsNil)
			address := startServer(c, leaf.TLS)
			sessions := tls.NewLRUClientSessionCache(1)
			_, err = handshake(c, address, authorityOnly(trusted.Pool(), test.version, sessions))
			c.Assert(err, qt.IsNil)
			resumed, err := handshake(c, address, authorityOnly(trusted.Pool(), test.version, sessions))
			c.Assert(err, qt.IsNil)
			c.Assert(resumed.DidResume, qt.IsTrue)

			_, err = handshake(c, address, authorityOnly(other.Pool(), test.version, sessions))

			c.Assert(err, qt.ErrorAs, new(x509.UnknownAuthorityError))
		})
	}
}

// TestVerifyAuthorityOnly_FailurePath_NoRoots trusts nobody where the config
// names no authority, rather than the authorities of the system.
func TestVerifyAuthorityOnly_FailurePath_NoRoots(t *testing.T) {
	c := qt.New(t)
	authority, err := testpki.NewAuthority("cabundle no roots")
	c.Assert(err, qt.IsNil)
	leaf, err := authority.Issue("127.0.0.1")
	c.Assert(err, qt.IsNil)
	config := authorityOnly(nil, tls.VersionTLS13, nil)

	_, err = handshake(c, startServer(c, leaf.TLS), config)

	c.Assert(err, qt.ErrorAs, new(x509.UnknownAuthorityError))
	c.Assert(config.RootCAs, qt.IsNotNil)
}
