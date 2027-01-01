//go:debug fips140=on

// Package fipsmode_test drives cabundle.VerifyAuthorityOnly in the FIPS 140-3
// mode of Go. The mode is chosen when a process starts and holds for all of it,
// so the test has a test binary of its own.
package fipsmode_test

import (
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/tls"
	"crypto/x509"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cabundle"
	"ptah.run/internal/testpki"
)

// presented issues a certificate for another host and hands it to the check, as
// a TLS client does with what a server presents.
func presented(c *qt.C, authority *testpki.Authority) error {
	c.Helper()
	c.Assert(fips140.Enabled(), qt.IsTrue)
	leaf, err := authority.Issue("db.example.test")
	c.Assert(err, qt.IsNil)
	config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: authority.Pool()}
	cabundle.VerifyAuthorityOnly(config)
	return config.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf.Certificate}})
}

func TestVerifyAuthorityOnly_FIPSMode_HappyPath(t *testing.T) {
	c := qt.New(t)
	authority, err := testpki.NewAuthority("fipsmode allowed")
	c.Assert(err, qt.IsNil)

	c.Assert(presented(c, authority), qt.IsNil)
}

// TestVerifyAuthorityOnly_FIPSMode_FailurePath refuses an authority whose key
// the mode does not allow, as crypto/tls refuses it where it verifies the
// server itself.
func TestVerifyAuthorityOnly_FIPSMode_FailurePath(t *testing.T) {
	c := qt.New(t)
	authority, err := testpki.NewAuthorityOnCurve("fipsmode refused", elliptic.P224())
	c.Assert(err, qt.IsNil)

	err = presented(c, authority)

	c.Assert(err, qt.ErrorAs, new(*tls.CertificateVerificationError))
	c.Assert(err, qt.ErrorMatches, `tls: failed to verify certificate: no certificate chain has only keys that FIPS 140-3 mode allows`)
}
