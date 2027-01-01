package cabundle

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"slices"
)

// VerifyAuthorityOnly makes config accept a server whose certificate chains to
// config.RootCAs, whichever host the certificate names. The chain, the validity
// dates and the use for server authentication are verified as crypto/tls
// verifies them, with the intermediate certificates the server presents.
//
// crypto/tls has no setting that leaves out the host name alone, so its own
// verification is turned off and replaced by a VerifyConnection callback. Both
// are set here, so a caller cannot set one without the other. The callback also
// runs on a resumed session, where VerifyPeerCertificate does not.
//
// In the FIPS 140-3 mode of Go, crypto/tls also refuses a chain with a key that
// mode does not allow, and so does the callback. The other process-wide policy,
// the tlsauth setting of GODEBUG, reaches the server's own certificate alone
// here, and not the authorities above it.
//
// A config without RootCAs trusts nothing here. It does not stand for the
// authorities of the system: they sign certificates for every host, so one of
// theirs says nothing about the server unless its host name is compared.
func VerifyAuthorityOnly(config *tls.Config) {
	if config.RootCAs == nil {
		config.RootCAs = x509.NewCertPool()
	}
	roots := config.RootCAs
	config.InsecureSkipVerify = true // #nosec G402 -- verifyAuthority makes every check but the host name
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return verifyAuthority(state.PeerCertificates, roots)
	}
}

// verifyAuthority checks the certificates a server presented, its own first.
// The error is the type crypto/tls returns for its own verification, so a
// caller that classifies one classifies the other.
func verifyAuthority(presented []*x509.Certificate, roots *x509.CertPool) error {
	if len(presented) == 0 {
		return errors.New("tls: the server presented no certificate")
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range presented[1:] {
		intermediates.AddCert(certificate)
	}
	chains, err := presented[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err == nil && fips140.Enabled() && !slices.ContainsFunc(chains, allowedByFIPS) {
		err = errors.New("no certificate chain has only keys that FIPS 140-3 mode allows")
	}
	if err != nil {
		return &tls.CertificateVerificationError{UnverifiedCertificates: presented, Err: err}
	}
	return nil
}

// allowedByFIPS reports whether crypto/tls allows every key of chain in FIPS
// 140-3 mode. It exports no such answer, so the kinds are listed here. A kind
// this list lacks is refused: crypto/tls also allows ML-DSA, which the oldest Go
// release Ptah compiles with does not have.
func allowedByFIPS(chain []*x509.Certificate) bool {
	return !slices.ContainsFunc(chain, func(certificate *x509.Certificate) bool {
		switch key := certificate.PublicKey.(type) {
		case *rsa.PublicKey:
			return key.N.BitLen() < 2048
		case *ecdsa.PublicKey:
			return !slices.Contains([]elliptic.Curve{elliptic.P256(), elliptic.P384(), elliptic.P521()}, key.Curve)
		case ed25519.PublicKey:
			return false
		default:
			return true
		}
	})
}
