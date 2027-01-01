// Package testpki generates certificate authorities and server certificates
// for tests that exercise TLS verification.
//
// Every key is generated when a test asks for one and lives only in its
// memory and its temporary directory, so the repository carries no private
// key. The unit tests of internal/cabundle and internal/connector/mysqlconnect
// use it, and so does the live MySQL test under integration/, which installs a
// server certificate into a disposable server.
package testpki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

// validity is how long every certificate here is valid, starting an hour in
// the past so a clock a little behind the test's still accepts it.
const validity = 24 * time.Hour

// Authority is a certificate authority, self-signed or signed by another.
type Authority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	der         []byte
}

// NewAuthority generates a self-signed authority whose subject is commonName.
func NewAuthority(commonName string) (*Authority, error) {
	return newAuthority(commonName, elliptic.P256(), nil)
}

// NewAuthorityOnCurve is [NewAuthority] with a key on curve. FIPS 140-3 mode
// allows no key on P-224.
func NewAuthorityOnCurve(commonName string, curve elliptic.Curve) (*Authority, error) {
	return newAuthority(commonName, curve, nil)
}

// NewIntermediate generates an authority that a signs. A server whose
// certificate the intermediate issued presents both, because a client that
// trusts a alone cannot link the two without it.
func (a *Authority) NewIntermediate(commonName string) (*Authority, error) {
	return newAuthority(commonName, elliptic.P256(), a)
}

// newAuthority generates an authority with a key on curve, signed by parent, or
// by itself when parent is nil.
func newAuthority(commonName string, curve elliptic.Curve, parent *Authority) (*Authority, error) {
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate authority key: %w", err)
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(validity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent.certificate, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		return nil, fmt.Errorf("create authority certificate: %w", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("parse authority certificate: %w", err)
	}
	return &Authority{certificate: certificate, key: key, der: der}, nil
}

// CertificatePEM is the authority's certificate in PEM, the content of a CA
// bundle that trusts it.
func (a *Authority) CertificatePEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.der})
}

// Pool is a pool holding the authority's certificate alone.
func (a *Authority) Pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.certificate)
	return pool
}

// Leaf is a server or client certificate and its key.
type Leaf struct {
	// Certificate is the parsed certificate.
	Certificate *x509.Certificate
	// CertificatePEM is the certificate in PEM.
	CertificatePEM []byte
	// KeyPEM is the private key in PKCS #8 PEM.
	KeyPEM []byte
	// TLS is the pair as a TLS peer presents it.
	TLS tls.Certificate
}

// Issue signs a server certificate valid for hosts: each is an IP address or
// a DNS name, and becomes a subject alternative name of that kind. The
// subject's common name is the first host, which no current verifier reads
// as a host name.
func (a *Authority) Issue(hosts ...string) (Leaf, error) {
	return issueServer(a, time.Now().Add(validity), hosts)
}

// IssueExpired is [Authority.Issue] with a validity that ended a minute ago.
func (a *Authority) IssueExpired(hosts ...string) (Leaf, error) {
	return issueServer(a, time.Now().Add(-time.Minute), hosts)
}

// SelfSigned generates a server certificate for hosts that no authority
// signed.
func SelfSigned(hosts ...string) (Leaf, error) {
	return issueServer(nil, time.Now().Add(validity), hosts)
}

// IssueClient signs a certificate for client authentication only.
func (a *Authority) IssueClient(name string) (Leaf, error) {
	return issue(a, name, x509.ExtKeyUsageClientAuth, time.Now().Add(validity), nil)
}

func issueServer(signer *Authority, notAfter time.Time, hosts []string) (Leaf, error) {
	if len(hosts) == 0 {
		return Leaf{}, errors.New("issue a server certificate: name at least one host")
	}
	return issue(signer, hosts[0], x509.ExtKeyUsageServerAuth, notAfter, hosts)
}

// issue generates a leaf certificate signed by signer, or by its own key when
// signer is nil.
func issue(signer *Authority, name string, usage x509.ExtKeyUsage, notAfter time.Time, hosts []string) (Leaf, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Leaf{}, fmt.Errorf("generate leaf key: %w", err)
	}
	serial, err := serialNumber()
	if err != nil {
		return Leaf{}, err
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
			continue
		}
		template.DNSNames = append(template.DNSNames, host)
	}
	parent, signingKey := template, key
	if signer != nil {
		parent, signingKey = signer.certificate, signer.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signingKey)
	if err != nil {
		return Leaf{}, fmt.Errorf("create leaf certificate: %w", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return Leaf{}, fmt.Errorf("parse leaf certificate: %w", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return Leaf{}, fmt.Errorf("encode leaf key: %w", err)
	}
	return Leaf{
		Certificate:    certificate,
		CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		KeyPEM:         pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}),
		TLS:            tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: certificate},
	}, nil
}

// serialNumber is a random 128-bit serial, so two certificates of one test
// never share one.
func serialNumber() (*big.Int, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, fmt.Errorf("generate serial number: %w", err)
	}
	return serial, nil
}
