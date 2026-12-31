package cabundle

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
)

// LoadClientPair reads a PEM chain and a single private key. Each file
// has the same size limit as a CA bundle. Check the same bytes that the
// connector keeps so a second read cannot give it a different identity.
func LoadClientPair(certPath, keyPath string) (tls.Certificate, error) {
	chain, err := readPEM(certPath, "client certificate")
	if err != nil {
		return tls.Certificate{}, err
	}
	key, err := readPEM(keyPath, "client key")
	if err != nil {
		return tls.Certificate{}, err
	}
	// X509KeyPair checks the leaf against the key. It may skip malformed
	// PEM blocks and stops reading the key file at the first key.
	pair, err := tls.X509KeyPair(chain, key)
	if err != nil {
		// Parser errors can include PEM labels supplied by the file.
		return tls.Certificate{}, errors.New("expected a client certificate and its matching unencrypted private key")
	}
	if bytes.Count(chain, beginMarker) != len(pair.Certificate) || bytes.Count(key, beginMarker) != 1 {
		return tls.Certificate{}, errors.New("expected a chain of complete PEM certificates and one PEM private key")
	}
	for i, der := range pair.Certificate[1:] {
		if _, err := x509.ParseCertificate(der); err != nil {
			return tls.Certificate{}, fmt.Errorf("client certificate %d %w", i+2, ErrMalformed)
		}
	}
	return pair, nil
}
