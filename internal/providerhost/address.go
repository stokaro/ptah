package providerhost

import (
	"errors"
	"strings"

	"ptah.run/internal/atlasurl"
)

// errProviderCABundle refuses a MySQL-family URL with ssl-ca that a provider
// would be handed.
var errProviderCABundle = errors.New("the database URL sets ssl-ca, which only Ptah's built-in MySQL connector applies, " +
	"and a provider serves this URL's engine; remove ssl-ca, or remove the provider's claim on the engine from the provider manifest")

// checkProviderAddress refuses an address the provider would be handed with a
// TLS parameter that Ptah owns. The provider receives the URL as text, and the
// protocol has no way to say that the provider verifies the server against the
// bundle. Handing the URL on could connect without the verification it asks
// for, so every request that carries an address checks it first.
//
// An address is read without the space around it, as the host reads the scheme
// that selects the provider.
func checkProviderAddress(address string) error {
	address = strings.TrimSpace(address)
	if atlasurl.NamesMySQLCABundle(address) {
		return errProviderCABundle
	}
	if atlasurl.NamesMySQLClientCertificate(address) {
		return errors.New("the provider cannot apply ssl-cert and ssl-key. Use the built-in MySQL connector for client certificates")
	}
	if atlasurl.NamesMySQLTLSMode(address) {
		return errors.New("the provider cannot apply ssl-mode. Use the built-in MySQL connector to verify the server's certificate")
	}
	return nil
}
