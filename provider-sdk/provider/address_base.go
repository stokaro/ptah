package provider

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// AddressBaseFeature enables address_base_directory in OpenRequest,
// DatabaseContextRequest and ProvisionDevRequest: the absolute directory the
// host resolves its own relative paths against, fixed for the command. A
// provider lists it when it resolves a relative file path in an address
// against that directory, with [AddressPath], rather than against its working
// directory. The host lists it to send the field.
//
// The feature separates the provider's working directory from the base of a
// relative address. A host starts a provider in a working directory other
// than its own only when the provider lists the feature: one that does not
// would resolve duckdb://./app.db against its own directory and open another
// file without an error. The working directory belongs to the process, so the
// provider lists the feature and no engine does. Contract 26.7.
const AddressBaseFeature = "database.address-base-directory"

// AddressPath returns the file a provider opens for path, a file path it read
// from the address of a request whose address_base_directory is base. A
// relative path resolves against base. A request from a host that did not
// list [AddressBaseFeature] carries no base: the path is then returned
// unchanged and resolves against the provider's working directory, which such
// a host starts it in. An absolute path and an empty one are returned
// unchanged. The base applies only to an address the host passed; a relative
// path in the provider's own configuration is the provider's to define.
func AddressPath(base, path string) string {
	if base == "" || path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(base, path)
}

// validateAddressBase refuses a base the negotiation did not enable, and one
// that is not a clean absolute path on one line. A refusal does not repeat the
// path.
func validateAddressBase(description *protocol.Description, base string) error {
	if base == "" {
		return nil
	}
	if !slices.Contains(description.GetFeatures(), AddressBaseFeature) {
		return fmt.Errorf("%w: an address base directory requires %s", ErrProtocol, AddressBaseFeature)
	}
	if !filepath.IsAbs(base) || filepath.Clean(base) != base || !utf8.ValidString(base) || strings.ContainsFunc(base, unicode.IsControl) {
		return fmt.Errorf("%w: the address base directory must be a clean absolute path", ErrProtocol)
	}
	return nil
}
