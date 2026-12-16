package provider

import (
	"errors"
	"fmt"
	"os"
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
//
// The result names the file the operating system would open for path in a
// process whose working directory is base, so it is not cleaned: base may
// pass through a symbolic link, and ../app.db under it is the parent of the
// link's target, where cleaning the joined path would name the parent of the
// link. A provider opens the result as it is, and does not pass it through
// filepath.Clean or filepath.Abs.
//
// On Windows, a path rooted without a volume, such as \app.db, takes the
// volume of base. A path relative to the current directory of a drive, such
// as C:app.db, resolves against base when base is on that drive, and is
// returned unchanged otherwise.
func AddressPath(base, path string) string {
	if base == "" || path == "" || filepath.IsAbs(path) {
		return path
	}
	volume := filepath.VolumeName(path)
	switch {
	case volume == "" && os.IsPathSeparator(path[0]):
		return filepath.VolumeName(base) + path
	case volume != "" && !strings.EqualFold(volume, filepath.VolumeName(base)):
		return path
	}
	path = path[len(volume):]
	if os.IsPathSeparator(base[len(base)-1]) {
		return base + path
	}
	return base + string(filepath.Separator) + path
}

// CheckAddressBaseDirectory reports whether directory can be sent as an
// address base directory: an absolute path, already clean, of valid UTF-8
// without control characters. A host checks the directory it would send with
// it before it starts a provider; the validators of the requests that carry
// the field apply the same rule. The error does not repeat the path.
func CheckAddressBaseDirectory(directory string) error {
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory || !utf8.ValidString(directory) ||
		strings.ContainsFunc(directory, unicode.IsControl) {
		return errors.New("the address base directory must be a clean absolute path on one line")
	}
	return nil
}

// validateAddressBase refuses a base the negotiation did not enable, and one
// [CheckAddressBaseDirectory] refuses. A refusal does not repeat the path.
func validateAddressBase(description *protocol.Description, base string) error {
	if base == "" {
		return nil
	}
	if !slices.Contains(description.GetFeatures(), AddressBaseFeature) {
		return fmt.Errorf("%w: an address base directory requires %s", ErrProtocol, AddressBaseFeature)
	}
	if err := CheckAddressBaseDirectory(base); err != nil {
		return fmt.Errorf("%w: %w", ErrProtocol, err)
	}
	return nil
}
