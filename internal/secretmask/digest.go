package secretmask

import "regexp"

// digestPin is the digest that ends a reference to an artifact, with its "@".
var digestPin = regexp.MustCompile(`@[a-z0-9+._-]+:[0-9a-fA-F]{32,}$`)

// CutDigest splits a reference that names its artifact by digest, such as
// `oci://localhost:5000/acme/app@sha256:...`, before the "@" of the digest,
// which ends no credentials. digest is empty for any other text.
func CutDigest(reference string) (name, digest string) {
	if pin := digestPin.FindStringIndex(reference); pin != nil {
		return reference[:pin[0]], reference[pin[0]:]
	}
	return reference, ""
}
