// Package artifactstore keeps Ptah's OCI artifacts in object storage: Amazon
// S3, Google Cloud Storage and Azure Blob Storage, and any service that speaks
// one of their protocols.
//
// An artifact stored here is the same OCI artifact a registry holds -- the
// same manifest bytes, the same layers, the same digests -- laid out in a
// bucket instead of served by a registry. [Target] is that layout behind the
// oras.Target interface, so the artifact code in internal/ociartifact pushes,
// pulls and copies through it exactly as it does through a registry, and a
// digest printed by a push to a bucket selects the same bytes as one printed
// by a push to a registry.
//
// # Object layout
//
// A reference names a bucket and a repository path inside it:
//
//	s3://bucket/teams/app:v1?region=us-east-1
//
// Every object of that repository sits under the repository path:
//
//	teams/app/blobs/sha256/<hex>   manifests and layers, keyed by digest
//	teams/app/tags/<tag>           a JSON OCI descriptor of the tagged manifest
//
// A blob is written only when its key is absent, and its content is checked
// against the digest in the key before it is written and after it is read, so
// a corrupted or substituted object is refused rather than served. A tag is a
// small document: a movable tag is overwritten, and a write-once tag is
// created with the provider's conditional write (If-None-Match on S3 and
// Azure, a generation precondition on Google Cloud Storage), so two writers
// racing for the same version tag cannot both win.
//
// # Backups
//
// [Mirror] composes a primary store with backups. Writes go to the primary and
// then to each backup in order, and any failure fails the write: a backup that
// silently misses an artifact is discovered only on the day it is needed.
// Reads go to the primary and move to the next store only when a store is
// unavailable, as [IsUnavailable] decides from a closed list: the service
// could not be reached, the connection broke, a request timed out, or the
// service answered with a server error, 408 or 429. Every other failure ends
// the read. A store that answers "not found" or "access denied", a
// certificate that does not verify, a credential that cannot be obtained or is
// refused, and a host name that does not resolve are answers about the
// configuration, and a backup that serves in their place would hide them. A
// backup that served is reported by [Mirror.ServedBy] together with the error
// of each store the read passed over.
package artifactstore

import (
	"errors"
	"net/http"
)

var (
	// ErrObjectNotFound reports a key the bucket does not hold.
	ErrObjectNotFound = errors.New("object not found")
	// ErrObjectExists reports a conditional write refused because the key is
	// already present.
	ErrObjectExists = errors.New("object already exists")
	// ErrUnavailable marks a failure of the storage service rather than of
	// the request: a server error or throttling. [Mirror] reads move to the
	// next store on it.
	ErrUnavailable = errors.New("object storage unavailable")
	// ErrDigestMismatch reports content whose digest or size is not the one
	// its key or descriptor names.
	ErrDigestMismatch = errors.New("object content does not match its digest")
	// ErrInvalidReference reports an object-storage reference Ptah cannot
	// read.
	ErrInvalidReference = errors.New("invalid object storage reference")
)

// unavailableStatus reports whether an HTTP status says the service failed
// rather than refused: a server error, throttling, or a request the service
// timed out.
func unavailableStatus(status int) bool {
	return status >= http.StatusInternalServerError ||
		status == http.StatusTooManyRequests ||
		status == http.StatusRequestTimeout
}
