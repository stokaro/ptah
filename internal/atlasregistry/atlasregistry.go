// Package atlasregistry maps Atlas's logical `atlas://` references onto the
// storage an operator configures: an OCI registry, a private Amazon ECR
// registry, or an S3, Google Cloud Storage or Azure Blob Storage bucket.
//
// `atlas://app?tag=prod` names a repository and a movable pointer, with no
// registry host in it, because the vendor spelling assumes one hosted account.
// Ptah has no hosted account and no private protocol to speak; what it has is
// an OCI artifact model with tags, write-once tags and digests, kept in a
// registry or in a bucket (internal/artifactstore). So the reference is
// resolved against storage the operator names -- the `url` of an atlas.hcl
// `repo` block, or the PTAH_ATLAS_REGISTRY namespace -- and a run naming none
// is refused rather than sent anywhere (stokaro/ptah#1210).
package atlasregistry

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"oras.land/oras-go/v2/registry"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/ecrref"
	"ptah.run/internal/envbool"
)

// Scheme is the vendor spelling this package resolves.
const Scheme = "atlas://"

// NamespaceEnvVar names the OCI namespace an `atlas://` reference resolves
// against, for example `ghcr.io/acme`.
//
// It is an environment variable rather than a flag because ptah-compat
// registers exactly the flags of the surface it stands in for, and this is
// Ptah configuration rather than an Atlas one.
const NamespaceEnvVar = "PTAH_ATLAS_REGISTRY"

// PlainHTTP permits an unencrypted connection to the namespace, for a registry
// an operator has explicitly decided to trust -- a local one, in practice.
//
// It is a separate variable from the --plain-http flag every push and pull verb
// carries because this fetch happens while a project file is being evaluated,
// where there is no flag to read. The default is off: a reference resolved from
// a project file must not quietly downgrade its transport.
var PlainHTTP = envbool.New("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", false, envbool.Gated)

// DefaultTag is what a reference naming neither a tag nor a version resolves
// to, matching what `oci://repo` means everywhere else in Ptah.
const DefaultTag = "latest"

// OCIScheme is the scheme every Ptah artifact API expects on a reference.
const OCIScheme = "oci://"

// Storage is where an atlas.hcl `repo` block says repositories live: its
// `url` and `backup` attributes. Each is a storage root -- an oci:// or ecr://
// namespace, or an s3://, gs:// or azureblob:// bucket with an optional path
// -- and the repository an `atlas://` reference names is resolved beneath it.
// The zero value names nothing, and a reference resolves against
// PTAH_ATLAS_REGISTRY.
type Storage struct {
	// URL is the primary storage root. Empty means PTAH_ATLAS_REGISTRY.
	URL string
	// Backups are storage roots that mirror the primary, tried in order when
	// it is unavailable.
	Backups []string
}

// Reference is one resolved reference.
type Reference struct {
	// Location is the reference the artifact is read through: an oci:// or
	// ecr:// reference, or an s3://, gs:// or azureblob:// one, as every Ptah
	// artifact API accepts.
	Location string
	// Backups are the repositories that mirror Location, without a tag or a
	// digest; the reader applies Location's selector to each.
	Backups []string
	// Repository is the logical name the atlas:// reference carried.
	Repository string
	// Tag is the resolved tag.
	Tag string
	// Immutable reports whether the tag came from `version=`, which names a
	// write-once tag rather than a movable one.
	Immutable bool
}

// IsReference reports whether raw uses the vendor scheme.
func IsReference(raw string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), Scheme)
}

// IsRegistryReference reports whether raw already names a location in a
// registry, as an `oci://` or an `ecr://` reference.
//
// It differs from an `atlas://` reference in what is still missing. That one
// names a repository and nothing else, so [Resolve] composes the location from
// the configured namespace; this one carries registry, repository and tag
// already, and composing anything onto it would name a repository the author
// did not write (stokaro/ptah#1215).
func IsRegistryReference(raw string) bool {
	return isOCIReference(raw) || ecrref.Is(strings.TrimSpace(raw))
}

func isOCIReference(raw string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), OCIScheme)
}

// Resolve maps one `atlas://` reference onto the PTAH_ATLAS_REGISTRY
// namespace. It is [ResolveIn] with no storage declared.
func Resolve(raw string) (Reference, error) {
	return ResolveIn(raw, Storage{})
}

// ResolveIn maps one `atlas://` reference onto the storage an atlas.hcl
// `repo` block declares, or onto the PTAH_ATLAS_REGISTRY namespace when it
// declares none.
//
// Declaring storage and setting the variable is refused, not ranked. Either
// one alone fully decides where an artifact is read from, so preferring one
// would read migrations from a place the other one's author did not choose,
// and say nothing about it.
//
// The three documented forms are supported and no others: a bare repository,
// `?tag=`, and `?version=`. An undocumented query parameter is refused rather
// than ignored, because ignoring one would resolve to a different artifact than
// the reference asked for and say nothing.
func ResolveIn(raw string, storage Storage) (Reference, error) {
	parsed, err := parseReference(raw)
	if err != nil {
		return Reference{}, err
	}
	repository, tag := parsed.Repository, parsed.Tag
	root, err := primaryRoot(storage)
	if err != nil {
		return Reference{}, err
	}
	location, err := joinRoot(root, repository, tag)
	if err != nil {
		return Reference{}, err
	}
	// Backups stays nil when none are declared.
	var backups []string
	for _, backup := range storage.Backups {
		joined, err := joinRoot(backup, repository, "")
		if err != nil {
			return Reference{}, err
		}
		backups = append(backups, joined)
	}
	return Reference{
		Location:   location,
		Backups:    backups,
		Repository: repository,
		Tag:        tag,
		Immutable:  parsed.Immutable,
	}, nil
}

// Validate checks an `atlas://` reference the way [ResolveIn] does, without
// choosing a storage root, so a reference whose storage is decided later is
// still refused for its own mistakes when it is written.
func Validate(raw string) error {
	_, err := parseReference(raw)
	return err
}

// parseReference reads the repository and the tag of an `atlas://`
// reference into a [Reference] that names no storage yet.
func parseReference(raw string) (Reference, error) {
	trimmed := strings.TrimSpace(raw)
	if !IsReference(trimmed) {
		return Reference{}, fmt.Errorf("atlasregistry: %q is not an %s reference", artifactstore.RedactReference(raw), Scheme)
	}
	if artifactstore.CarriesUserinfo(trimmed) {
		// Before the parse, whose error quotes the part it could not read.
		return Reference{}, unusedReferencePart(trimmed, "user information")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		// A *url.Error repeats the whole reference, query included.
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			err = urlErr.Err
		}
		return Reference{}, fmt.Errorf("atlasregistry: parse %q: %w", artifactstore.RedactReference(raw), err)
	}
	if err := refuseUnusedReferenceParts(parsed, raw); err != nil {
		return Reference{}, err
	}
	repository := strings.Trim(parsed.Host+parsed.Path, "/")
	if repository == "" {
		return Reference{}, fmt.Errorf("atlasregistry: %q names no repository", artifactstore.RedactReference(raw))
	}
	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		// A parse error can quote part of the supplied value.
		return Reference{}, fmt.Errorf("atlasregistry: cannot decode the tag or version query")
	}
	tag, immutable, err := referenceTag(query, raw)
	if err != nil {
		return Reference{}, err
	}
	return Reference{Repository: repository, Tag: tag, Immutable: immutable}, nil
}

// BackupsFor returns the repositories that mirror an explicit location under
// the storage a `repo` block declares. location is an oci://, ecr://, s3://,
// gs:// or azureblob:// reference. When its repository lies beneath the block's url,
// each backup root mirrors it at the same path below the root, which is where
// the `atlas://` reference naming that path resolves its backups. A location
// outside the url, and a block that declares no backup, have none. A block
// with backups and no url mirrors the PTAH_ATLAS_REGISTRY namespace, as it
// does for an `atlas://` reference; with that unset too, there is no root for
// location to lie beneath.
//
// Like [Reference.Backups], the repositories carry no tag or digest; the
// reader applies location's selector to each.
func BackupsFor(location string, storage Storage) ([]string, error) {
	if len(storage.Backups) == 0 {
		return nil, nil
	}
	root := strings.TrimSpace(storage.URL)
	if root == "" {
		namespace := strings.Trim(strings.TrimSpace(os.Getenv(NamespaceEnvVar)), "/")
		if namespace == "" {
			return nil, nil
		}
		root = OCIScheme + namespace
	}
	repository, beneath := repositoryBeneath(root, strings.TrimSpace(location))
	if !beneath {
		return nil, nil
	}
	backups := make([]string, 0, len(storage.Backups))
	for _, backup := range storage.Backups {
		joined, err := joinRoot(backup, repository, "")
		if err != nil {
			return nil, err
		}
		backups = append(backups, joined)
	}
	return backups, nil
}

// repositoryBeneath returns the path of location's repository below root, and
// reports whether location lies beneath root at all. A root and a location on
// different schemes, hosts, buckets or endpoints never match.
func repositoryBeneath(root, location string) (string, bool) {
	switch {
	case isOCIReference(root) && isOCIReference(location):
		return registryRepositoryBeneath(strings.Trim(root[len(OCIScheme):], "/"), location[len(OCIScheme):])
	case ecrref.Is(root) && ecrref.Is(location):
		// The role says who reads the repository, not which one it is.
		parsedRoot, err := ecrref.Parse(root)
		if err != nil {
			return "", false
		}
		parsed, err := ecrref.Parse(location)
		if err != nil {
			return "", false
		}
		return registryRepositoryBeneath(strings.Trim(parsedRoot.Registry+"/"+parsedRoot.Path, "/"), parsed.Registry+"/"+parsed.Path)
	case artifactstore.IsReference(root) && artifactstore.IsReference(location):
		parsedRoot, err := artifactstore.ParseRoot(root)
		if err != nil {
			return "", false
		}
		parsed, err := artifactstore.ParseReference(location)
		if err != nil {
			return "", false
		}
		repository := parsed.Path()
		if parsedRoot.Path() != "" {
			var found bool
			if repository, found = strings.CutPrefix(parsed.Path(), parsedRoot.Path()+"/"); !found {
				return "", false
			}
		}
		// The rebuilt reference compares what the paths do not: the scheme,
		// the bucket and the endpoint parameters.
		joined, err := parsedRoot.Join(repository)
		if err != nil {
			return "", false
		}
		unselected, err := parsed.WithSelector("")
		if err != nil {
			return "", false
		}
		return repository, repository != "" && joined.String() == unselected.String()
	}
	return "", false
}

// registryRepositoryBeneath is [repositoryBeneath] over references without
// their scheme.
func registryRepositoryBeneath(namespace, location string) (string, bool) {
	parsed, err := registry.ParseReference(location)
	if err != nil {
		return "", false
	}
	repository, found := strings.CutPrefix(parsed.Registry+"/"+parsed.Repository, namespace+"/")
	return repository, found && repository != ""
}

// primaryRoot answers the storage root a reference resolves beneath.
func primaryRoot(storage Storage) (string, error) {
	if strings.TrimSpace(storage.URL) == "" {
		namespace, err := Namespace()
		if err != nil {
			return "", err
		}
		return OCIScheme + namespace, nil
	}
	if namespace := strings.TrimSpace(os.Getenv(NamespaceEnvVar)); namespace != "" {
		return "", fmt.Errorf(
			"%s references resolve against one storage, and two are named: the atlas.hcl repo url %s and %s=%s; "+
				"unset %s or remove the repo url",
			Scheme, artifactstore.RedactReference(storage.URL), NamespaceEnvVar, artifactstore.RedactReference(namespace), NamespaceEnvVar)
	}
	return strings.TrimSpace(storage.URL), nil
}

// ValidateStorage checks the roots a `repo` block names without contacting
// anything, so a scheme Ptah cannot read is refused when the project file is
// read rather than when a command first opens the directory.
func ValidateStorage(storage Storage) error {
	roots := storage.Backups
	if strings.TrimSpace(storage.URL) != "" {
		roots = append([]string{storage.URL}, roots...)
	}
	for _, root := range roots {
		if _, err := joinRoot(root, "repository", ""); err != nil {
			return err
		}
	}
	return nil
}

// joinRoot resolves repository beneath one storage root, with selector when
// it is not empty.
func joinRoot(root, repository, selector string) (string, error) {
	root = strings.TrimSpace(root)
	switch {
	case isOCIReference(root):
		return joinOCIRoot(root, repository, selector)
	case ecrref.Is(root):
		return joinECRRoot(root, repository, selector)
	case artifactstore.IsReference(root):
		parsed, err := artifactstore.ParseRoot(root)
		if err != nil {
			return "", err
		}
		joined, err := parsed.Join(repository)
		if err != nil {
			return "", err
		}
		if joined, err = joined.WithSelector(selector); err != nil {
			return "", err
		}
		return joined.String(), nil
	default:
		scheme, _, found := strings.Cut(root, "://")
		uses := "names no scheme"
		if found {
			uses = fmt.Sprintf("uses the scheme %q, which Ptah does not support", scheme)
		}
		return "", fmt.Errorf(
			"the repository storage %q %s; the supported schemes are oci://, ecr://, s3://, gs:// and azureblob://",
			artifactstore.RedactReference(root), uses)
	}
}

// joinOCIRoot resolves repository beneath an oci:// namespace.
//
// Credentials written into the URL are refused rather than used: Ptah reads
// registry credentials from its own chain, and a password in atlas.hcl would
// reach every log that prints the reference.
func joinOCIRoot(root, repository, selector string) (string, error) {
	namespace := strings.Trim(root[len(OCIScheme):], "/")
	if artifactstore.CarriesUserinfo(namespace) {
		return "", fmt.Errorf(
			"the repository storage %s carries credentials; Ptah reads registry credentials from "+
				"\"ptah oci login\", PTAH_OCI_USERNAME and PTAH_OCI_PASSWORD, or Docker's configuration",
			artifactstore.RedactReference(root))
	}
	if strings.ContainsAny(namespace, "?#") {
		return "", fmt.Errorf("the repository storage %s carries a query or a fragment, which an OCI namespace has no meaning for",
			artifactstore.RedactQuery(root))
	}
	path, err := joinNamespace(root, namespace, repository, selector)
	if err != nil {
		return "", err
	}
	return OCIScheme + path, nil
}

// joinECRRoot resolves repository beneath an ecr:// namespace. The role of the
// root stays on the reference, which is what signs in.
func joinECRRoot(root, repository, selector string) (string, error) {
	parsed, err := ecrref.Parse(root)
	if err != nil {
		return "", fmt.Errorf("the repository storage %s: %w", artifactstore.RedactReference(root), err)
	}
	namespace := strings.Trim(parsed.Registry+"/"+parsed.Path, "/")
	path, err := joinNamespace(root, namespace, repository, selector)
	if err != nil {
		return "", err
	}
	parsed.Path = strings.TrimPrefix(path, parsed.Registry+"/")
	return parsed.String(), nil
}

// joinNamespace returns namespace/repository, with selector as its tag when it
// is not empty, and refuses a namespace that is none. root is how the author
// wrote it.
func joinNamespace(root, namespace, repository, selector string) (string, error) {
	path := namespace + "/" + repository
	parsed, err := registry.ParseReference(path)
	if err != nil {
		return "", fmt.Errorf("the repository storage %s does not name an OCI namespace: %w", root, err)
	}
	if parsed.Reference != "" {
		return "", fmt.Errorf("the repository storage %s names a tag or a digest; it names where repositories live", root)
	}
	if selector != "" {
		path += ":" + selector
	}
	return path, nil
}

// refuseUnusedReferenceParts rejects the URL components this scheme has no
// meaning for, for the same reason an undocumented query parameter is rejected:
// a reference carrying one resolves to a DIFFERENT artifact than it names.
//
// `atlas://app#staging` parses as repository `app` with the fragment discarded,
// so without this it would quietly pull `app:latest` and run migrations from
// somewhere the author did not write.
func refuseUnusedReferenceParts(parsed *url.URL, raw string) error {
	switch {
	case parsed.Fragment != "":
		return unusedReferencePart(raw, "a fragment")
	case parsed.Opaque != "":
		return unusedReferencePart(raw, "an opaque body")
	}
	return nil
}

func unusedReferencePart(raw, part string) error {
	return fmt.Errorf(
		"atlasregistry: %q carries %s, which has no meaning here and would resolve to a different "+
			"artifact than the reference names; the supported forms are %s<repository>, ?tag=<tag> and ?version=<version>",
		artifactstore.RedactReference(raw), part, Scheme)
}

// referenceTag reads the tag out of the query, refusing the combination that
// names two different things and any parameter this package cannot map.
func referenceTag(query url.Values, raw string) (tag string, immutable bool, err error) {
	for name := range query {
		if name != "tag" && name != "version" {
			return "", false, fmt.Errorf(
				"atlasregistry: %q carries the query parameter %q, which has no documented meaning here; "+
					"the supported forms are %s<repository>, ?tag=<tag> and ?version=<version>",
				artifactstore.RedactQuery(raw), name, Scheme)
		}
	}
	for _, name := range []string{"tag", "version"} {
		if len(query[name]) > 1 {
			return "", false, fmt.Errorf("atlasregistry: %s is repeated", name)
		}
		if query.Has(name) && strings.TrimSpace(query.Get(name)) == "" {
			return "", false, fmt.Errorf("atlasregistry: %s is empty", name)
		}
	}
	tagValue := strings.TrimSpace(query.Get("tag"))
	versionValue := strings.TrimSpace(query.Get("version"))
	switch {
	case tagValue != "" && versionValue != "":
		return "", false, fmt.Errorf(
			"atlasregistry: %q names both tag %q and version %q; a tag moves and a version does not, "+
				"so a reference carrying both names two different artifacts",
			raw, tagValue, versionValue)
	case versionValue != "":
		// A version is Ptah's write-once tag: the same immutability the vendor
		// spelling promises, expressed in the OCI model rather than in a
		// hosted service.
		return versionValue, true, nil
	case tagValue != "":
		return tagValue, false, nil
	default:
		return DefaultTag, false, nil
	}
}

// Namespace returns the configured OCI namespace.
//
// A run with none configured is refused. Ptah must never send an `atlas://`
// reference to a hosted service as an implicit fallback, and a reference that
// silently resolved to nothing would be worse than a refusal.
func Namespace() (string, error) {
	namespace := strings.Trim(strings.TrimSpace(os.Getenv(NamespaceEnvVar)), "/")
	if namespace == "" {
		return "", fmt.Errorf(
			"%s references require an OCI backing registry in Ptah: set %s to the namespace holding them, "+
				"for example %s=ghcr.io/acme, or write the oci:// reference itself",
			Scheme, NamespaceEnvVar, NamespaceEnvVar)
	}
	return namespace, nil
}
