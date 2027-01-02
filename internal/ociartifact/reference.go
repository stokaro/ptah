// Package ociartifact stores Ptah artifacts in OCI-compliant registries.
package ociartifact

import (
	"crypto/rand"
	_ "crypto/sha256" // Register SHA-256 for OCI digest validation.
	"errors"
	"fmt"
	"strings"
	"time"

	"oras.land/oras-go/v2/registry"

	"ptah.run/internal/ecrref"
)

const (
	// Scheme is the URL scheme accepted by Ptah for OCI artifacts.
	Scheme = "oci://"
	// DefaultTag is used when an OCI reference does not name a tag or digest.
	DefaultTag = "latest"
)

var (
	// ErrInvalidReference reports a malformed or unsupported OCI reference.
	ErrInvalidReference = errors.New("invalid OCI reference")
	// ErrDigestPush reports an attempt to push to an immutable digest selector.
	ErrDigestPush = errors.New("cannot push to a digest reference")
	// ErrUnexpectedArtifactType reports an artifact whose type is not accepted.
	ErrUnexpectedArtifactType = errors.New("unexpected OCI artifact type")
	// ErrUnsafeArtifactPath reports a file-layer title that is unsafe to extract.
	ErrUnsafeArtifactPath = errors.New("unsafe OCI artifact path")
	// ErrArtifactLimit reports an artifact that exceeds configured resource limits.
	ErrArtifactLimit = errors.New("OCI artifact limit exceeded")
	// ErrTagConflict reports a write-once tag that already names different content.
	ErrTagConflict = errors.New("OCI write-once tag already exists")
	// ErrReferrerNotIndexed reports an attachment missing from referrer discovery.
	ErrReferrerNotIndexed = errors.New("OCI attachment is not discoverable as a referrer")
	// ErrReferrerIndexRequired reports a publish refused because the registry
	// cannot provide the cross-client discovery the policy demanded. It is
	// returned before anything is written, so the refusal leaves no artifact
	// behind to explain.
	ErrReferrerIndexRequired = errors.New("the referrer policy requires the registry's referrers index")
	// ErrRegistryRequired reports an operation on a registry feature asked of an
	// image layout, which is a directory and has no such feature.
	ErrRegistryRequired = errors.New("needs a registry, and the reference names an OCI image layout on disk")
)

// requireRegistry refuses an image layout for an operation only a registry has.
func requireRegistry(raw, operation string) error {
	if !IsLayoutRef(raw) {
		return nil
	}
	return fmt.Errorf("%s %w: %s", operation, ErrRegistryRequired, strings.TrimSpace(raw))
}

// Reference is a parsed OCI reference, registry or local image layout.
//
// A layout reference carries the directory it names instead of a registry and
// repository, and reports it from [Reference.String]. The registry-shaped
// accessors answer empty for one: a directory has no host, and a caller
// comparing hosts must not be handed a value that compares equal to another
// layout's. Nothing outside this package reads them today, and
// [Reference.IsLayout] is what a caller should ask.
type Reference struct {
	registry   string
	repository string
	selector   string
	tag        string
	digest     bool
	layout     string
	// object is the canonical object-storage reference, for an artifact kept
	// in a bucket rather than a registry. See [Reference.IsObjectStorage].
	object string
	// ecr says how to sign in to the registry of an ecr:// reference, and is
	// zero for every other one, whose login the credential chain holds.
	ecr ecrref.SignIn
}

// IsRegistryRef reports whether raw names an artifact in a registry, in one of
// the two spellings [ParseRef] reads. Commands ask it where a registry can do
// something a bucket or a directory cannot, so that both spellings of one
// repository reach the same code.
func IsRegistryRef(raw string) bool {
	return strings.HasPrefix(raw, Scheme) || ecrref.Is(raw)
}

// layoutReference is the reference a layout endpoint reports having written to.
//
// It exists so [PushResult.Reference] means "where this went" for both kinds.
// The alternative was leaving it zero for a layout, which renders as `oci:///:`
// -- a registry reference naming nothing, which is worse than no answer.
func layoutReference(raw, tag string) Reference {
	return Reference{layout: strings.TrimSpace(raw), selector: tag, tag: tag}
}

// IsLayout reports whether this reference addresses a local image layout
// rather than a registry.
func (r Reference) IsLayout() bool { return r.layout != "" }

// ParseRef parses an oci://registry/repository[:tag][@digest] reference, or the
// ecr:// form of one, which [ecrref] describes. An omitted selector resolves to
// :latest.
//
// A reference may name a tag and a digest together, which is the shape a
// promotion pipeline emits: "the artifact we call :release, resolved to these
// bytes". The digest always decides which bytes are fetched, exactly as every
// other OCI client behaves when the two disagree; the tag is kept for display
// only, because dropping what the author wrote is itself a silent discard.
func ParseRef(raw string) (Reference, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return Reference{}, fmt.Errorf("%w: reference must not be empty or contain surrounding whitespace", ErrInvalidReference)
	}
	value, ok := strings.CutPrefix(raw, Scheme)
	var signIn ecrref.SignIn
	if ecrref.Is(raw) {
		parsed, err := ecrref.Parse(raw)
		if err != nil {
			return Reference{}, fmt.Errorf("%w: %w", ErrInvalidReference, err)
		}
		value, ok, signIn = parsed.Registry+"/"+parsed.Path, true, parsed.SignIn
	}
	if !ok {
		return Reference{}, fmt.Errorf("%w: expected %s prefix", ErrInvalidReference, Scheme)
	}
	if err := validateReferenceText(value); err != nil {
		return Reference{}, err
	}
	parsed, err := registry.ParseReference(value)
	if err != nil {
		return Reference{}, fmt.Errorf("%w: %v", ErrInvalidReference, err)
	}
	selector := parsed.ReferenceOrDefault()
	isDigest := strings.Contains(selector, ":")
	tag := selector
	if isDigest {
		// oras-go resolves tag@digest by the digest and drops the tag from the
		// parsed value, so recover the author's tag from the raw text.
		tag = tagBeforeDigest(value)
	}
	return Reference{
		registry:   parsed.Registry,
		repository: parsed.Repository,
		selector:   selector,
		tag:        tag,
		digest:     isDigest,
		ecr:        signIn,
	}, nil
}

func validateReferenceText(value string) error {
	switch {
	case strings.ContainsAny(value, "?#"):
		return fmt.Errorf("%w: query strings and fragments are not supported", ErrInvalidReference)
	case strings.ContainsAny(value, "\\\x00"):
		return fmt.Errorf("%w: backslashes and NUL bytes are not supported", ErrInvalidReference)
	case containsEscapedSeparator(value):
		return fmt.Errorf("%w: escaped path separators are not supported", ErrInvalidReference)
	case hasUserInfo(value):
		return fmt.Errorf("%w: embedded credentials are not supported", ErrInvalidReference)
	default:
		return nil
	}
}

func containsEscapedSeparator(value string) bool {
	lower := strings.ToLower(value)
	return strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c")
}

func hasUserInfo(value string) bool {
	firstSlash := strings.IndexByte(value, '/')
	firstAt := strings.IndexByte(value, '@')
	return firstAt >= 0 && (firstSlash < 0 || firstAt < firstSlash)
}

// tagBeforeDigest returns the tag written alongside a digest, or the empty
// string when the reference named no tag. hasUserInfo already rejected an "@"
// before the first "/", so the first "@" here starts the digest.
func tagBeforeDigest(value string) string {
	beforeDigest, _, hasDigest := strings.Cut(value, "@")
	if !hasDigest {
		return ""
	}
	lastSlash := strings.LastIndexByte(beforeDigest, '/')
	_, tag, ok := strings.Cut(beforeDigest[lastSlash+1:], ":")
	if !ok {
		return ""
	}
	return tag
}

// Registry returns the registry host, with an optional port.
func (r Reference) Registry() string {
	return r.registry
}

// Repository returns the repository path within the registry.
func (r Reference) Repository() string {
	return r.repository
}

// Selector returns the tag or digest used to resolve the artifact.
func (r Reference) Selector() string {
	return r.selector
}

// IsDigest reports whether the reference is pinned by content digest.
func (r Reference) IsDigest() bool {
	return r.digest
}

// Tag returns the registry tag the author named, or the empty string when the
// reference named none. A tag is a movable registry pointer: whoever can push
// to the repository can repoint it at other bytes. A reference that names both
// a tag and a digest keeps its tag here while resolving by the digest, so the
// tag is a label, not a selector.
func (r Reference) Tag() string {
	return r.tag
}

// PinnedString renders the canonical form that selects digest exactly, which is
// the reference an operator should adopt to stop depending on a tag.
//
// It is empty for an image layout. A layout reference selects by tag only, so
// no reference names one of its manifests by digest.
func (r Reference) PinnedString(digest string) string {
	if r.layout != "" {
		return ""
	}
	if r.object != "" {
		return objectPinnedString(r.object, digest)
	}
	return r.render("@" + digest)
}

// String returns the canonical form, with the scheme the author wrote. A
// reference that named both a tag and a digest renders both, so round-tripping
// through String preserves what the author wrote rather than silently narrowing
// it to the digest.
func (r Reference) String() string {
	if r.layout != "" {
		return r.layout
	}
	if r.object != "" {
		return r.object
	}
	if !r.digest {
		return r.render(":" + r.selector)
	}
	if r.tag == "" {
		return r.render("@" + r.selector)
	}
	return r.render(":" + r.tag + "@" + r.selector)
}

// render writes the repository with selector behind it.
func (r Reference) render(selector string) string {
	if r.ecr.Registry != "" {
		return ecrref.Reference{SignIn: r.ecr, Path: r.repository + selector}.String()
	}
	return Scheme + r.repositoryName() + selector
}

func (r Reference) repositoryName() string {
	return r.registry + "/" + r.repository
}

// VersionTag returns a collision-resistant write-once version tag containing a
// UTC timestamp and a cryptographically random suffix.
func VersionTag(timestamp time.Time) string {
	return "v" + timestamp.UTC().Format("20060102150405") + "-" + rand.Text()
}
