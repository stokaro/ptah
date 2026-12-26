package artifactstore

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/opencontainers/go-digest"

	"ptah.run/internal/secretmask"
)

// Scheme names one object-storage protocol.
type Scheme string

const (
	// SchemeS3 is Amazon S3 and any service that speaks its protocol, such as
	// MinIO or Cloudflare R2 through the endpoint parameter.
	SchemeS3 Scheme = "s3"
	// SchemeGCS is Google Cloud Storage.
	SchemeGCS Scheme = "gs"
	// SchemeAzure is Azure Blob Storage. The bucket is the container.
	SchemeAzure Scheme = "azureblob"
)

// Query parameters a reference may carry. Each scheme accepts the ones
// [schemeParameters] lists and refuses every other, because a parameter
// nothing reads would make the reference address somewhere other than where
// its author meant and say nothing about it.
// storageAccountRule says what [storageAccountPattern] accepts.
const storageAccountRule = "an Azure storage account name is 3 to 24 lowercase letters and digits"

const (
	// ParamRegion selects the AWS region of an S3 bucket.
	ParamRegion = "region"
	// ParamEndpoint replaces the S3 endpoint, for an S3-compatible service.
	ParamEndpoint = "endpoint"
	// ParamUsePathStyle addresses an S3 bucket in the request path rather
	// than in the host name, which most S3-compatible services need.
	ParamUsePathStyle = "use_path_style"
	// ParamStorageAccount names the Azure storage account holding the
	// container.
	ParamStorageAccount = "storage_account"
	// ParamProfile selects a profile of the shared AWS configuration and
	// credentials files for an S3 bucket, as AWS_PROFILE does.
	ParamProfile = "profile"
)

var schemeParameters = map[Scheme][]string{
	SchemeS3:    {ParamEndpoint, ParamProfile, ParamRegion, ParamUsePathStyle},
	SchemeGCS:   nil,
	SchemeAzure: {ParamStorageAccount},
}

// Schemes returns the object-storage schemes, in the order a refusal lists
// them.
func Schemes() []Scheme {
	return []Scheme{SchemeS3, SchemeGCS, SchemeAzure}
}

var (
	bucketPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	segmentPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]*$`)
	// storageAccountPattern is Azure's rule for a storage account name. The
	// name becomes the host of every request, so a value outside it could
	// send the credential to a host the author never named.
	storageAccountPattern = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	tagPattern            = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
)

// Reference names a repository in a bucket, and optionally one artifact in it
// by tag, by digest, or by both.
//
// The zero value is not a reference; build one with [ParseReference] or
// [ParseRoot].
type Reference struct {
	scheme Scheme
	bucket string
	path   string
	tag    string
	digest digest.Digest
	// query is the validated parameters, encoded in name order, so a
	// Reference stays comparable.
	query string
}

// IsReference reports whether raw uses an object-storage scheme.
func IsReference(raw string) bool {
	scheme, _, found := strings.Cut(strings.TrimSpace(raw), "://")
	return found && slices.Contains(Schemes(), Scheme(scheme))
}

// ParseReference parses a reference to a repository and, optionally, an
// artifact in it:
//
//	<scheme>://<bucket>/<repository path>[:<tag>][@<digest>][?<parameters>]
//
// The repository path is required. A reference naming neither tag nor digest
// has an empty [Reference.Selector]; the caller decides what that means.
func ParseReference(raw string) (Reference, error) {
	ref, rest, err := parseLocation(raw)
	if err != nil {
		return Reference{}, err
	}
	shown := RedactQuery(raw)
	if rest == "" {
		return Reference{}, fmt.Errorf("%w: %q names a bucket and no repository path", ErrInvalidReference, shown)
	}
	repository, selector := splitSelector(rest)
	if err := validatePath(repository, shown); err != nil {
		return Reference{}, err
	}
	ref.path = repository
	if err := ref.setSelector(selector, shown); err != nil {
		return Reference{}, err
	}
	return ref, nil
}

// ParseRoot parses a storage root: a bucket and an optional path under which
// repositories are stored, as atlas.hcl `repo.url` and `repo.backup` name one.
// A root names no artifact, so a tag or a digest is refused.
func ParseRoot(raw string) (Reference, error) {
	ref, rest, err := parseLocation(raw)
	if err != nil {
		return Reference{}, err
	}
	shown := RedactQuery(raw)
	if strings.ContainsAny(rest, ":@") {
		return Reference{}, fmt.Errorf(
			"%w: %q names a tag or a digest; a storage root names where repositories live, and the reference that reads one names the artifact",
			ErrInvalidReference, shown)
	}
	if rest != "" {
		if err := validatePath(rest, shown); err != nil {
			return Reference{}, err
		}
	}
	ref.path = rest
	return ref, nil
}

// parseLocation reads the scheme, the bucket and the parameters of raw, and
// returns the path that follows the bucket.
//
// No refusal repeats a secret the reference may hold. Credentials in the
// authority are refused before anything else and never echoed, and every
// other refusal shows the reference with each query value replaced: a
// reference copied from a cloud console can carry a shared access signature
// in its query.
func parseLocation(raw string) (Reference, string, error) {
	if CarriesUserinfo(raw) {
		return Reference{}, "", fmt.Errorf(
			"%w: an object-storage reference carries no credentials; Ptah reads them from the provider's standard credential chain",
			ErrInvalidReference)
	}
	shown := RedactQuery(raw)
	trimmed := strings.TrimSpace(raw)
	if trimmed != raw || raw == "" {
		return Reference{}, "", fmt.Errorf("%w: %q must not be empty or carry surrounding space", ErrInvalidReference, shown)
	}
	if !IsReference(raw) {
		return Reference{}, "", fmt.Errorf("%w: %q does not use one of the schemes %s", ErrInvalidReference, shown, schemeList())
	}
	// The query may be percent-encoded, as [Reference.String] writes it; the
	// bucket and the key path may not, so what is checked is what is read.
	base, _, _ := strings.Cut(raw, "?")
	if strings.ContainsAny(base, `\%`) || strings.ContainsAny(raw, "#\x00") {
		return Reference{}, "", fmt.Errorf(
			"%w: %q carries an escape, a backslash, a NUL byte or a fragment, none of which an object key may hold here",
			ErrInvalidReference, shown)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return Reference{}, "", fmt.Errorf("%w: %q is not a URL", ErrInvalidReference, shown)
	}
	if !bucketPattern.MatchString(parsed.Host) {
		return Reference{}, "", fmt.Errorf("%w: %q does not name a bucket", ErrInvalidReference, shown)
	}
	ref := Reference{scheme: Scheme(parsed.Scheme), bucket: parsed.Host}
	params, err := validateParams(ref.scheme, parsed.RawQuery, shown)
	if err != nil {
		return Reference{}, "", err
	}
	ref.query = params.Encode()
	return ref, strings.TrimPrefix(parsed.Path, "/"), nil
}

// schemeStart is the scheme of a reference with what separates it from the rest,
// also where the ":" is missing.
var schemeStart = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:?//`)

// userinfo finds the user info of raw, a reference with a scheme or without
// one: where it starts, and the "@" that ends it. It reads the text rather than
// a parsed URL, so a reference that does not parse is still refused without
// being echoed.
//
// The authority ends at the first "/", "?" or "#", and a password that was not
// escaped can hold each of them. So an "@" after the authority ends user info
// too when the authority holds a ":", as in `oci://bob:s3cr/et@ghcr.io/acme`.
// The "@" of a digest ends none.
func userinfo(raw string) (start, end int, found bool) {
	if scheme := schemeStart.FindString(raw); scheme != "" {
		start = len(scheme)
	}
	rest, _ := secretmask.CutDigest(raw[start:])
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return 0, 0, false
	}
	authority := rest
	if after := strings.IndexAny(rest, "/?#"); after >= 0 {
		authority = rest[:after]
	}
	if at >= len(authority) && !strings.Contains(authority, ":") {
		return 0, 0, false
	}
	return start, start + at, true
}

// CarriesUserinfo reports whether raw, a reference with a scheme or without
// one, holds a user name or a password before its host.
func CarriesUserinfo(raw string) bool {
	_, _, found := userinfo(raw)
	return found
}

// RedactReference is raw with its user info, its query values and its fragment
// replaced, so a refusal can say which reference it is about without repeating a
// password. A reference that does not parse loses them too. No reference has a
// fragment, so what stands after a "#" may be the rest of a password.
func RedactReference(raw string) string {
	if start, end, found := userinfo(raw); found {
		raw = raw[:start] + "redacted" + raw[end:]
	}
	reference, _, hasFragment := strings.Cut(raw, "#")
	if hasFragment {
		return RedactQuery(reference) + "#REDACTED"
	}
	return RedactQuery(reference)
}

func schemeList() string {
	names := make([]string, 0, len(Schemes()))
	for _, scheme := range Schemes() {
		names = append(names, string(scheme)+"://")
	}
	return strings.Join(names, ", ")
}

// splitSelector separates the repository path from a trailing :tag and
// @digest. Only the last path segment can carry them.
func splitSelector(rest string) (repository, selector string) {
	lastSlash := strings.LastIndexByte(rest, '/')
	index := strings.IndexAny(rest[lastSlash+1:], ":@")
	if index < 0 {
		return rest, ""
	}
	return rest[:lastSlash+1+index], rest[lastSlash+1+index:]
}

func validatePath(path, raw string) error {
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "" || segment == "." || segment == ".." || !segmentPattern.MatchString(segment) {
			return fmt.Errorf(
				"%w: %q has the path segment %q; a segment is letters, digits, '.', '_' and '-', and is not '.' or '..'",
				ErrInvalidReference, raw, segment)
		}
	}
	return nil
}

func (r *Reference) setSelector(selector, raw string) error {
	tagPart, digestPart, hasDigest := strings.Cut(selector, "@")
	if tag, hasTag := strings.CutPrefix(tagPart, ":"); hasTag {
		if !tagPattern.MatchString(tag) {
			return fmt.Errorf("%w: %q has the tag %q, which is not a valid OCI tag", ErrInvalidReference, raw, tag)
		}
		r.tag = tag
	} else if tagPart != "" {
		return fmt.Errorf("%w: %q has a malformed selector %q", ErrInvalidReference, raw, selector)
	}
	if hasDigest {
		parsed, err := digest.Parse(digestPart)
		if err != nil {
			return fmt.Errorf("%w: %q has the digest %q: %v", ErrInvalidReference, raw, digestPart, err)
		}
		r.digest = parsed
	}
	return nil
}

// raw is the reference as a refusal shows it, with its query values
// replaced.
func validateParams(scheme Scheme, rawQuery, raw string) (url.Values, error) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, fmt.Errorf("%w: %q has a malformed query: %v", ErrInvalidReference, raw, err)
	}
	allowed := schemeParameters[scheme]
	for name, list := range values {
		if !slices.Contains(allowed, name) {
			return nil, fmt.Errorf("%w: %q carries the parameter %q, which %s:// does not read; it reads %s",
				ErrInvalidReference, raw, name, scheme, parameterList(allowed))
		}
		if len(list) != 1 || strings.TrimSpace(list[0]) == "" {
			return nil, fmt.Errorf("%w: %q must carry the parameter %q once, with a value", ErrInvalidReference, raw, name)
		}
	}
	if value := values.Get(ParamUsePathStyle); value != "" {
		if _, err := strconv.ParseBool(value); err != nil {
			return nil, fmt.Errorf("%w: %q has %s=%q, which is not a boolean", ErrInvalidReference, raw, ParamUsePathStyle, value)
		}
	}
	if value := values.Get(ParamEndpoint); value != "" {
		if err := validateEndpoint(value); err != nil {
			return nil, fmt.Errorf("%w: %q has an %s that is not usable: %v", ErrInvalidReference, raw, ParamEndpoint, err)
		}
	}
	if value := values.Get(ParamStorageAccount); value != "" && !storageAccountPattern.MatchString(value) {
		return nil, fmt.Errorf("%w: %q has %s=%q; %s", ErrInvalidReference, raw, ParamStorageAccount, value, storageAccountRule)
	}
	return values, nil
}

func parameterList(allowed []string) string {
	if len(allowed) == 0 {
		return "no parameters"
	}
	return strings.Join(allowed, ", ")
}

// validateEndpoint says why an endpoint is not usable without repeating it:
// it can carry credentials.
func validateEndpoint(value string) error {
	endpoint, err := url.Parse(value)
	switch {
	case err != nil:
		return errors.New("the endpoint is not a URL")
	case endpoint.Scheme != "http" && endpoint.Scheme != "https":
		return fmt.Errorf("the endpoint must be an http:// or https:// URL")
	case endpoint.Host == "":
		return fmt.Errorf("the endpoint names no host")
	case endpoint.User != nil, endpoint.RawQuery != "", endpoint.Fragment != "":
		return fmt.Errorf("the endpoint must carry no credentials, query or fragment")
	}
	return nil
}

// Join returns the reference to repository under this root, with no
// selector.
func (r Reference) Join(repository string) (Reference, error) {
	repository = strings.Trim(repository, "/")
	if err := validatePath(repository, repository); err != nil {
		return Reference{}, err
	}
	joined := r
	joined.tag, joined.digest = "", ""
	if r.path == "" {
		joined.path = repository
	} else {
		joined.path = r.path + "/" + repository
	}
	return joined, nil
}

// WithSelector returns the reference with selector, a tag or a digest,
// replacing whatever selector it carried.
func (r Reference) WithSelector(selector string) (Reference, error) {
	selected := r
	selected.tag, selected.digest = "", ""
	if selector == "" {
		return selected, nil
	}
	prefix := ":"
	if _, err := digest.Parse(selector); err == nil {
		prefix = "@"
	}
	if err := selected.setSelector(prefix+selector, r.String()+prefix+selector); err != nil {
		return Reference{}, err
	}
	return selected, nil
}

// Scheme returns the storage protocol.
func (r Reference) Scheme() Scheme { return r.scheme }

// Bucket returns the bucket, or the container on Azure.
func (r Reference) Bucket() string { return r.bucket }

// Path returns the repository path inside the bucket, without a leading or
// trailing slash. It is empty only for a root naming a whole bucket.
func (r Reference) Path() string { return r.path }

// Tag returns the tag the reference named, or the empty string.
func (r Reference) Tag() string { return r.tag }

// Digest returns the digest the reference named, or the empty string.
func (r Reference) Digest() digest.Digest { return r.digest }

// Selector returns what selects the artifact: the digest when the reference
// named one, since a digest decides which bytes are read even beside a tag,
// and the tag otherwise. It is empty when the reference named neither.
func (r Reference) Selector() string {
	if r.digest != "" {
		return r.digest.String()
	}
	return r.tag
}

// Param returns the value of one query parameter, or the empty string.
func (r Reference) Param(name string) string {
	// The query was validated and encoded by this package.
	values, _ := url.ParseQuery(r.query)
	return values.Get(name)
}

// String renders the canonical form: parameters sorted by name, and a tag
// written beside a digest kept rather than narrowed away.
func (r Reference) String() string {
	var b strings.Builder
	b.WriteString(string(r.scheme))
	b.WriteString("://")
	b.WriteString(r.bucket)
	if r.path != "" {
		b.WriteString("/")
		b.WriteString(r.path)
	}
	if r.tag != "" {
		b.WriteString(":")
		b.WriteString(r.tag)
	}
	if r.digest != "" {
		b.WriteString("@")
		b.WriteString(r.digest.String())
	}
	if r.query != "" {
		b.WriteString("?")
		b.WriteString(r.query)
	}
	return b.String()
}
