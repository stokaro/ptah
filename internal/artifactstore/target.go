package artifactstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"
)

const (
	// maxTagDocumentBytes bounds a tag document, which holds one descriptor.
	maxTagDocumentBytes = 64 << 10
	// maxResolvedManifestBytes bounds the manifest a digest resolves to; the
	// artifact code applies its own, smaller limit when it reads one.
	maxResolvedManifestBytes = 4 << 20
)

// Bucket is the object-storage operation set [Target] and [ReadDirectory] need. The S3, Google
// Cloud Storage and Azure implementations come from [Open]; a test supplies
// its own.
type Bucket interface {
	// Get returns the object at key. It returns [ErrObjectNotFound] when the
	// key is absent, and [ErrDigestMismatch] when the object is larger than
	// maxBytes, without reading past the limit.
	Get(ctx context.Context, key string, maxBytes int64) ([]byte, error)
	// Exists reports whether key is present.
	Exists(ctx context.Context, key string) (bool, error)
	// Put writes data at key, replacing any object there.
	Put(ctx context.Context, key string, data []byte) error
	// PutIfAbsent writes data at key only when the key is absent, as one
	// conditional request, and returns [ErrObjectExists] otherwise.
	PutIfAbsent(ctx context.Context, key string, data []byte) error
	// List calls visit for each object whose key starts with prefix, page by
	// page, and stops at the first error visit returns, which it returns
	// unchanged. A prefix no key starts with visits nothing.
	List(ctx context.Context, prefix string, visit func(Object) error) error
}

// Object is one entry of a listing.
type Object struct {
	Key  string
	Size int64
}

// Target is one repository in a bucket, read and written as an oras.Target.
// See the package documentation for the layout.
type Target struct {
	bucket Bucket
	root   string
}

// NewTarget returns the repository at root inside bucket. root is the
// repository path, as [Reference.Path] returns it.
func NewTarget(bucket Bucket, root string) *Target {
	return &Target{bucket: bucket, root: root}
}

func (t *Target) blobKey(d digest.Digest) string {
	return t.root + "/blobs/" + d.Algorithm().String() + "/" + d.Encoded()
}

func (t *Target) tagKey(tag string) string {
	return t.root + "/tags/" + tag
}

// Fetch returns the blob desc names, after checking its size and digest.
func (t *Target) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	if err := validateDigest(desc.Digest); err != nil {
		return nil, err
	}
	data, err := t.bucket.Get(ctx, t.blobKey(desc.Digest), desc.Size)
	if errors.Is(err, ErrObjectNotFound) {
		return nil, fmt.Errorf("blob %s: %w", desc.Digest, errdef.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("read blob %s: %w", desc.Digest, err)
	}
	if err := verifyContent(data, desc); err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// Exists reports whether the blob desc names is stored.
func (t *Target) Exists(ctx context.Context, desc ocispec.Descriptor) (bool, error) {
	if err := validateDigest(desc.Digest); err != nil {
		return false, err
	}
	exists, err := t.bucket.Exists(ctx, t.blobKey(desc.Digest))
	if err != nil {
		return false, fmt.Errorf("check blob %s: %w", desc.Digest, err)
	}
	return exists, nil
}

// Push stores content as the blob expected names. The content is checked
// against the descriptor before anything is written, and a blob already
// present answers errdef.ErrAlreadyExists: its key is its digest, so it
// already holds these bytes.
func (t *Target) Push(ctx context.Context, expected ocispec.Descriptor, content io.Reader) error {
	if err := validateDigest(expected.Digest); err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(content, expected.Size+1))
	if err != nil {
		return fmt.Errorf("read blob %s: %w", expected.Digest, err)
	}
	if err := verifyContent(data, expected); err != nil {
		return err
	}
	err = t.bucket.PutIfAbsent(ctx, t.blobKey(expected.Digest), data)
	if errors.Is(err, ErrObjectExists) {
		return fmt.Errorf("blob %s: %w", expected.Digest, errdef.ErrAlreadyExists)
	}
	if err != nil {
		return fmt.Errorf("write blob %s: %w", expected.Digest, err)
	}
	return nil
}

// Resolve answers the manifest descriptor a tag or a digest selects.
func (t *Target) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	if parsed, err := digest.Parse(reference); err == nil {
		return t.resolveDigest(ctx, parsed)
	}
	if !tagPattern.MatchString(reference) {
		return ocispec.Descriptor{}, fmt.Errorf("%w: %q is neither a tag nor a digest", errdef.ErrInvalidReference, reference)
	}
	data, err := t.bucket.Get(ctx, t.tagKey(reference), maxTagDocumentBytes)
	if errors.Is(err, ErrObjectNotFound) {
		return ocispec.Descriptor{}, fmt.Errorf("tag %q: %w", reference, errdef.ErrNotFound)
	}
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("read tag %q: %w", reference, err)
	}
	var desc ocispec.Descriptor
	if err := json.Unmarshal(data, &desc); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("decode tag %q: %w", reference, err)
	}
	if err := validateDigest(desc.Digest); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("tag %q: %w", reference, err)
	}
	return desc, nil
}

// resolveDigest reads the manifest a digest names, so the descriptor carries
// the media type the artifact code checks.
func (t *Target) resolveDigest(ctx context.Context, d digest.Digest) (ocispec.Descriptor, error) {
	if err := validateDigest(d); err != nil {
		return ocispec.Descriptor{}, err
	}
	data, err := t.bucket.Get(ctx, t.blobKey(d), maxResolvedManifestBytes)
	if errors.Is(err, ErrObjectNotFound) {
		return ocispec.Descriptor{}, fmt.Errorf("manifest %s: %w", d, errdef.ErrNotFound)
	}
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("read manifest %s: %w", d, err)
	}
	if actual := digest.FromBytes(data); actual != d {
		return ocispec.Descriptor{}, fmt.Errorf("%w: manifest %s holds content with digest %s", ErrDigestMismatch, d, actual)
	}
	var header struct {
		MediaType    string `json:"mediaType"`
		ArtifactType string `json:"artifactType"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("decode manifest %s: %w", d, err)
	}
	return ocispec.Descriptor{
		MediaType:    header.MediaType,
		ArtifactType: header.ArtifactType,
		Digest:       d,
		Size:         int64(len(data)),
	}, nil
}

// Tag points reference at the stored manifest desc names, replacing whatever
// it pointed at.
func (t *Target) Tag(ctx context.Context, desc ocispec.Descriptor, reference string) error {
	document, err := t.tagDocument(ctx, desc, reference)
	if err != nil {
		return err
	}
	if err := t.bucket.Put(ctx, t.tagKey(reference), document); err != nil {
		return fmt.Errorf("write tag %q: %w", reference, err)
	}
	return nil
}

// TagOnce creates reference pointing at desc only when the tag is absent, as
// one conditional write, and returns the descriptor the tag holds afterwards:
// desc when this call created it, and whatever it held when it existed
// already. Comparing the two is the caller's decision.
func (t *Target) TagOnce(ctx context.Context, desc ocispec.Descriptor, reference string) (ocispec.Descriptor, error) {
	document, err := t.tagDocument(ctx, desc, reference)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	err = t.bucket.PutIfAbsent(ctx, t.tagKey(reference), document)
	if errors.Is(err, ErrObjectExists) {
		return t.Resolve(ctx, reference)
	}
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("write tag %q: %w", reference, err)
	}
	return desc, nil
}

func (t *Target) tagDocument(ctx context.Context, desc ocispec.Descriptor, reference string) ([]byte, error) {
	if !tagPattern.MatchString(reference) {
		return nil, fmt.Errorf("%w: %q is not a valid OCI tag", errdef.ErrInvalidReference, reference)
	}
	exists, err := t.Exists(ctx, desc)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("tag %q: manifest %s: %w", reference, desc.Digest, errdef.ErrNotFound)
	}
	document, err := json.Marshal(ocispec.Descriptor{
		MediaType:    desc.MediaType,
		ArtifactType: desc.ArtifactType,
		Digest:       desc.Digest,
		Size:         desc.Size,
	})
	if err != nil {
		return nil, fmt.Errorf("encode tag %q: %w", reference, err)
	}
	return document, nil
}

func validateDigest(d digest.Digest) error {
	if err := d.Validate(); err != nil {
		return fmt.Errorf("%w: digest %q: %v", errdef.ErrInvalidDigest, d, err)
	}
	return nil
}

func verifyContent(data []byte, desc ocispec.Descriptor) error {
	if int64(len(data)) != desc.Size {
		return fmt.Errorf("%w: blob %s is %d bytes, its descriptor says %d", ErrDigestMismatch, desc.Digest, len(data), desc.Size)
	}
	if actual := desc.Digest.Algorithm().FromBytes(data); actual != desc.Digest {
		return fmt.Errorf("%w: blob %s holds content with digest %s", ErrDigestMismatch, desc.Digest, actual)
	}
	return nil
}
