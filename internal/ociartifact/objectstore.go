package ociartifact

import (
	"context"
	"fmt"
	"strings"

	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/registry"

	"ptah.run/internal/artifactstore"
)

// IsArtifactRef reports whether raw names an artifact Ptah pulls through this
// package: an oci:// registry reference or an object-storage reference
// (s3://, gs://, azureblob://).
func IsArtifactRef(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	return strings.HasPrefix(trimmed, Scheme) || artifactstore.IsReference(trimmed)
}

// ParseArtifactRef parses a reference [IsArtifactRef] accepts. An oci://
// reference is read by [ParseRef]; an s3://, gs:// or azureblob:// one by the
// object-storage grammar, and [Reference.IsObjectStorage] reports it. Either
// kind with no selector resolves to :latest.
func ParseArtifactRef(raw string) (Reference, error) {
	if !artifactstore.IsReference(raw) {
		return ParseRef(raw)
	}
	ref, err := artifactstore.ParseReference(raw)
	if err != nil {
		return Reference{}, err
	}
	if ref.Selector() == "" {
		if ref, err = ref.WithSelector(DefaultTag); err != nil {
			return Reference{}, err
		}
	}
	return Reference{object: ref.String(), selector: ref.Selector(), tag: ref.Tag(), digest: ref.Digest() != ""}, nil
}

// openObjectSource opens the repository an object-storage reference names
// for reading.
func openObjectSource(ctx context.Context, raw string) (copyEndpoint, error) {
	ref, err := artifactstore.ParseReference(raw)
	if err != nil {
		return copyEndpoint{}, fmt.Errorf("%w: %w", ErrInvalidReference, err)
	}
	return openObjectEndpoint(ctx, ref)
}

// openObjectDestination opens the repository an object-storage reference
// names for writing. A digest is refused for the reason
// [Client.copyDestination] gives.
func openObjectDestination(ctx context.Context, raw string) (copyEndpoint, error) {
	ref, err := artifactstore.ParseReference(raw)
	if err != nil {
		return copyEndpoint{}, fmt.Errorf("%w: %w", ErrInvalidReference, err)
	}
	if ref.Digest() != "" {
		return copyEndpoint{}, fmt.Errorf("%w: %s", ErrDigestPush, ref)
	}
	return openObjectEndpoint(ctx, ref)
}

func openObjectEndpoint(ctx context.Context, ref artifactstore.Reference) (copyEndpoint, error) {
	var err error
	selector := ref.Selector()
	if selector == "" {
		selector = DefaultTag
		if ref, err = ref.WithSelector(DefaultTag); err != nil {
			return copyEndpoint{}, err
		}
	}
	target, err := artifactstore.Open(ctx, ref)
	if err != nil {
		return copyEndpoint{}, err
	}
	return copyEndpoint{
		target:    target,
		selector:  selector,
		display:   ref.String(),
		reference: Reference{object: ref.String(), selector: selector, tag: ref.Tag(), digest: ref.Digest() != ""},
	}, nil
}

// objectPinnedString renders an object-storage reference selecting digest.
func objectPinnedString(object, digest string) string {
	ref, err := artifactstore.ParseReference(object)
	if err != nil {
		return object
	}
	pinned, err := ref.WithSelector(digest)
	if err != nil {
		return object
	}
	return pinned.String()
}

// IsObjectStorage reports whether this reference addresses an artifact kept
// in object storage rather than in a registry or an image layout.
func (r Reference) IsObjectStorage() bool { return r.object != "" }

// withBackups wraps an endpoint with the stores [ClientOptions.Backups]
// names. Each backup is a repository location; it takes the endpoint's
// selector, so a push writes the same tag everywhere and a pull reads the
// same artifact from whichever store answers.
func (c *Client) withBackups(ctx context.Context, primary copyEndpoint) (copyEndpoint, error) {
	if len(c.options.Backups) == 0 {
		return primary, nil
	}
	backups := make([]artifactstore.Store, 0, len(c.options.Backups))
	for _, raw := range c.options.Backups {
		store, err := c.openBackup(ctx, strings.TrimSpace(raw), primary.selector)
		if err != nil {
			return copyEndpoint{}, fmt.Errorf("backup %s: %w", raw, err)
		}
		backups = append(backups, store)
	}
	mirrored := primary
	mirrored.target = artifactstore.NewMirror(artifactstore.Store{Name: primary.display, Target: primary.target}, backups...)
	return mirrored, nil
}

// openBackup opens one backup repository at selector.
func (c *Client) openBackup(ctx context.Context, raw, selector string) (artifactstore.Store, error) {
	switch {
	case artifactstore.IsReference(raw):
		ref, err := artifactstore.ParseReference(raw)
		if err != nil {
			return artifactstore.Store{}, err
		}
		if ref.Selector() != "" {
			return artifactstore.Store{}, errBackupSelector(raw)
		}
		if ref, err = ref.WithSelector(selector); err != nil {
			return artifactstore.Store{}, err
		}
		target, err := artifactstore.Open(ctx, ref)
		if err != nil {
			return artifactstore.Store{}, err
		}
		return artifactstore.Store{Name: ref.String(), Target: target}, nil
	case strings.HasPrefix(raw, Scheme):
		parsed, err := registry.ParseReference(strings.TrimPrefix(raw, Scheme))
		if err != nil {
			return artifactstore.Store{}, fmt.Errorf("%w: %v", ErrInvalidReference, err)
		}
		if parsed.Reference != "" {
			return artifactstore.Store{}, errBackupSelector(raw)
		}
		separator := ":"
		if strings.Contains(selector, ":") {
			separator = "@"
		}
		ref, err := ParseRef(raw + separator + selector)
		if err != nil {
			return artifactstore.Store{}, err
		}
		repository, err := c.repository(ref)
		if err != nil {
			return artifactstore.Store{}, err
		}
		return artifactstore.Store{Name: ref.String(), Target: repository}, nil
	default:
		return artifactstore.Store{}, fmt.Errorf(
			"%w: a backup is an %s repository or an object-storage reference (s3://, gs://, azureblob://)",
			ErrInvalidReference, Scheme)
	}
}

func errBackupSelector(raw string) error {
	return fmt.Errorf(
		"%w: %s names a tag or a digest; a backup names a repository, and takes the tag or digest of the reference it mirrors",
		ErrInvalidReference, raw)
}

// servedBackup names the backup that served the reads from target, and is
// empty when target has no backups or its primary served them.
func servedBackup(target oras.ReadOnlyTarget) string {
	mirror, ok := target.(*artifactstore.Mirror)
	if !ok {
		return ""
	}
	if name, backup := mirror.ServedBy(); backup {
		return name
	}
	return ""
}
