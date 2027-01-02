package ociartifact

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/registry"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/ecrref"
	"ptah.run/internal/rundiag"
)

// IsArtifactRef reports whether raw names an artifact Ptah pulls through this
// package: an oci:// or ecr:// registry reference, or an object-storage
// reference (s3://, gs://, azureblob://).
func IsArtifactRef(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	return IsRegistryRef(trimmed) || artifactstore.IsReference(trimmed)
}

// ParseArtifactRef parses a reference [IsArtifactRef] accepts. An oci:// or ecr://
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

// StoreKind names the kind of store the reference addresses: the
// object-storage scheme for a bucket (s3, gs or azureblob), and oci for a
// registry or an image layout, which hold the same OCI layout.
func (r Reference) StoreKind() string {
	if r.object == "" {
		return "oci"
	}
	scheme, _, _ := strings.Cut(r.object, "://")
	return scheme
}

// backupUse says what an operation does with its backups.
type backupUse int

const (
	// backupsForRead opens a backup on its first use. A read reaches a
	// backup only when every store before it is unavailable, so a backup
	// that cannot be opened -- a gs:// one on a machine without Application
	// Default Credentials -- must not fail a read its primary serves.
	backupsForRead backupUse = iota
	// backupsForWrite opens every backup before anything is written: a write
	// goes to every store, and one that cannot be opened is better refused
	// before the primary changes.
	backupsForWrite
)

// withBackups wraps an endpoint with the stores [ClientOptions.Backups]
// names. Each backup is a repository location; it takes the endpoint's
// selector, so a push writes the same tag everywhere and a pull reads the
// same artifact from whichever store answers. Every backup reference is
// parsed here, whatever use says, so a malformed one is refused before any
// request.
func (c *Client) withBackups(ctx context.Context, primary copyEndpoint, use backupUse) (copyEndpoint, error) {
	if len(c.options.Backups) == 0 {
		return primary, nil
	}
	backups := make([]artifactstore.Store, 0, len(c.options.Backups))
	for _, raw := range c.options.Backups {
		name, open, err := c.planBackup(ctx, strings.TrimSpace(raw), primary.selector)
		if err != nil {
			return copyEndpoint{}, fmt.Errorf("backup %s: %w", artifactstore.RedactQuery(raw), err)
		}
		var target oras.Target = &lazyTarget{open: open}
		if use == backupsForWrite {
			if target, err = open(); err != nil {
				return copyEndpoint{}, fmt.Errorf("backup %s: %w", name, err)
			}
		}
		backups = append(backups, artifactstore.Store{Name: name, Target: target})
	}
	mirrored := primary
	mirror := artifactstore.NewMirror(artifactstore.Store{Name: primary.display, Target: primary.target}, backups...)
	mirror.AttemptTimeout = min(defaultResponseHeaderTimeout, c.options.OperationTimeout/time.Duration(len(backups)+1))
	mirrored.target = mirror
	return mirrored, nil
}

// planBackup parses one backup repository at selector, and returns its name
// and how it is opened.
func (c *Client) planBackup(ctx context.Context, raw, selector string) (string, func() (oras.Target, error), error) {
	switch {
	case artifactstore.IsReference(raw):
		ref, err := artifactstore.ParseReference(raw)
		if err != nil {
			return "", nil, err
		}
		if ref.Selector() != "" {
			return "", nil, errBackupSelector(raw)
		}
		if ref, err = ref.WithSelector(selector); err != nil {
			return "", nil, err
		}
		return ref.String(), func() (oras.Target, error) { return artifactstore.Open(ctx, ref) }, nil
	case IsRegistryRef(raw):
		ref, err := registryBackup(raw, selector)
		if err != nil {
			return "", nil, err
		}
		return ref.String(), func() (oras.Target, error) { return c.repository(ref) }, nil
	default:
		return "", nil, fmt.Errorf(
			"%w: a backup is an %s or %s repository, or an object-storage reference (s3://, gs://, azureblob://)",
			ErrInvalidReference, Scheme, ecrref.Scheme)
	}
}

// registryBackup reads one registry repository, which names no tag or digest of
// its own, and returns the reference to selector in it.
func registryBackup(raw, selector string) (Reference, error) {
	suffix := ":" + selector
	if strings.Contains(selector, ":") {
		suffix = "@" + selector
	}
	if ecrref.Is(raw) {
		parsed, err := ecrref.Parse(raw)
		if err != nil {
			return Reference{}, fmt.Errorf("%w: %w", ErrInvalidReference, err)
		}
		if err := refuseBackupSelector(raw, parsed.Registry+"/"+parsed.Path); err != nil {
			return Reference{}, err
		}
		parsed.Path += suffix
		return ParseRef(parsed.String())
	}
	// The parser repeats a malformed repository or tag in its error, and the
	// query is part of either; refused first, it is repeated nowhere.
	if strings.ContainsAny(raw, "?#") {
		return Reference{}, fmt.Errorf("%w: query strings and fragments are not supported", ErrInvalidReference)
	}
	if err := refuseBackupSelector(raw, strings.TrimPrefix(raw, Scheme)); err != nil {
		return Reference{}, err
	}
	return ParseRef(raw + suffix)
}

// refuseBackupSelector refuses a backup whose repository carries a tag or a
// digest. raw is how the caller wrote it.
func refuseBackupSelector(raw, repository string) error {
	parsed, err := registry.ParseReference(repository)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidReference, err)
	}
	if parsed.Reference != "" {
		return errBackupSelector(raw)
	}
	return nil
}

// lazyTarget opens a backup on its first use; see [backupsForRead]. An open
// that fails is the answer of every later call, so the store is not opened
// again for each layer of an artifact.
type lazyTarget struct {
	open func() (oras.Target, error)

	once   sync.Once
	target oras.Target
	err    error
}

func (l *lazyTarget) get() (oras.Target, error) {
	l.once.Do(func() {
		l.target, l.err = l.open()
		if l.err != nil {
			l.err = fmt.Errorf("open the backup: %w", l.err)
		}
	})
	return l.target, l.err
}

func (l *lazyTarget) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	target, err := l.get()
	if err != nil {
		return nil, err
	}
	return target.Fetch(ctx, desc)
}

func (l *lazyTarget) Exists(ctx context.Context, desc ocispec.Descriptor) (bool, error) {
	target, err := l.get()
	if err != nil {
		return false, err
	}
	return target.Exists(ctx, desc)
}

func (l *lazyTarget) Push(ctx context.Context, expected ocispec.Descriptor, content io.Reader) error {
	target, err := l.get()
	if err != nil {
		return err
	}
	return target.Push(ctx, expected, content)
}

func (l *lazyTarget) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	target, err := l.get()
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	return target.Resolve(ctx, reference)
}

func (l *lazyTarget) Tag(ctx context.Context, desc ocispec.Descriptor, reference string) error {
	target, err := l.get()
	if err != nil {
		return err
	}
	return target.Tag(ctx, desc, reference)
}

func errBackupSelector(raw string) error {
	return fmt.Errorf(
		"%w: %s names a tag or a digest; a backup names a repository, and takes the tag or digest of the reference it mirrors",
		ErrInvalidReference, artifactstore.RedactQuery(raw))
}

// servedBackup names the backup that served the reads from target, and is
// empty when target has no backups or its primary served them. When a backup
// served, it raises a warning for the run ctx carries that names the backup
// and the error each store before it answered, so no surface reads from a
// backup in silence: a receipt is printed only by the commands that have one.
func servedBackup(ctx context.Context, primary string, target oras.ReadOnlyTarget) string {
	mirror, ok := target.(*artifactstore.Mirror)
	if !ok {
		return ""
	}
	backup, cause := mirror.ServedBy()
	if cause == nil {
		return ""
	}
	// A service error can span several lines; the warning is one.
	reason := strings.Join(strings.Fields(cause.Error()), " ")
	_ = rundiag.Warn(ctx, rundiag.Stream(ctx), rundiag.ServedByBackup, rundiag.Record{
		Key:  primary + "\x00" + backup,
		Line: fmt.Sprintf("%s was read from the backup %s, because the primary did not serve it: %s", primary, backup, reason),
		Attrs: []slog.Attr{
			slog.String("primary", primary), slog.String("backup", backup), slog.String("cause", reason),
		},
	})
	rundiag.Settle(ctx, rundiag.ServedByBackup)
	return backup
}

// SiblingTag appends suffix to a writable destination's tag. Resolve the
// default tag before appending, and validate the result before publication.
func SiblingTag(raw, suffix string) (string, error) {
	if IsLayoutRef(raw) {
		path, tag, err := LayoutPath(raw)
		if err != nil {
			return "", err
		}
		if _, err := validatedTags([]string{tag + suffix}); err != nil {
			return "", err
		}
		return LayoutScheme + path + ":" + tag + suffix, nil
	}
	ref, err := ParseArtifactRef(raw)
	if err != nil {
		return "", err
	}
	if ref.IsDigest() {
		return "", fmt.Errorf("%w: %s", ErrDigestPush, ref)
	}
	tag := ref.Selector() + suffix
	if _, err := validatedTags([]string{tag}); err != nil {
		return "", err
	}
	if ref.object != "" {
		obj, err := artifactstore.ParseReference(ref.object)
		if err != nil {
			return "", err
		}
		sibling, err := obj.WithSelector(tag)
		if err != nil {
			return "", err
		}
		return sibling.String(), nil
	}
	return ref.String() + suffix, nil
}
