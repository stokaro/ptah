package artifactstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

const (
	// maxListingPageBytes bounds one page of a listing. A page holds at most
	// 5,000 entries on every provider.
	maxListingPageBytes = 32 << 20
	// directoryReads is how many objects of a directory are read at once.
	directoryReads = 8
)

// ErrDirectoryLimit reports a directory of objects that exceeds
// [DirectoryLimits].
var ErrDirectoryLimit = errors.New("directory limit exceeded")

// DirectoryLimits bounds what [ReadDirectory] reads. The sizes are checked
// against the listing, before anything is read, and again on the objects.
type DirectoryLimits struct {
	// Listed is how many objects the listing may name, read or not.
	Listed int
	// Files is how many objects are read.
	Files int
	// FileBytes is the size of one object, and TotalBytes of all of them.
	FileBytes  int64
	TotalBytes int64
}

// ParseDirectory parses the location of plain files in a bucket, a bucket and
// an optional prefix:
//
//	<scheme>://<bucket>[/<prefix>][/][?<parameters>]
//
// Such a location names no artifact, so a tag or a digest is refused.
func ParseDirectory(raw string) (Reference, error) {
	base, query, hasQuery := strings.Cut(raw, "?")
	if trimmed := strings.TrimSuffix(base, "/"); !strings.HasSuffix(trimmed, "/") {
		base = trimmed
	}
	if hasQuery {
		base += "?" + query
	}
	ref, rest, err := parseLocation(base)
	if err != nil {
		return Reference{}, err
	}
	shown := RedactQuery(raw)
	if strings.ContainsAny(rest, ":@") {
		return Reference{}, fmt.Errorf("%w: %q names a tag or a digest, and a directory of files has neither", ErrInvalidReference, shown)
	}
	if rest != "" {
		if err := validatePath(rest, shown); err != nil {
			return Reference{}, err
		}
	}
	ref.path = rest
	return ref, nil
}

// ReadDirectory reads the objects below the prefix ref names, keyed by their
// path below it, as [ParseDirectory] returns ref. covers says which paths are
// read; the others are left in the bucket. A prefix that holds no object is an
// error that wraps [fs.ErrNotExist]: a bucket has no empty directory, so an
// empty answer means a prefix written wrong.
func ReadDirectory(
	ctx context.Context, ref Reference, covers func(name string) bool, limits DirectoryLimits,
) (map[string][]byte, error) {
	bucket, err := openBucket(ctx, ref)
	if err != nil {
		return nil, err
	}
	files, err := readDirectory(ctx, bucket, ref.Path(), covers, limits)
	if err != nil {
		return nil, fmt.Errorf("read directory %s: %w", ref, err)
	}
	return files, nil
}

func tooLarge(limits DirectoryLimits) error {
	return fmt.Errorf("%w: the files are more than %d bytes together", ErrDirectoryLimit, limits.TotalBytes)
}

func readDirectory(
	ctx context.Context, bucket Bucket, root string, covers func(name string) bool, limits DirectoryLimits,
) (map[string][]byte, error) {
	prefix := ""
	if root != "" {
		prefix = root + "/"
	}
	var names []string
	var listed int
	var total int64
	err := bucket.List(ctx, prefix, func(object Object) error {
		if listed++; listed > limits.Listed {
			return fmt.Errorf("%w: more than %d objects are below the prefix", ErrDirectoryLimit, limits.Listed)
		}
		name := strings.TrimPrefix(object.Key, prefix)
		// A key that ends in a slash is the marker a console writes for a
		// folder, and holds nothing.
		if name == "" || strings.HasSuffix(name, "/") || !covers(name) {
			return nil
		}
		if !fs.ValidPath(name) || strings.Contains(name, "\\") {
			return fmt.Errorf("the object %q does not name a file below the prefix", object.Key)
		}
		total += object.Size
		switch {
		case object.Size > limits.FileBytes:
			return fmt.Errorf("%w: %s is %d bytes, and a file may have %d", ErrDirectoryLimit, name, object.Size, limits.FileBytes)
		case total > limits.TotalBytes:
			return tooLarge(limits)
		case len(names) == limits.Files:
			return fmt.Errorf("%w: more than %d files", ErrDirectoryLimit, limits.Files)
		}
		names = append(names, name)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if listed == 0 {
		return nil, fmt.Errorf("no object is below the prefix: %w", fs.ErrNotExist)
	}

	contents := make([][]byte, len(names))
	var read atomic.Int64
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(directoryReads)
	for index, name := range names {
		group.Go(func() error {
			data, err := bucket.Get(ctx, prefix+name, limits.FileBytes)
			if err != nil {
				return fmt.Errorf("read %s: %w", name, err)
			}
			if read.Add(int64(len(data))) > limits.TotalBytes {
				return tooLarge(limits)
			}
			contents[index] = data
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	files := make(map[string][]byte, len(names))
	for index, name := range names {
		files[name] = contents[index]
	}
	return files, nil
}
