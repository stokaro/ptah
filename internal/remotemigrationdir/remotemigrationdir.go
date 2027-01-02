// Package remotemigrationdir opens a migration directory that is not on disk: an
// artifact in an OCI registry or in object storage, which the vendor `atlas://`
// spelling can name, and the plain files below a prefix of a bucket.
//
// It exists so that the places which accept such a directory -- an `atlas.hcl`
// migration.dir, the data sources that stand for one, and the `--dir` flag --
// share one pull path. Two copies would be two answers to what a pulled
// directory is, what transport it uses, and when the fetch happens
// (stokaro/ptah#1210).
package remotemigrationdir

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/migrationartifact"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/ociartifact"
)

// Names reports whether a raw migration-directory value is a registry
// reference rather than a path.
func Names(raw string) bool {
	return strings.HasPrefix(strings.TrimSpace(raw), atlasregistry.Scheme)
}

// Open returns a filesystem over the migration directory the reference names.
//
// Nothing happens until the filesystem is READ. Resolution and fetch are both
// deferred, because both callers reach this before knowing whether the command
// will open the directory at all: a project file is read by every verb, and a
// flag is parsed before the verb decides what it needs. An eager pull would
// make `schema inspect --env prod` fail over a directory it never opens, and
// eager resolution would fail the same command whenever PTAH_ATLAS_REGISTRY is
// unset.
//
// The outcome is kept, error included: a verb that reads the directory twice
// must not fetch twice, and must not succeed the second time after failing the
// first.
//
// storage is what the selected env's `migration.repo` block declares; see
// [atlasregistry.ResolveIn] for how it and PTAH_ATLAS_REGISTRY decide where
// an `atlas://` reference is read from.
func Open(ctx context.Context, reference string, storage atlasregistry.Storage) fs.FS {
	return &lazyFS{
		fetch: func() (fs.FS, []byte, error) { return pull(ctx, strings.TrimSpace(reference), storage) },
	}
}

// bucketLimits bounds a directory of plain files as an artifact of the same
// directory is bounded.
var bucketLimits = artifactstore.DirectoryLimits{
	Listed: 100_000, Files: 10_000, FileBytes: 64 << 20, TotalBytes: 512 << 20,
}

// OpenBucket returns a filesystem over the migration files below the prefix ref
// names, which [artifactstore.ParseDirectory] read. The files are what a local
// directory of them would hold, `atlas.sum` included, and every other object is
// left in the bucket. Like [Open], it reads nothing until the filesystem is
// read, and reads the bucket once.
//
// A prefix that holds objects and no migration reads as an empty history, which
// every command accepts, and the log says that it is one.
func OpenBucket(ctx context.Context, ref artifactstore.Reference) fs.FS {
	return &lazyFS{fetch: func() (fs.FS, []byte, error) {
		files, err := artifactstore.ReadDirectory(ctx, ref, migrationsnapshot.Covers, bucketLimits)
		if err != nil {
			return nil, nil, err
		}
		if !slices.ContainsFunc(slices.Collect(maps.Keys(files)), migrationsnapshot.MayBeMigration) {
			slog.WarnContext(ctx, "no object below the prefix is a migration file, so the directory reads as an empty history", "directory", ref.String())
		}
		snapshot, err := fsnapshot.TakeFiles(files)
		if err != nil {
			return nil, nil, fmt.Errorf("read directory %s: %w", ref, err)
		}
		return snapshot, nil, nil
	}}
}

// pull resolves the reference and fetches the artifact it names.
//
// An `oci://`, `ecr://`, `s3://`, `gs://` or `azureblob://` reference is already a
// location: it carries the store, the repository and the tag, so it skips
// [atlasregistry.ResolveIn], which exists to compose those from the
// configured storage for a bare `atlas://` repository. Composing anyway would
// prefix a root onto a store the author already named (stokaro/ptah#1215).
// The storage still decides its backups: a location beneath the repo block's
// url is mirrored by the block's backups as the `atlas://` reference naming
// it would be, so spelling the location out does not lose the fallback.
func pull(ctx context.Context, reference string, storage atlasregistry.Storage) (directory fs.FS, schemas []byte, err error) {
	location := strings.TrimSpace(reference)
	var backups []string
	if atlasregistry.IsReference(location) {
		resolved, err := atlasregistry.ResolveIn(reference, storage)
		if err != nil {
			return nil, nil, err
		}
		location = resolved.Location
		backups = resolved.Backups
	} else {
		mirrors, err := atlasregistry.BackupsFor(location, storage)
		if err != nil {
			return nil, nil, err
		}
		backups = mirrors
	}
	plainHTTP, err := atlasregistry.PlainHTTP.Resolve()
	if err != nil {
		return nil, nil, fmt.Errorf("reading the registry transport setting: %w", err)
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: plainHTTP, Backups: backups})
	if err != nil {
		return nil, nil, fmt.Errorf("opening the registry client: %w", err)
	}
	artifact, err := migrationartifact.Pull(ctx, client, location)
	if err != nil {
		return nil, nil, err
	}
	return artifact.FileSystem, artifact.Schemas, nil
}

// lazyFS resolves and pulls on first read.
type lazyFS struct {
	once    sync.Once
	fetch   func() (directory fs.FS, schemas []byte, err error)
	fsys    fs.FS
	schemas []byte
	err     error
}

func (l *lazyFS) resolve() (fs.FS, error) {
	l.once.Do(func() { l.fsys, l.schemas, l.err = l.fetch() })
	return l.fsys, l.err
}

func (l *lazyFS) Open(name string) (fs.File, error) {
	fsys, err := l.resolve()
	if err != nil {
		return nil, err
	}
	return fsys.Open(name)
}

// StoredSchemas returns the schemas stored with the directory, or nil; see
// [migrationartifact.SchemaSource].
func (l *lazyFS) StoredSchemas() ([]byte, error) {
	_, err := l.resolve()
	return l.schemas, err
}

// ReadDir keeps the fast path a directory read would otherwise lose: without
// it, fs.ReadDir falls back to Open and the pulled artifact's own ReadDirFS
// implementation goes unused.
func (l *lazyFS) ReadDir(name string) ([]fs.DirEntry, error) {
	fsys, err := l.resolve()
	if err != nil {
		return nil, err
	}
	return fs.ReadDir(fsys, name)
}
