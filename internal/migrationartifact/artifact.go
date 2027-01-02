// Package migrationartifact maps Ptah migration directories to OCI artifacts.
package migrationartifact

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"strings"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"

	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/storedschema"
	"ptah.run/migration/migrationfile"
)

const (
	// LayerMediaType identifies files contained in a migration artifact.
	LayerMediaType = "application/vnd.stokaro.ptah.migration.file.v1"

	annotationDirFormat = "io.stokaro.ptah.migration-format"
)

// PushOptions controls migration artifact metadata and tags.
type PushOptions struct {
	Tags          []string
	WriteOnceTags []string
	DirFormat     migrationfile.DirFormat
	Annotations   map[string]string
	// Schemas is the file of [storedschema] to publish with the directory, or
	// nil. It is a layer of its own media type and no file of the directory.
	Schemas []byte
}

// Artifact is a validated migration directory retrieved from OCI storage.
type Artifact struct {
	FileSystem fs.FS
	Descriptor ocispec.Descriptor
	Reference  ociartifact.Reference
	DirFormat  migrationfile.DirFormat
	// Backup is the backup repository that served the pull because the
	// primary was unavailable, and empty when the primary served it.
	Backup string
	// Schemas is the file of stored schemas the directory was pushed with, or
	// nil. FileSystem does not hold it.
	Schemas []byte
}

// SchemaSource is a migration directory on a filesystem that also gives the
// stored schemas of the artifact it came from.
type SchemaSource interface {
	// StoredSchemas returns what [Artifact.Schemas] holds.
	StoredSchemas() ([]byte, error)
}

// StoredSchemas returns the stored schemas directory gives as a [SchemaSource],
// or nil for any other filesystem.
func StoredSchemas(directory fs.FS) ([]byte, error) {
	source, ok := directory.(SchemaSource)
	if !ok {
		return nil, nil
	}
	return source.StoredSchemas()
}

type preparedArtifact struct {
	FileSystem  fs.FS
	DirFormat   migrationfile.DirFormat
	Annotations map[string]string
}

// WriteToDir reconstructs the migration directory under dir.
func (a Artifact) WriteToDir(dir string) error {
	return (ociartifact.Artifact{FileSystem: a.FileSystem}).WriteToDir(dir)
}

// VersionTag returns the conventional write-once version tag for timestamp.
func VersionTag(timestamp time.Time) string {
	return ociartifact.VersionTag(timestamp)
}

// Capture returns the immutable migration inputs accepted by Ptah.
func Capture(fsys fs.FS, format migrationfile.DirFormat) (fs.FS, error) {
	normalized, err := migrationfile.ParseDirFormat(string(format))
	if err != nil {
		return nil, err
	}
	snapshot, err := captureEntries(fsys)
	if err != nil {
		return nil, err
	}
	// An artifact carries the directory to the engine that runs it, so a
	// file of any native migration format is captured; an Atlas-format
	// directory still refuses one.
	files, err := migrationfile.Reading{Format: normalized, AnyMigrationFormat: true}.Discover(snapshot)
	if err != nil {
		return nil, fmt.Errorf("validate migration artifact: %w", err)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("migration artifact contains no migration files")
	}
	return snapshot, nil
}

// captureEntries snapshots the files a migration directory is made of, after
// refusing a symbolic link or any other entry that is not a regular file. It
// does not read the files as migrations: [Capture] does that, and an
// unvalidated pull stops here.
func captureEntries(fsys fs.FS) (fs.FS, error) {
	if err := validateEntries(fsys); err != nil {
		return nil, err
	}
	snapshot, err := migrationsnapshot.Capture(fsys)
	if err != nil {
		return nil, fmt.Errorf("capture migration artifact: %w", err)
	}
	return snapshot, nil
}

func validateEntries(fsys fs.FS) error {
	return fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%w: symbolic link %q", ociartifact.ErrUnsafeArtifactPath, name)
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat migration artifact input %q: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: non-regular file %q", ociartifact.ErrUnsafeArtifactPath, name)
		}
		return nil
	})
}

// Push stores a migration directory through client.
func Push(
	ctx context.Context,
	client *ociartifact.Client,
	ref string,
	fsys fs.FS,
	opts PushOptions,
) (ociartifact.PushResult, error) {
	if client == nil {
		return ociartifact.PushResult{}, fmt.Errorf("OCI client is required")
	}
	prepared, err := prepare(fsys, opts)
	if err != nil {
		return ociartifact.PushResult{}, err
	}
	return client.Push(ctx, ref, prepared.FileSystem, pushOptions(prepared, opts))
}

// PushTo stores a migration directory in target.
func PushTo(
	ctx context.Context,
	target oras.Target,
	fsys fs.FS,
	opts PushOptions,
) (ociartifact.PushResult, error) {
	prepared, err := prepare(fsys, opts)
	if err != nil {
		return ociartifact.PushResult{}, err
	}
	return ociartifact.PushTo(ctx, target, prepared.FileSystem, pushOptions(prepared, opts))
}

func pushOptions(prepared preparedArtifact, opts PushOptions) ociartifact.PushOptions {
	return ociartifact.PushOptions{
		ArtifactType:    ociartifact.MigrationArtifactType,
		LayerMediaType:  LayerMediaType,
		LayerMediaTypes: map[string]string{storedschema.FileName: storedschema.MediaType},
		Tags:            opts.Tags,
		WriteOnceTags:   opts.WriteOnceTags,
		Annotations:     prepared.Annotations,
	}
}

func pullOptions() ociartifact.PullOptions {
	return ociartifact.PullOptions{
		ExpectedArtifactTypes:   []string{ociartifact.MigrationArtifactType},
		AcceptedLayerMediaTypes: []string{LayerMediaType, storedschema.MediaType},
	}
}

// Pull retrieves and validates a migration directory through client.
func Pull(ctx context.Context, client *ociartifact.Client, ref string) (Artifact, error) {
	pulled, err := pullArtifact(ctx, client, ref)
	if err != nil {
		return Artifact{}, err
	}
	return validatePulled(pulled)
}

// PullUnvalidated retrieves a migration directory through client without
// reading it as migrations. Everything the artifact says about itself is still
// checked: the manifest, the artifact type, the layer media types, sizes and
// digests, each file name and its path, the migration-format annotation, and
// that every entry is a regular file, and that the artifact holds at least one
// migration file: a SQL file, or a file of a native migration format. What the
// files hold is not: a name the format does not read is left for the command
// that reads the directory to report. An artifact with no migration file is
// refused here, because a directory with nothing in it reads as a history with
// nothing to apply, and the next command would report success.
func PullUnvalidated(ctx context.Context, client *ociartifact.Client, ref string) (Artifact, error) {
	pulled, err := pullArtifact(ctx, client, ref)
	if err != nil {
		return Artifact{}, err
	}
	format, err := migrationfile.ParseDirFormat(pulled.Annotations[annotationDirFormat])
	if err != nil {
		return Artifact{}, fmt.Errorf("invalid migration artifact format: %w", err)
	}
	snapshot, err := captureEntries(pulled.FileSystem)
	if err != nil {
		return Artifact{}, err
	}
	holds, err := holdsMigrationFile(snapshot, format)
	if err != nil {
		return Artifact{}, err
	}
	if !holds {
		return Artifact{}, fmt.Errorf("migration artifact contains no migration files")
	}
	return Artifact{
		FileSystem: snapshot,
		Descriptor: pulled.Descriptor,
		Reference:  pulled.Reference,
		DirFormat:  format,
		Backup:     pulled.Backup,
	}, nil
}

// holdsMigrationFile reports whether fsys, read in format, holds a regular
// file whose name ends in .sql, at any depth, or a file the reading reads as a
// migration of a native format, or refuses by its name, whatever engine
// declares the format. A leftover copy, such as a name ending in .sql.orig or
// a copy of a native file beside the file it copies, is neither: every reader
// of the directory leaves it out (see [migrationfile.Reading]).
func holdsMigrationFile(fsys fs.FS, format migrationfile.DirFormat) (bool, error) {
	found := false
	err := fs.WalkDir(fsys, ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && strings.EqualFold(path.Ext(name), ".sql") {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	if err != nil || found {
		return found, err
	}
	native, err := migrationfile.Reading{Format: format}.NativeFileNames(fsys)
	return len(native) != 0, err
}

func pullArtifact(ctx context.Context, client *ociartifact.Client, ref string) (ociartifact.Artifact, error) {
	if client == nil {
		return ociartifact.Artifact{}, fmt.Errorf("OCI client is required")
	}
	return client.Pull(ctx, ref, pullOptions())
}

// PullFrom retrieves and validates a migration directory from target.
func PullFrom(ctx context.Context, target oras.ReadOnlyTarget, selector string) (Artifact, error) {
	pulled, err := ociartifact.PullFrom(ctx, target, selector, pullOptions())
	if err != nil {
		return Artifact{}, err
	}
	return validatePulled(pulled)
}

func prepare(
	fsys fs.FS,
	opts PushOptions,
) (preparedArtifact, error) {
	format, err := migrationfile.ParseDirFormat(string(opts.DirFormat))
	if err != nil {
		return preparedArtifact{}, err
	}
	snapshot, err := Capture(fsys, format)
	if err != nil {
		return preparedArtifact{}, err
	}
	if opts.Schemas != nil {
		if snapshot, err = withSchemas(snapshot, opts.Schemas); err != nil {
			return preparedArtifact{}, err
		}
	}
	annotations := maps.Clone(opts.Annotations)
	if annotations == nil {
		annotations = make(map[string]string)
	}
	annotations[annotationDirFormat] = string(format)
	return preparedArtifact{
		FileSystem:  snapshot,
		DirFormat:   format,
		Annotations: annotations,
	}, nil
}

func withSchemas(directory fs.FS, schemas []byte) (fs.FS, error) {
	captured, err := fsnapshot.Capture(directory)
	if err != nil {
		return nil, err
	}
	return captured.WithFiles(map[string][]byte{storedschema.FileName: schemas})
}

// readSchemas returns the stored schemas of a pulled artifact, or nil.
func readSchemas(pulled fs.FS) ([]byte, error) {
	schemas, err := fs.ReadFile(pulled, storedschema.FileName)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return schemas, err
}

func validatePulled(pulled ociartifact.Artifact) (Artifact, error) {
	format, err := migrationfile.ParseDirFormat(pulled.Annotations[annotationDirFormat])
	if err != nil {
		return Artifact{}, fmt.Errorf("invalid migration artifact format: %w", err)
	}
	snapshot, err := Capture(pulled.FileSystem, format)
	if err != nil {
		return Artifact{}, err
	}
	schemas, err := readSchemas(pulled.FileSystem)
	if err != nil {
		return Artifact{}, err
	}
	return Artifact{
		Schemas:    schemas,
		FileSystem: snapshot,
		Descriptor: pulled.Descriptor,
		Reference:  pulled.Reference,
		DirFormat:  format,
		Backup:     pulled.Backup,
	}, nil
}
