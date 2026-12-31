package agentpatch

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"testing/fstest"

	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/migrateops"
	"ptah.run/migration/migrationfile"
)

// projectedFS is an artifact directory with the changes of a plan made: what the
// directory holds once the patch is applied, without applying it.
type projectedFS struct {
	base    fs.FS
	written fstest.MapFS
	deleted map[string]bool
}

func projected(base fs.FS, files []FileChange) projectedFS {
	view := projectedFS{base: base, written: make(fstest.MapFS), deleted: make(map[string]bool)}
	for _, file := range files {
		if file.Operation == Delete {
			view.deleted[file.Path] = true
			continue
		}
		view.written[file.Path] = &fstest.MapFile{Data: file.content, Mode: createdFileMode}
	}
	return view
}

// Open opens the file the patch writes where there is one, and the file of the
// directory otherwise.
func (p projectedFS) Open(name string) (fs.File, error) {
	if p.deleted[name] {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	if _, written := p.written[name]; written {
		return p.written.Open(name)
	}
	return p.base.Open(name)
}

// ReadDir lists a directory after the patch, sorted by name. A plan adds no
// directories, so every directory is one the base holds.
func (p projectedFS) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(p.base, name)
	if err != nil {
		return nil, err
	}
	entries = slices.DeleteFunc(entries, func(entry fs.DirEntry) bool {
		full := path.Join(name, entry.Name())
		_, written := p.written[full]
		return written || p.deleted[full]
	})
	for full := range p.written {
		if path.Dir(full) != name {
			continue
		}
		info, err := p.written.Stat(full)
		if err != nil {
			return nil, err
		}
		entries = append(entries, fs.FileInfoToDirEntry(info))
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, nil
}

// checkMigrationNames refuses the changes of a migration patch that leave a
// directory Ptah does not read: a name no migration format has, or a second file
// for a version and direction the directory already has.
//
// It is the check the checksum refresh of an apply makes, made while nobody has
// approved anything. The first result refuses the patch, and the second is why
// an apply cannot succeed although the patch is not to blame: the directory was
// unreadable before it. Such a patch keeps its preview, because a person can
// still review it, and because the next patch may be the one that repairs the
// directory.
func checkMigrationNames(scope *agentworkspace.Scope, files []FileChange) (refused, blocked error) {
	if scope.Class() != agentpolicy.ClassMigrations {
		return nil, nil
	}
	base := os.DirFS(scope.Path())
	err := migrateops.CheckRehash(projected(base, files), scope.Path(), migrationfile.DirFormatAuto)
	if err == nil {
		return nil, nil
	}
	if _, unreadable := errors.AsType[*fs.PathError](err); unreadable {
		return fmt.Errorf("read the migration directory: %w", err), nil
	}
	err = fmt.Errorf("%w: %w", ErrInvalidPatch, err)
	if migrateops.CheckRehash(base, scope.Path(), migrationfile.DirFormatAuto) != nil {
		return nil, err
	}
	return err, nil
}

// refuseNewDirectory refuses a file in a directory that is not there. A patch
// is a list of files, and undoing one restores files, so it creates none.
func refuseNewDirectory(scope *agentworkspace.Scope, clean string) error {
	parent := path.Dir(clean)
	if parent == "." {
		return nil
	}
	_, err := scope.Stat(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %q is in the directory %q, which does not exist, and a patch does not create directories",
			ErrInvalidPatch, clean, parent)
	}
	return err
}
