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

	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/migrateops"
	"ptah.run/internal/migrationversion"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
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

// directoryReading is what reading a migration directory whole answers.
type directoryReading struct {
	// unhashable is why Ptah can write no checksum file for the directory. No
	// patch of it can be applied.
	unhashable error
	// unusable is a name or a pair of names that every run of the directory
	// refuses, although its files can be hashed.
	unusable error
}

// problem is the first reason the reading gives, nil when there is none.
func (r directoryReading) problem() error {
	if r.unhashable != nil {
		return r.unhashable
	}
	return r.unusable
}

// readDirectory reads the names of a migration directory as an apply does: the
// checksum refresh first, then the gate that loads the refreshed directory. dir
// is what an error calls it.
//
// The gate finds more than names, such as SQL it cannot read and a missing down
// file. Those are findings about the content of a migration, which an apply
// reports with the rest of its verification, so they are no problem here.
func readDirectory(view projectedFS, dir string) directoryReading {
	name, sum, err := migrateops.ComputeRehash(view, dir, migrationfile.DirFormatAuto)
	if err != nil {
		return directoryReading{unhashable: err}
	}
	// The checksum file decides which grammar reads the directory.
	view.written[name] = &fstest.MapFile{Data: sum, Mode: createdFileMode}

	reading := migrationfile.Reading{AnyMigrationFormat: true}
	files, err := reading.Discover(view)
	if err != nil {
		return directoryReading{unusable: err}
	}
	if _, err := reading.DiscoverRepeatables(view); err != nil {
		return directoryReading{unusable: err}
	}
	if len(files) == 0 || files[0].Format != migrationfile.DirFormatAtlas {
		return directoryReading{}
	}
	// Discovery refuses two Ptah files of one version. The revision an Atlas
	// file belongs to is known only once the directory is loaded.
	_, err = migrator.NewFSMigrationProvider(view, migrator.WithRepeatableMigrations(), migrator.WithAnyMigrationFormat())
	if duplicate, is := errors.AsType[*migrationfile.DuplicateFileError](err); is {
		return directoryReading{unusable: duplicate}
	}
	if spelling, is := errors.AsType[*migrationversion.SpellingError](err); is {
		return directoryReading{unusable: spelling}
	}
	return directoryReading{}
}

// checkMigrationNames refuses a migration patch that leaves a directory Ptah
// does not read: a name its format has no place for, or a second file for a
// version and direction the directory already has.
//
// It answers what an apply would, while nobody has approved anything. A problem
// the directory has without the patch is not the patch's: where the directory
// can still be hashed, the gates leave such a problem alone too, and the patch
// goes through. Where it cannot, no patch can be applied, and blocked says so.
// The plan keeps its preview then, because a person can still review it.
func checkMigrationNames(scope *agentworkspace.Scope, files []FileChange) (refused, blocked error) {
	if scope.Class() != agentpolicy.ClassMigrations {
		return nil, nil
	}
	base := os.DirFS(scope.Path())
	after := readDirectory(projected(base, files), scope.Path())
	if after.problem() == nil {
		return nil, nil
	}
	before := readDirectory(projected(base, nil), scope.Path())
	if before.problem() == nil || before.problem().Error() != after.problem().Error() {
		return fmt.Errorf("%w: %w", ErrInvalidPatch, after.problem()), nil
	}
	if after.unhashable == nil {
		return nil, nil
	}
	return nil, agentdiag.Errorf(agentdiag.CodeVerificationUnavailable,
		"Ptah cannot read the migration directory, with this patch or without it: %w", after.unhashable)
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
