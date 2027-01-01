// Package migrateops implements checksum-aware maintenance of a migration
// directory: removing, rebasing (re-timestamping to the end of history), and
// re-hashing after an in-place edit. Every mutating operation regenerates the
// integrity file (ptah.sum / atlas.sum) atomically so the directory stays
// consistent, and callers can layer an applied-migration guard on top with
// EnsureNotApplied so already-applied history is never rewritten. It backs the
// `ptah migrations rm | edit | rebase` commands (#662).
package migrateops

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationversion"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Result reports the outcome of a maintenance operation for CLI display.
type Result struct {
	// Files are the migration file names the operation touched (deleted or
	// renamed), in sorted order.
	Files []string
	// SumFile is the integrity file name that was rewritten.
	SumFile string
}

// Remove deletes every file belonging to version (its up and down pair) from dir
// and rewrites the integrity file. It errors if the version is not present.
func Remove(dir, version string, format migrationfile.DirFormat) (*Result, error) {
	format, err := resolveFormat(dir, format)
	if err != nil {
		return nil, err
	}
	matched, _, err := versionedFiles(dir, version, format)
	if err != nil {
		return nil, err
	}
	if len(matched) == 0 {
		return nil, fmt.Errorf("migration version %s not found in %s", version, dir)
	}

	removed := make([]string, 0, len(matched))
	for _, f := range matched {
		name := filepath.Base(f.Path)
		if err := os.Remove(filepath.Join(dir, filepath.FromSlash(f.Path))); err != nil {
			return nil, fmt.Errorf("remove %s: %w", name, err)
		}
		removed = append(removed, name)
	}
	slices.Sort(removed)
	return rehash(dir, format, removed)
}

// Rebased is one migration a rebase moved.
type Rebased struct {
	// Version is the version the migration had, as the caller named it. The file
	// can spell it with leading zeros.
	Version string
	// NewVersion is the version it has now.
	NewVersion int64
	// Files are its renamed files, in sorted order.
	Files []string
	// Checkpoint names a snapshot the migration moved past.
	Checkpoint string
}

// rename is one file a rebase moves, both names relative to the directory.
type rename struct{ oldRel, newRel string }

// Rebase moves the migrations at versions to the end of history, in the order
// given, by re-timestamping the up/down pair of each to a fresh version greater
// than every version before it, then rewrites the integrity file once. Because
// it changes versions, it is only valid for unapplied migrations (the caller
// enforces that with EnsureNotApplied).
//
// Every rename is planned and checked before a file is touched, and a rename
// that fails puts the earlier ones back, so either all the migrations move or
// none does.
func Rebase(dir string, versions []string, format migrationfile.DirFormat, data migrationfile.AtlasTemplateData) (_ []Rebased, _ *Result, err error) {
	if len(versions) == 0 {
		return nil, nil, errors.New("no migration version to rebase")
	}
	format, err = resolveFormat(dir, format)
	if err != nil {
		return nil, nil, err
	}
	var all []migrationfile.File
	selected := make([][]migrationfile.File, 0, len(versions))
	seen := make(map[string]bool, len(versions))
	for _, version := range versions {
		matched, files, err := versionedFiles(dir, version, format)
		if err != nil {
			return nil, nil, err
		}
		if len(matched) == 0 {
			return nil, nil, fmt.Errorf("migration version %s not found in %s", version, dir)
		}
		spelling := matched[0].RevisionVersion()
		if seen[spelling] {
			return nil, nil, fmt.Errorf("migration version %s is named twice", version)
		}
		seen[spelling] = true
		all, selected = files, append(selected, matched)
	}
	if alreadyLast(all, selected) {
		return nil, nil, alreadyLastError(versions)
	}

	moved, plan, err := planRebase(dir, all, versions, selected, format, data)
	if err != nil {
		return nil, nil, err
	}
	touched := make([]string, 0, len(plan))
	for index, step := range plan {
		if err := os.Rename(filepath.Join(dir, step.oldRel), filepath.Join(dir, step.newRel)); err != nil {
			return nil, nil, errors.Join(fmt.Errorf("rename %s: %w", step.oldRel, err), undoRenames(dir, plan[:index]))
		}
		touched = append(touched, filepath.ToSlash(step.newRel))
	}
	slices.Sort(touched)
	res, err := rehash(dir, format, touched)
	if err != nil {
		return nil, nil, errors.Join(err, undoRenames(dir, plan))
	}
	return moved, res, nil
}

// alreadyLast reports whether the selected migrations end the history in the
// order given, so that moving them would change only their versions.
func alreadyLast(all []migrationfile.File, selected [][]migrationfile.File) bool {
	var order []string
	for _, file := range all {
		if version := file.RevisionVersion(); !slices.Contains(order, version) {
			order = append(order, version)
		}
	}
	wanted := make([]string, 0, len(selected))
	for _, files := range selected {
		wanted = append(wanted, files[0].RevisionVersion())
	}
	return len(order) >= len(wanted) && slices.Equal(order[len(order)-len(wanted):], wanted)
}

func alreadyLastError(versions []string) error {
	if len(versions) == 1 {
		return fmt.Errorf("migration version %s is already last; rebase would not move it", versions[0])
	}
	return fmt.Errorf("migration versions %s are already last in this order; rebase would not move them", strings.Join(versions, ", "))
}

// planRebase chooses the new name of every selected file and touches none. It
// validates the names, so one Ptah's reader would reject, or a collision, fails
// the whole operation rather than leaving a half-renamed, unreadable directory.
func planRebase(
	dir string,
	all []migrationfile.File,
	versions []string,
	selected [][]migrationfile.File,
	format migrationfile.DirFormat,
	data migrationfile.AtlasTemplateData,
) ([]Rebased, []rename, error) {
	// last is the newest version and the last name so far. Each migration that
	// is planned becomes the last one for the next.
	last := all[len(all)-1].Path
	maxVersion := int64(0)
	for _, file := range all {
		maxVersion = max(maxVersion, file.Version)
	}
	moved := make([]Rebased, 0, len(versions))
	var plan []rename
	for index, matched := range selected {
		version := versions[index]
		checkpoint, err := checkRebaseCheckpoints(dir, all, matched[0].RevisionVersion(), data)
		if err != nil {
			return nil, nil, err
		}
		newVersion, err := rebaseVersion(maxVersion, format)
		if err != nil {
			return nil, nil, err
		}
		if format == migrationfile.DirFormatAtlas {
			var ok bool
			if newVersion, ok = migrationversion.AtlasAfter(last, newVersion); !ok {
				return nil, nil, fmt.Errorf("cannot rebase version %s after %s in Atlas file name order", version, last)
			}
		}
		migration := Rebased{Version: version, NewVersion: newVersion, Checkpoint: checkpoint}
		for _, file := range matched {
			step, err := planRename(dir, file, newVersion, format, last)
			if err != nil {
				return nil, nil, err
			}
			plan = append(plan, step)
			migration.Files = append(migration.Files, filepath.ToSlash(step.newRel))
		}
		slices.Sort(migration.Files)
		moved = append(moved, migration)
		maxVersion, last = newVersion, migration.Files[len(migration.Files)-1]
	}
	return moved, plan, nil
}

// planRename is the new name of one file, which sorts after last in an Atlas
// directory.
func planRename(dir string, file migrationfile.File, newVersion int64, format migrationfile.DirFormat, last string) (rename, error) {
	oldRel := filepath.FromSlash(file.Path)
	newName, err := swapVersion(filepath.Base(oldRel), file, newVersion)
	if err != nil {
		return rename{}, err
	}
	if err := validateName(newName, file.Format); err != nil {
		return rename{}, fmt.Errorf("rebased name %q is not a valid %s migration file: %w", newName, file.Format, err)
	}
	// Keep the migration in its subdirectory (if any); only the version changes.
	newRel := filepath.Join(filepath.Dir(oldRel), newName)
	if format == migrationfile.DirFormatAtlas && filepath.ToSlash(newRel) <= last {
		return rename{}, fmt.Errorf("rebased name %s must sort after %s", newRel, last)
	}
	if _, statErr := os.Stat(filepath.Join(dir, newRel)); statErr == nil {
		return rename{}, fmt.Errorf("rebased name %q already exists in %s", newRel, dir)
	}
	return rename{oldRel: oldRel, newRel: newRel}, nil
}

// undoRenames puts the files of done back under their old names.
func undoRenames(dir string, done []rename) error {
	var failures []error
	for _, step := range slices.Backward(done) {
		if err := os.Rename(filepath.Join(dir, step.newRel), filepath.Join(dir, step.oldRel)); err != nil {
			failures = append(failures, fmt.Errorf("restore %s: %w", step.oldRel, err))
		}
	}
	return errors.Join(failures...)
}

// rebaseNow reads the wall clock a rebased version is stamped from. It is a
// variable so a test can freeze the second and then state the exact version a
// rebase must choose; production never assigns it.
var rebaseNow = func() time.Time { return time.Now().UTC() }

// rebaseClock returns the version the clock alone would give a rebased
// migration in a format directory.
//
// The Atlas layout gets the UTC yyyyMMddHHmmss second, which is the shape
// `migrate new`, `migrate diff` and `migrate checkpoint` already stamp into
// those directories. Taking the Unix epoch there instead makes a migration
// moved to the end of a directory whose versions are all below the epoch a
// ten-digit `1786268355_init.sql` next to fourteen-digit neighbors -- one
// directory, two version shapes (stokaro/ptah#938).
//
// The paired ptah layout keeps the epoch. Its names render the version with
// %010d, so a fourteen-digit stamp is above [migrationversion.PtahMax] and is
// not a name that layout can carry at all.
func rebaseClock(format migrationfile.DirFormat) int64 {
	now := rebaseNow().UTC()
	if format != migrationfile.DirFormatAtlas {
		return now.Unix()
	}
	stamp, err := strconv.ParseInt(now.Format(migrationversion.StampLayout), 10, 64)
	if err != nil {
		return now.Unix()
	}
	return stamp
}

// rebaseVersion returns the version a rebased migration lands on: strictly above
// maxVersion, the newest version already in the directory, and readable back by
// the reader that will order it.
//
// The clock can land at or below the newest migration -- a directory holding a
// future-dated migration is the ordinary case -- and rebase means "after
// everything", so the fallback bumps past the newest rather than sorting below
// it the way `migrate new` deliberately does.
//
// The bump asks [migrationversion.Advance] instead of adding one. Beside a
// `29991231235959_future.sql` the raw increment wrote 29991231235960 -- sixty
// seconds past the minute, an instant time.Parse refuses under the layout the
// rest of the name uses -- and a second rebase then wrote 29991231235961 on top
// of it (stokaro/ptah#938).
func rebaseVersion(maxVersion int64, format migrationfile.DirFormat) (int64, error) {
	clock, err := migrationversion.Writable(rebaseClock(format), format)
	if err != nil {
		return 0, err
	}
	if clock > maxVersion {
		return clock, nil
	}
	return migrationversion.Advance(maxVersion, format)
}

// Rehash rewrites the integrity file for dir without otherwise changing it. It is
// the step an interactive edit runs after the migration files are saved in place.
func Rehash(dir string, format migrationfile.DirFormat) (*Result, error) {
	format, err := resolveFormat(dir, format)
	if err != nil {
		return nil, err
	}
	return rehash(dir, format, nil)
}

// ComputeRehash returns the name and the content of the integrity file [Rehash]
// would write, or the error it would refuse the directory with, and writes
// nothing. It reads fsys, so a caller can ask about files that are not on disk
// yet, such as those of a planned change. An error names the directory dir.
func ComputeRehash(fsys fs.FS, dir string, format migrationfile.DirFormat) (name string, contents []byte, err error) {
	format, err = resolveFormatIn(fsys, dir, format)
	if err != nil {
		return "", nil, err
	}
	sum, err := migratesum.ComputeWithFormat(fsys, format)
	if err != nil {
		return "", nil, err
	}
	name, err = migratesum.FileNameForFormat(format)
	if err != nil {
		return "", nil, err
	}
	return name, sum.Bytes(), nil
}

// resolveFormat turns an "auto" (or empty) format into the concrete ptah/atlas
// format for dir, so the rewritten integrity file and its reported name match. It
// follows the same signals the rest of the integrity subsystem uses: an existing
// sum file wins (and both present is an ambiguity the operator must resolve, as
// verification requires), otherwise the format is detected from the migration
// files' content — keeping rm/edit/rebase consistent with hash and validate.
func resolveFormat(dir string, format migrationfile.DirFormat) (migrationfile.DirFormat, error) {
	return resolveFormatIn(os.DirFS(dir), dir, format)
}

// resolveFormatIn is [resolveFormat] over the file system fsys, which an error
// names dir.
func resolveFormatIn(fsys fs.FS, dir string, format migrationfile.DirFormat) (migrationfile.DirFormat, error) {
	normalized, err := migrationfile.ParseDirFormat(string(format))
	if err != nil {
		return "", err
	}
	if normalized != migrationfile.DirFormatAuto {
		return normalized, nil
	}
	hasPtah := fileExists(fsys, migratesum.FileName)
	hasAtlas := fileExists(fsys, migratesum.AtlasFileName)
	switch {
	case hasPtah && hasAtlas:
		return "", fmt.Errorf("both %s and %s exist in %s; choose --dir-format ptah or --dir-format atlas", migratesum.FileName, migratesum.AtlasFileName, dir)
	case hasAtlas:
		return migrationfile.DirFormatAtlas, nil
	case hasPtah:
		return migrationfile.DirFormatPtah, nil
	}
	// No sum file yet: detect from the files themselves, as discovery does.
	files, err := migrationfile.Reading{Format: migrationfile.DirFormatAuto, AnyMigrationFormat: true}.Discover(fsys)
	if err != nil {
		return "", err
	}
	for _, f := range files {
		if f.Format == migrationfile.DirFormatAtlas {
			return migrationfile.DirFormatAtlas, nil
		}
	}
	return migrationfile.DirFormatPtah, nil
}

func fileExists(fsys fs.FS, name string) bool {
	_, err := fs.Stat(fsys, name)
	return err == nil
}

// LocatePair returns the up and down file paths (under dir) for version. Either
// path is empty when that direction is absent. It errors if the version has no
// files. It is used by the edit command to find the pair to open or overwrite.
func LocatePair(dir, version string, format migrationfile.DirFormat) (upPath, downPath string, err error) {
	format, err = resolveFormat(dir, format)
	if err != nil {
		return "", "", err
	}
	matched, _, err := versionedFiles(dir, version, format)
	if err != nil {
		return "", "", err
	}
	if len(matched) == 0 {
		return "", "", fmt.Errorf("migration version %s not found in %s", version, dir)
	}
	for _, f := range matched {
		p := filepath.Join(dir, filepath.FromSlash(f.Path))
		if f.Direction == "down" {
			downPath = p
		} else {
			upPath = p
		}
	}
	return upPath, downPath, nil
}

// EnsureNotApplied returns an error when version is present in applied, so a
// maintenance operation never rewrites already-applied history. The caller skips
// this check when the operator passes --force.
func EnsureNotApplied(applied []string, version string) error {
	if slices.Contains(applied, version) {
		return fmt.Errorf("migration version %s is already applied; refusing to modify applied history (use --force to override)", version)
	}
	return nil
}

// versionedFiles returns the versioned files matching version and all versioned
// files in dir. Repeatable (non-versioned) migrations are ignored.
func versionedFiles(dir, version string, format migrationfile.DirFormat) (matched, all []migrationfile.File, err error) {
	if info, statErr := os.Stat(dir); statErr != nil || !info.IsDir() {
		return nil, nil, fmt.Errorf("migrations directory %s is not accessible", dir)
	}
	// A maintenance command renames, rewrites and removes files and runs
	// none, so it handles a file of any native migration format as the
	// engine that runs it reads it.
	files, err := migrationfile.Reading{Format: format, AnyMigrationFormat: true}.Discover(os.DirFS(dir))
	if err != nil {
		return nil, nil, err
	}
	version, err = ResolveVersion(files, version)
	if err != nil {
		return nil, nil, err
	}
	for _, f := range files {
		if f.Repeatable {
			continue
		}
		all = append(all, f)
		if f.RevisionVersion() == version {
			matched = append(matched, f)
		}
	}
	return matched, all, nil
}

func rehash(dir string, format migrationfile.DirFormat, touched []string) (*Result, error) {
	if _, err := migratesum.WriteWithFormat(dir, format); err != nil {
		return nil, fmt.Errorf("write integrity file: %w", err)
	}
	sumName, err := migratesum.FileNameForFormat(format)
	if err != nil {
		return nil, err
	}
	return &Result{Files: touched, SumFile: sumName}, nil
}

// swapVersion replaces the leading numeric run of a migration file name with
// newVersion, preserving the original digit width so the file keeps its format's
// version layout (Ptah's fixed 10 digits, or an Atlas timestamp's width).
func swapVersion(base string, file migrationfile.File, newVersion int64) (string, error) {
	if file.Format == migrationfile.DirFormatAtlas {
		return strconv.FormatInt(newVersion, 10) + base[len(file.RevisionVersion()):], nil
	}
	i := 0
	for i < len(base) && base[i] >= '0' && base[i] <= '9' {
		i++
	}
	if i == 0 {
		return "", fmt.Errorf("migration file %q has no leading version number", base)
	}
	return fmt.Sprintf("%0*d%s", i, newVersion, base[i:]), nil
}

// validateName confirms a generated file name round-trips through the reader for
// the file's own format, so an out-of-range version (for example one too wide for
// Ptah's exactly-10-digit format) is rejected before any file is renamed.
func validateName(name string, format migrationfile.DirFormat) error {
	if format == migrationfile.DirFormatAtlas {
		_, err := migrationfile.ParseAtlasFileName(name)
		return err
	}
	if _, err := migrationfile.ParseFileName(name); err != nil {
		if _, nativeErr := migrationfile.ParseNativeFileName(name); nativeErr == nil {
			return nil
		}
		return err
	}
	return nil
}

// ResolveVersion prefers the file's exact version. A numeric shorthand can
// stand for a padded number only if every matching file spells it the same way.
// In particular, a repair must be able to remove 01 without also removing 1.
func ResolveVersion(files []migrationfile.File, value string) (string, error) {
	var atlas bool
	for _, file := range files {
		if !file.Repeatable && file.RevisionVersion() == value {
			return value, nil
		}
		atlas = atlas || file.Format == migrationfile.DirFormatAtlas
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil || number <= 0 {
		if atlas && value != "" {
			return value, nil
		}
		return "", fmt.Errorf("invalid --version %q: must be a positive integer", value)
	}
	var match string
	for _, file := range files {
		if file.Repeatable || file.Version != number {
			continue
		}
		spelling := file.RevisionVersion()
		if match != "" && match != spelling {
			return "", fmt.Errorf("ambiguous migration version %q, specify %q or %q exactly", value, match, spelling)
		}
		match = spelling
	}
	if match == "" {
		return value, nil
	}
	return match, nil
}

// A checkpoint can never move forward because its snapshot cannot contain
// later changes. A merge can place a pending migration below a checkpoint that
// lacks it, so let that migration cross the snapshot with a warning.
func checkRebaseCheckpoints(dir string, files []migrationfile.File, version string, data migrationfile.AtlasTemplateData) (string, error) {
	var crossed string
	seen := false
	for _, file := range files {
		selected := file.RevisionVersion() == version
		seen = seen || selected
		if !seen || file.Direction == "down" {
			continue
		}
		checkpoint := file.IsCheckpoint
		if file.Format == migrationfile.DirFormatAtlas {
			sql, _, err := migrationfile.RenderAtlasTemplateSQL(os.DirFS(dir), file.Path, data)
			if err != nil {
				return "", err
			}
			checkpoint, err = migrator.AtlasCheckpointFromSQL(file.Path, sql)
			if err != nil {
				return "", err
			}
		}
		if !checkpoint {
			continue
		}
		if selected {
			return "", fmt.Errorf("cannot rebase checkpoint %s, remove it and create a new checkpoint after the later migrations", file.Path)
		}
		crossed = file.Path
	}
	return crossed, nil
}

// AppendFormat follows the directory layout, including an empty directory
// governed by a checksum file. New directories default to paired Ptah files.
func AppendFormat(dir string, requested migrationfile.DirFormat) (migrationfile.DirFormat, error) {
	// Explicit Atlas writers use Atlas discovery and its checksum gate.
	// In particular an uppercase .SQL file is not an Atlas migration.
	if requested == migrationfile.DirFormatAtlas {
		return requested, nil
	}
	actual, err := resolveFormat(dir, migrationfile.DirFormatAuto)
	if errors.Is(err, os.ErrNotExist) {
		if requested == migrationfile.DirFormatAuto {
			return migrationfile.DirFormatPtah, nil
		}
		return requested, nil
	}
	if err != nil {
		return "", err
	}
	if requested == migrationfile.DirFormatAuto || requested == actual {
		return actual, nil
	}
	return "", fmt.Errorf("cannot write Ptah migration files into an Atlas directory")
}
