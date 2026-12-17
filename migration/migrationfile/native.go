package migrationfile

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"ptah.run/internal/migrationname"
)

// nativeShapeRe is the shape of a versioned migration file of any format:
// NNNNNNNNNN_description.(up|down).<extension>. The description is greedy, so
// the direction is the last ".up." or ".down." of the name; no extension a
// provider may declare holds a direction segment.
var nativeShapeRe = regexp.MustCompile(`^(\d{10})_(.*)\.(down|up)\.([^/]+)$`)

// Reading is how a migration directory is read: its directory format, and
// the native migration formats it reads beside SQL. A native migration format
// is one an engine without SQL declares through its provider, named by the
// extension a file carries after its direction, such as "docfix.json" in
// 0000000001_init.up.docfix.json.
//
// The zero value reads a directory as [DirFormatAuto] and accepts no native
// format: a file with the shape of a versioned migration and an extension
// other than .sql refuses the directory, naming the file, rather than being
// left out of what runs. A directory read in the Atlas format, or one atlas.sum
// governs, holds SQL files only and refuses any such file whatever the
// reading accepts.
//
// A name whose extension ends in a .yaml, .yml or .hcl segment, in any letter
// case, is never a migration: migration tests are kept beside migrations in
// those files, and no provider may declare such a format.
type Reading struct {
	// Format is the directory format. Empty reads as [DirFormatAuto].
	Format DirFormat
	// MigrationFormats are the native formats the selected engine declares,
	// each an extension without its leading dot.
	MigrationFormats []string
	// AnyMigrationFormat reads a file of every native format, declared or
	// not. It is for a reader that hashes, lists or numbers the files of a
	// directory without running any of them, such as ptah.sum, so such a
	// reader needs no engine. A reader that runs or interprets a file passes
	// the selected engine's formats instead.
	AnyMigrationFormat bool
}

// Discover walks fsys as [Discover] does, under the reading. A file of a
// native format the reading accepts is a Ptah file whose
// [File.MigrationFormat] names its format. Two files of one version in
// different formats, such as an up file in SQL and a down file in a native
// format, refuse the directory: one migration is written in one format.
func (r Reading) Discover(fsys fs.FS) ([]File, error) {
	discovered, err := discover(fsys, r, rReadAsAtlas)
	if err != nil {
		return nil, err
	}
	return discovered.files, nil
}

// DiscoverRepeatables returns the repeatable migrations [DiscoverRepeatables]
// returns, reading the directory's other files under the reading, so a
// directory holding native files is read the same way by both walks.
// Repeatable migrations are SQL files.
func (r Reading) DiscoverRepeatables(fsys fs.FS) ([]RepeatableFile, error) {
	discovered, err := discover(fsys, r, rReadAsAtlas)
	if err != nil {
		return nil, err
	}
	return discovered.repeatables, nil
}

// accepts reports whether the reading reads files of the native format
// extension.
func (r Reading) accepts(extension string) bool {
	return r.AnyMigrationFormat || slices.Contains(r.MigrationFormats, extension)
}

// ParseNativeFileName parses the name of a versioned migration file of a
// native format: NNNNNNNNNN_description.(up|down).<extension>, with the
// checkpoint marker before the direction when the file is a checkpoint. It
// accepts any extension other than SQL and the test documents a reading never
// takes as a migration (see [Reading]); whether an engine declares the format
// is for the caller to ask. The returned file's [File.MigrationFormat] is the
// extension and its [File.Extension] the extension with its dot.
func ParseNativeFileName(filename string) (*File, error) {
	matches := nativeShapeRe.FindStringSubmatch(filename)
	if matches == nil || !nativeExtension(matches[4]) {
		return nil, errors.New("invalid native migration file name format")
	}
	version, err := strconv.ParseInt(matches[1], 10, 64)
	if err != nil {
		return nil, err
	}
	description, isCheckpoint := strings.CutSuffix(matches[2], ".checkpoint")
	if description == "" {
		return nil, errors.New("migration name cannot be empty")
	}
	return &File{
		Version:         version,
		Name:            cases.Title(language.English).String(strings.ReplaceAll(description, "_", " ")),
		Direction:       matches[3],
		Extension:       "." + matches[4],
		MigrationFormat: matches[4],
		Format:          DirFormatPtah,
		IsCheckpoint:    isCheckpoint,
	}, nil
}

// NativeFileName returns the file name for one direction of a migration in
// the native format extension: NNNNNNNNNN_description.(up|down).<extension>,
// which [ParseNativeFileName] reads back. The version and description are
// written as [FileName] writes them.
func NativeFileName(version int64, description, direction, extension string) string {
	return fmt.Sprintf("%010d_%s.%s.%s", version, migrationname.PairedDescription(description), direction, extension)
}

// nativeExtension reports whether extension can name a native migration
// format: anything but SQL and the test documents kept beside migrations,
// judged by its last segment in any letter case.
func nativeExtension(extension string) bool {
	last := strings.ToLower(extension[strings.LastIndex(extension, ".")+1:])
	return last != "sql" && last != "yaml" && last != "yml" && last != "hcl"
}

// classifyNativeFiles reads each native candidate under the reading: a file of
// a format it accepts is a Ptah file, and every other one is returned by path.
func classifyNativeFiles(candidates []string, reading Reading) (files []File, unclaimed []string) {
	for _, p := range candidates {
		file, err := ParseNativeFileName(path.Base(p))
		if err != nil {
			continue
		}
		if !reading.accepts(file.MigrationFormat) {
			unclaimed = append(unclaimed, p)
			continue
		}
		file.Path = p
		files = append(files, *file)
	}
	return files, unclaimed
}

// refuseUnclaimedFiles refuses native candidates of a format the reading
// does not accept, naming each file and its format.
func refuseUnclaimedFiles(unclaimed []string, reading Reading) error {
	if len(unclaimed) == 0 {
		return nil
	}
	declared := "No selected engine declares a migration format"
	if len(reading.MigrationFormats) > 0 {
		declared = "The selected engine declares " + quotedList(reading.MigrationFormats)
	}
	refusal := unreadRefusal{
		reason: func(w filesWording, list string) string {
			return fmt.Sprintf("migration %s of a format that is neither SQL nor declared by the selected engine: %s. %s. "+
				"Ptah reads a migration directory whole, so it refuses the directory rather than leave %s unapplied",
				w.files, list, declared, w.these)
		},
		remedy: func(w filesWording) string {
			return fmt.Sprintf("select the engine that declares the format, or move %s out of the directory", w.them)
		},
	}
	return refusal.refuse(unclaimed, describeFormats(unclaimed))
}

// RefuseAtlasNativeFiles returns the refusal [Discover] returns for fsys read
// in the Atlas format when it holds a file with the shape of a migration in a
// native format, such as 0000000001_init.up.docfix.json, and nil when it holds
// none. It is for a reader of an Atlas-format directory that does not discover
// its files, such as the computation of atlas.sum, which hashes the .sql files
// alone: without it such a reader covers a directory whose native files no
// run reads.
func RefuseAtlasNativeFiles(fsys fs.FS) error {
	walk, err := walkSQLFiles(fsys)
	if err != nil {
		return err
	}
	return refuseAtlasNativeFiles(walk.nativeCandidates)
}

// nativeFiles reads the native candidates of the walked directory read in
// format. A native file is never read in a directory Atlas governs, whatever
// the reading accepts, and one of a format the reading does not accept is
// refused rather than left out.
func (w directoryWalk) nativeFiles(format DirFormat, read Reading) ([]File, error) {
	if w.atlasGoverned(format) {
		return nil, refuseAtlasNativeFiles(w.nativeCandidates)
	}
	files, unclaimed := classifyNativeFiles(w.nativeCandidates, read)
	if err := refuseUnclaimedFiles(unclaimed, read); err != nil {
		return nil, err
	}
	return files, nil
}

// refuseAtlasNativeFiles refuses native candidates in a directory read in the
// Atlas format or governed by atlas.sum: Atlas runs SQL files only, and
// atlas.sum covers nothing else.
func refuseAtlasNativeFiles(candidates []string) error {
	if len(candidates) == 0 {
		return nil
	}
	return atlasNativeRefusal.refuse(candidates, describeFormats(candidates))
}

// atlasNativeRefusal refuses migration files of a native format in an
// Atlas-format directory.
var atlasNativeRefusal = unreadRefusal{
	reason: func(w filesWording, list string) string {
		return fmt.Sprintf("migration %s of a format that is not SQL in an Atlas-format directory: %s. An Atlas-format "+
			"directory holds SQL migrations only and atlas.sum covers nothing else, so Ptah refuses the directory "+
			"rather than leave %s unapplied", w.files, list, w.these)
	},
	remedy: func(w filesWording) string {
		return fmt.Sprintf("keep native migrations in a Ptah-format directory, which ptah.sum covers, or move %s out of the directory", w.them)
	},
}

// describeFormats names each native candidate with its format.
func describeFormats(candidates []string) string {
	described := make([]string, 0, len(candidates))
	for _, p := range candidates {
		format := ""
		if matches := nativeShapeRe.FindStringSubmatch(path.Base(p)); matches != nil {
			format = matches[4]
		}
		described = append(described, fmt.Sprintf("%s (format %q)", p, format))
	}
	return strings.Join(described, ", ")
}

// quotedList quotes each value and joins them with commas.
func quotedList(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, strconv.Quote(value))
	}
	return strings.Join(quoted, ", ")
}

// isNativeCandidate reports whether p, a file that is not a SQL file, has the
// shape of a versioned migration of some native format.
func isNativeCandidate(p string) bool {
	_, err := ParseNativeFileName(path.Base(p))
	return err == nil
}

// MixedFormatError is the refusal of a directory holding files of one version
// in more than one format, such as 0000000002_a.up.sql beside
// 0000000002_a.down.docfix.json. A migration's up and down files are written
// in one format, which decides how each is split and run.
type MixedFormatError struct {
	// Version is the version the files carry.
	Version int64
	// Files are the files of the version, as paths relative to the
	// directory, in the order the walk met them.
	Files []string
}

// Error names the version and its files.
func (e *MixedFormatError) Error() string {
	return fmt.Sprintf("migration version %d is written in more than one format: %s; write the up and down files of a migration in one format",
		e.Version, strings.Join(e.Files, " and "))
}

// refuseMixedFormats refuses the first version of a Ptah-format selection
// whose files are written in more than one format.
func refuseMixedFormats(files []File) error {
	formats := make(map[int64]string, len(files))
	paths := make(map[int64][]string, len(files))
	var mixed []int64
	for _, file := range files {
		if file.Format != DirFormatPtah {
			continue
		}
		format, seen := formats[file.Version]
		if seen && format != file.MigrationFormat && !slices.Contains(mixed, file.Version) {
			mixed = append(mixed, file.Version)
		}
		formats[file.Version] = file.MigrationFormat
		paths[file.Version] = append(paths[file.Version], file.Path)
	}
	if len(mixed) == 0 {
		return nil
	}
	return &MixedFormatError{Version: mixed[0], Files: paths[mixed[0]]}
}
