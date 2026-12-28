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

// candidateLeadRe is how every name that may be a migration file other than
// SQL starts: a version of digits, then an underscore.
var candidateLeadRe = regexp.MustCompile(`^\d+_`)

// directionExtensionRe finds the extension after the last direction segment
// of a name, the direction in any letter case.
var directionExtensionRe = regexp.MustCompile(`(?i)^.*\.(?:down|up)\.([^/]+)$`)

// Reading is how a migration directory is read: its directory format, and
// the native migration formats it reads beside SQL. A native migration format
// is one an engine without SQL declares through its provider, named by the
// extension a file carries after its direction, such as "docfix.json" in
// 0000000001_init.up.docfix.json.
//
// The zero value reads a directory as [DirFormatAuto] and accepts no native
// format: a file with the shape of a versioned migration and an extension
// other than .sql refuses the directory, naming the file, rather than being
// left out of what runs. So does a name that comes close to that shape and
// that no grammar reads, at the top level of the directory: a version of
// digits and an underscore, then a direction segment in any letter case or,
// with no direction, a declared format at its end, such as
// 0000000002_b.UP.docfix.json, 000000002_b.up.docfix.json or
// 0000000002_b.docfix.json. A directory read in the Atlas format, or one
// atlas.sum governs, holds SQL files only and refuses a file with the shape of
// a native migration at its top level whatever the reading accepts; Atlas
// reads the top level alone, so a nested file is left to the directory it
// belongs to.
//
// Some names are never a migration, at any depth:
//   - a name whose extension ends in a .yaml, .yml or .hcl segment, in any
//     letter case: migration tests are kept beside migrations in those files,
//     and no provider may declare such a format;
//   - a leftover copy: a name ending in "~", or one whose extension after the
//     direction extends sql or a known format by further segments, such as
//     0000000001_init.up.sql.orig, unless that exact extension is a known
//     format.
//
// A known format is one the reading declares, or the extension of a file of
// the directory with the shape of a native migration that extends no other
// known format. So a reading that knows no engine, such as one with
// AnyMigrationFormat, judges 0000000001_init.up.docfix.json.orig and
// 0000000002_b.docfix.json beside 0000000001_init.up.docfix.json as a run of
// an engine that declares docfix.json does: the first is a leftover and the
// second refuses the directory. Every reader of a directory judges its files
// by this one rule, so a hash, a validation and a run agree on which files are
// migrations. For the same reason a reading refuses every directory when it
// declares a format that extends another one it declares, such as json and
// json.gz: a reader that knows no engine would take a json.gz file beside a
// json file for a leftover copy, and the hash would leave out a file the run
// reads.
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
	return !strings.EqualFold(extension[strings.LastIndex(extension, ".")+1:], "sql") && !isTestDocument(extension)
}

// IsMigrationCandidate reports whether name, the name of a file that is not a
// SQL file, may name a migration file that [Reading.Discover] reads or
// refuses: a version of digits, an underscore, and an extension that is not a
// test document's. A reader that copies a migration directory before
// discovering it keeps every such file, so discovery decides each one under
// the reading rather than never seeing it.
func IsMigrationCandidate(name string) bool {
	base := path.Base(name)
	return candidateLeadRe.MatchString(base) && !isTestDocument(base)
}

// isTestDocument reports whether base ends in a .yaml, .yml or .hcl segment,
// in any letter case: the documents migration tests are kept in.
func isTestDocument(base string) bool {
	last := strings.ToLower(base[strings.LastIndex(base, ".")+1:])
	return last == "yaml" || last == "yml" || last == "hcl"
}

// knownFormats returns the formats the candidates are judged by (see
// [Reading]): the formats the reading declares, then the extension of each
// candidate with the shape of a native migration that is not a leftover of a
// known format, in the order the candidates come. It is the one answer every
// reader of a directory takes, whether it knows the engine or not, so that no
// two of them disagree on which files are migrations.
func knownFormats(candidates []string, reading Reading) []string {
	known := slices.Clone(reading.MigrationFormats)
	var named []string
	for _, p := range candidates {
		base := path.Base(p)
		if !IsMigrationCandidate(base) || strings.HasSuffix(base, "~") {
			continue
		}
		if file, err := ParseNativeFileName(base); err == nil && !strings.HasPrefix(strings.ToLower(file.MigrationFormat), "sql.") {
			named = append(named, file.MigrationFormat)
		}
	}
	for _, format := range named {
		if slices.Contains(known, format) || slices.ContainsFunc(slices.Concat(known, named), func(other string) bool {
			return extendsFormat(format, other)
		}) {
			continue
		}
		known = append(known, format)
	}
	return known
}

// extendsFormat reports whether extension extends format by further
// segments, in any letter case, as 0000000001_init.up.docfix.json.orig
// extends docfix.json.
func extendsFormat(extension, format string) bool {
	return strings.HasPrefix(strings.ToLower(extension), strings.ToLower(format)+".")
}

// isLeftover reports whether base is a leftover copy of a migration file, such
// as an editor's backup or a merge tool's original, which no reading takes as
// a migration: a name ending in "~", or one whose extension after its last
// direction extends sql or a known format by further segments, unless that
// exact extension is a known format.
func isLeftover(base string, known []string) bool {
	if strings.HasSuffix(base, "~") {
		return true
	}
	matches := directionExtensionRe.FindStringSubmatch(base)
	if matches == nil || slices.Contains(known, matches[1]) {
		return false
	}
	return slices.ContainsFunc(append([]string{"sql"}, known...), func(format string) bool {
		return extendsFormat(matches[1], format)
	})
}

// isNearMiss reports whether base, which [ParseNativeFileName] does not read,
// comes close enough to a migration file's name that leaving it out would
// leave a migration its author wrote unapplied: after the version and its
// underscore, a direction segment in any letter case, or a known format at its
// end in any letter case.
func isNearMiss(base string, known []string) bool {
	lower := strings.ToLower(base)
	if strings.Contains(lower, ".up.") || strings.Contains(lower, ".down.") ||
		strings.HasSuffix(lower, ".up") || strings.HasSuffix(lower, ".down") {
		return true
	}
	return slices.ContainsFunc(known, func(format string) bool {
		return strings.HasSuffix(lower, "."+strings.ToLower(format))
	})
}

// nativeClassification is what a reading makes of a directory's migration
// candidates other than SQL files.
type nativeClassification struct {
	// files are the files of a format the reading accepts.
	files []File
	// parsed are the paths of every file [ParseNativeFileName] reads, of a
	// format the reading accepts or not.
	parsed []string
	// unclaimed are the paths of the files of a format the reading does not
	// accept.
	unclaimed []string
	// nearMisses are the top-level files that come close to a migration file's
	// name and that no grammar reads.
	nearMisses []string
}

// classifyNativeFiles reads each migration candidate under the reading. A
// test document and a leftover copy are left out; a file of a format the
// reading accepts is a Ptah file; every other one is returned by path.
func classifyNativeFiles(candidates []string, reading Reading) nativeClassification {
	var classified nativeClassification
	known := knownFormats(candidates, reading)
	for _, p := range candidates {
		base := path.Base(p)
		if !IsMigrationCandidate(base) || isLeftover(base, known) {
			continue
		}
		file, err := ParseNativeFileName(base)
		switch {
		case err != nil:
			if base == p && isNearMiss(base, known) {
				classified.nearMisses = append(classified.nearMisses, p)
			}
		case reading.accepts(file.MigrationFormat):
			file.Path = p
			classified.files = append(classified.files, *file)
			classified.parsed = append(classified.parsed, p)
		default:
			classified.unclaimed = append(classified.unclaimed, p)
			classified.parsed = append(classified.parsed, p)
		}
	}
	return classified
}

// NativeFileNames returns the files of fsys, sorted, that the reading reads as
// migrations of a native format or refuses for their names: every file of a
// native format, declared or not, and every top-level name that comes close to
// a migration file's name and that no grammar reads. In a directory Atlas
// governs it returns the native files at the top level alone, which is all
// Atlas reads. A leftover copy and a test document are never among them.
//
// It is for a reader of SQL alone, such as lint, which cannot judge these
// files and refuses the directory by their names rather than pass it. It
// returns the walk's error, and no names, for a directory it cannot read.
func (r Reading) NativeFileNames(fsys fs.FS) ([]string, error) {
	format, err := normalizeDirFormat(r.Format)
	if err != nil {
		return nil, err
	}
	walk, err := walkSQLFiles(fsys)
	if err != nil {
		return nil, err
	}
	classified := classifyNativeFiles(walk.nativeCandidates, r)
	names := classified.topLevelParsed()
	if !walk.atlasGoverned(format) {
		names = append(slices.Clone(classified.parsed), classified.nearMisses...)
	}
	slices.Sort(names)
	return names, nil
}

// topLevelParsed returns the parsed files at the top level of the directory,
// the only ones an Atlas-format directory reads.
func (c nativeClassification) topLevelParsed() []string {
	var top []string
	for _, p := range c.parsed {
		if path.Base(p) == p {
			top = append(top, p)
		}
	}
	return top
}

// refuseNearMisses refuses the top-level files that come close to the name of
// a migration file and that no grammar reads, naming each. The remedy names
// the formats the reading declares; a reading that declares none and reads no
// other format is an engine's that reads SQL alone, so the remedy names a SQL
// file.
func refuseNearMisses(nearMisses []string, reading Reading) error {
	if len(nearMisses) == 0 {
		return nil
	}
	sqlOnly := !reading.AnyMigrationFormat && len(reading.MigrationFormats) == 0
	format := "a format the engine declares"
	switch {
	case reading.AnyMigrationFormat:
	case len(reading.MigrationFormats) == 1:
		format = "the format " + quotedList(reading.MigrationFormats)
	case len(reading.MigrationFormats) > 1:
		format = "one of the formats " + quotedList(reading.MigrationFormats)
	}
	refusal := unreadRefusal{
		reason: func(w filesWording, list string) string {
			return fmt.Sprintf("migration %s no migration grammar reads: %s. Ptah reads a migration directory whole, "+
				"so it refuses the directory rather than leave %s unapplied", w.files, list, w.these)
		},
		remedy: func(w filesWording) string {
			if sqlOnly {
				return fmt.Sprintf("the engine reads SQL migrations only, so name %s NNNNNNNNNN_<name>.up.sql or "+
					"NNNNNNNNNN_<name>.down.sql, with a ten-digit version, a name, and .up and .down in lower case, or move %s "+
					"out of the directory", w.each, w.them)
			}
			return fmt.Sprintf("name %s NNNNNNNNNN_<name>.up.<format> or NNNNNNNNNN_<name>.down.<format>, with a ten-digit "+
				"version, a name, .up and .down in lower case, and %s, or move %s out of the directory", w.each, format, w.them)
		},
	}
	return refusal.refuse(nearMisses, strings.Join(nearMisses, ", "))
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
	return refuseAtlasNativeFiles(classifyNativeFiles(walk.nativeCandidates, Reading{}).topLevelParsed())
}

// nativeFiles reads the migration candidates other than SQL files of the
// walked directory read in format. A native file is never read in a directory
// Atlas governs, whatever the reading accepts; one of a format the reading
// does not accept is refused rather than left out, and so is a top-level name
// that comes close to a migration file's name.
func (w directoryWalk) nativeFiles(format DirFormat, read Reading) ([]File, error) {
	if err := refuseExtendedFormats(read.MigrationFormats); err != nil {
		return nil, err
	}
	classified := classifyNativeFiles(w.nativeCandidates, read)
	if w.atlasGoverned(format) {
		return nil, refuseAtlasNativeFiles(classified.topLevelParsed())
	}
	if err := refuseUnclaimedFiles(classified.unclaimed, read); err != nil {
		return nil, err
	}
	if err := refuseNearMisses(classified.nearMisses, read); err != nil {
		return nil, err
	}
	return classified.files, nil
}

// refuseExtendedFormats refuses formats of which one extends another, such as
// json and json.gz (see [Reading]).
func refuseExtendedFormats(formats []string) error {
	for _, format := range formats {
		for _, other := range formats {
			if extendsFormat(format, other) {
				return fmt.Errorf("the selected engine declares the migration formats %q and %q, and a reader that knows no "+
					"engine, such as ptah.sum, cannot tell a file of %q from a leftover copy of a file of %q, so Ptah reads "+
					"no migration directory for this engine", other, format, format, other)
			}
		}
	}
	return nil
}

// refuseAtlasNativeFiles refuses the top-level native files of a directory
// read in the Atlas format or governed by atlas.sum: Atlas runs the SQL files
// at the top level only, and atlas.sum covers nothing else.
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
