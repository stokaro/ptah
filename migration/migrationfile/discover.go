package migrationfile

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	"ptah.run/internal/projectedvolume"
)

// Discover lists files in execution order. Ptah files sort by increasing
// version, with a deterministic order within a version. Atlas files sort
// by file name, so 10_b.sql precedes 9_a.sql. See [File.OrderKey] for the
// position. An Atlas version that is not numeric gives [File.Version] zero.
// The empty format selects [DirFormatAuto], which prefers Ptah files.
//
// A directory is read whole. A SQL file at its top level that the selection
// leaves out, such as notes.sql beside a Ptah history or v2_b.sql beside
// 1_a.sql in auto mode, refuses the directory with an [UnreadFilesError]
// naming it, rather than a selection a run would apply without it. A file
// below the top level is a file of another directory, such as a template a
// migration includes, and is left alone when the format does not read it.
//
// A directory with no .sql files at all returns an empty result and no error.
// A directory whose candidate .sql files match no name grammar the format
// accepts is an error rather than an empty result, so a misnamed history is
// refused rather than silently run as nothing. That refusal covers only files
// that could have run: an Atlas-governed directory holding nothing outside
// atlas.sum coverage (next paragraph) returns an empty result and no error.
//
// When atlas.sum governs the directory the candidate set is narrowed to exactly
// the files that sum covers; see [atlasSumGovernsSelection] for why that is a
// correctness rule rather than a compatibility preference.
//
// A directory read in the Ptah format that holds two files for one direction
// of one version, such as 0000000002_a.up.sql beside 0000000002_b.up.sql, is
// refused with a [DuplicateFileError] naming both, rather than a selection a
// run would apply one of them from.
//
// In a directory read in the Ptah format, a file named R__<identity>.sql is a
// repeatable migration, which [DiscoverRepeatables] returns and this function
// leaves out.
//
// Discover reads no native migration format: a file with the shape of a
// versioned migration and an extension other than .sql refuses the directory.
// [Reading.Discover] reads the formats an engine declares.
func Discover(fsys fs.FS, format DirFormat) ([]File, error) {
	return Reading{Format: format}.Discover(fsys)
}

// rReading is what a walk makes of a file named R__<identity>.sql in a
// directory read in the Atlas format.
type rReading uint8

const (
	// rReadAsAtlas reads it as the Atlas format does: the one-time version R.
	rReadAsAtlas rReading = iota
	// rReadAsRepeatable reads it as a repeatable migration, and never as a
	// version.
	rReadAsRepeatable
)

// UnreadFilesError is the refusal [Discover] returns for a directory whose
// reading leaves out a SQL file at its top level, rather than a selection
// without it. A migration directory is read whole: a file left out is a
// migration its author wrote and a run would never apply, while the command
// reported the directory applied.
type UnreadFilesError struct {
	// Files are the files the reading leaves out, as paths relative to the
	// directory, in the order the walk met them.
	Files []string
	// Remedy says what to do with one of the files for the directory to be
	// read, worded for one file, such as reading the directory in another
	// format or moving the file out of it. The error's message carries it
	// worded for every file it names.
	Remedy  string
	message string
}

// Error names the files the reading leaves out and how to make the directory
// readable.
func (e *UnreadFilesError) Error() string {
	return e.message
}

// unreadRefusal is one reading's refusal of the files it leaves out: why the
// directory is refused, and what to do about it, each worded for the files a
// refusal names.
type unreadRefusal struct {
	reason func(w filesWording, list string) string
	remedy func(w filesWording) string
}

// refuse returns the refusal of files, which list names in the message.
func (r unreadRefusal) refuse(files []string, list string) *UnreadFilesError {
	w := wordingFor(len(files))
	return &UnreadFilesError{Files: files, Remedy: r.remedy(wordingFor(1)), message: r.reason(w, list) + "; " + r.remedy(w)}
}

// filesWording is how a refusal refers to the files it names, so that one file
// reads as one.
type filesWording struct {
	// files is "file" or "files".
	files string
	// these is "this file" or "these files".
	these string
	// them is "it" or "them".
	them string
	// each is "it" or "each".
	each string
	// theFiles is "the file" or "the files".
	theFiles string
}

// wordingFor returns the wording for n files.
func wordingFor(n int) filesWording {
	if n == 1 {
		return filesWording{files: "file", these: "this file", them: "it", each: "it", theFiles: "the file"}
	}
	return filesWording{files: "files", these: "these files", them: "them", each: "each", theFiles: "the files"}
}

// discovered is what one walk of a migration directory found: the versioned
// files of the format it resolved to, and the repeatable migrations, which a
// directory read in the Ptah format has, and a directory read in the Atlas
// format has when [DiscoverAtlasRepeatables] asks for them.
type discovered struct {
	files       []File
	repeatables []RepeatableFile
}

// classifySQLFiles reads each SQL file name as a Ptah versioned file and, when
// parseAtlas is not nil, as an Atlas file through it.
func classifySQLFiles(sqlFiles []string, parseAtlas func(string) (*File, error)) (ptahFiles, atlasFiles []File, invalidVersion error) {
	for _, p := range sqlFiles {
		base := path.Base(p)
		if migrationFile, err := ParseFileName(base); err == nil {
			migrationFile.Path = p
			ptahFiles = append(ptahFiles, *migrationFile)
		} else if errors.Is(err, errZeroVersion) && invalidVersion == nil {
			// Preserve the filename even if other files form a valid history.
			invalidVersion = err
		}
		if parseAtlas == nil {
			continue
		}
		// Atlas reads the top level of a directory alone, so a nested file
		// whose name carries no number, such as a template under shared/, is
		// no migration there.
		if migrationFile, err := parseAtlas(base); err == nil && (migrationFile.Version > 0 || migrationFile.Repeatable || base == p) {
			migrationFile.Path = p
			atlasFiles = append(atlasFiles, *migrationFile)
		}
	}
	return ptahFiles, atlasFiles, invalidVersion
}

// discover is the walk behind [Discover], [DiscoverRepeatables] and
// [DiscoverAtlasRepeatables]. One walk answers both, so the versioned files and
// the repeatable files of a directory are always read under the same format and
// the same atlas.sum narrowing. reading says what a file that claims the
// repeatable prefix is under the Atlas format.
func discover(fsys fs.FS, read Reading, reading rReading) (discovered, error) {
	atlasRepeatables := reading == rReadAsRepeatable
	format, err := normalizeDirFormat(read.Format)
	if err != nil {
		return discovered{}, err
	}

	walk, err := walkSQLFiles(fsys)
	if err != nil {
		return discovered{}, err
	}
	sqlFiles, hasAtlasSum := walk.sqlFiles, walk.hasAtlasSum

	if atlasSumGovernsSelection(format, hasAtlasSum) {
		sqlFiles = retainAtlasSumCovered(sqlFiles)
	}
	atlasGoverned := walk.atlasGoverned(format)
	nativeFiles, err := walk.nativeFiles(format, read)
	if err != nil {
		return discovered{}, err
	}

	parseAtlas := atlasNameReading(format, hasAtlasSum)
	versioned := sqlFiles
	if atlasRepeatables {
		versioned = withoutRepeatableClaims(sqlFiles)
	}
	ptahFiles, atlasFiles, err := classifySQLFiles(versioned, parseAtlas)
	if err != nil && format != DirFormatAtlas {
		return discovered{}, err
	}
	ptahFiles = append(ptahFiles, nativeFiles...)
	files := selectFiles(format, ptahFiles, atlasFiles)
	var repeatables []RepeatableFile
	if atlasRepeatables || readsRepeatables(format, ptahFiles) {
		repeatables, err = collectRepeatables(sqlFiles)
		if err != nil {
			return discovered{}, err
		}
	}
	if len(files) == 0 && len(repeatables) == 0 && len(sqlFiles) > 0 {
		return discovered{}, fmt.Errorf("no migration files matched format %q; unrecognized SQL files: %s", format, strings.Join(sqlFiles, ", "))
	}
	// Whenever Atlas governs the directory, whichever files the reading
	// selected: the community binary runs every top-level file atlas.sum
	// covers, so a file this reading leaves out is one it would never run.
	// The Ptah format, asked for by name, is never governed by atlas.sum.
	if atlasGoverned {
		if err := refuseUnreadAtlasFiles(versioned, atlasFiles); err != nil {
			return discovered{}, err
		}
		if err := refuseOmittedAtlasFiles(sqlFiles, files, repeatables); err != nil {
			return discovered{}, err
		}
	} else if err := refuseUnreadFiles(sqlFiles, files, repeatables); err != nil {
		return discovered{}, err
	}
	if err := refuseDuplicatePtahFiles(files); err != nil {
		return discovered{}, err
	}
	if err := refuseMixedFormats(files); err != nil {
		return discovered{}, err
	}
	sortDiscovered(files)
	assignOrderKeys(files)
	return discovered{files: files, repeatables: repeatables}, nil
}

// directoryWalk is what one walk of a migration directory found.
type directoryWalk struct {
	// sqlFiles are the SQL files under the directory.
	sqlFiles []string
	// nativeCandidates are the other files that may name a migration
	// ([IsMigrationCandidate]), for the reading to read or refuse.
	nativeCandidates []string
	// hasAtlasSum reports whether the directory holds atlas.sum at its top
	// level.
	hasAtlasSum bool
}

// atlasGoverned reports whether Atlas governs the walked directory read in
// format: the format asked for by name, or atlas.sum beside a reading that
// does not name the Ptah format.
func (w directoryWalk) atlasGoverned(format DirFormat) bool {
	return format == DirFormatAtlas || atlasSumGovernsSelection(format, w.hasAtlasSum)
}

// atlasNameReading is the Atlas reading of a file name: none under the Ptah
// format, strict under the Atlas format or beside a top-level atlas.sum, and
// the auto-detection reading otherwise.
func atlasNameReading(format DirFormat, hasAtlasSum bool) func(string) (*File, error) {
	switch {
	case format == DirFormatPtah:
		return nil
	case format == DirFormatAtlas || hasAtlasSum:
		return ParseAtlasFileName
	default:
		return ParseAtlasFileNameForAutoDetection
	}
}

// walkSQLFiles walks fsys for the files a migration directory reads.
func walkSQLFiles(fsys fs.FS) (directoryWalk, error) {
	visible, err := projectedvolume.Visible(fsys)
	if err != nil {
		return directoryWalk{}, fmt.Errorf("failed to scan migrations directory: %w", err)
	}
	var walk directoryWalk
	err = fs.WalkDir(visible, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}

		// Top-level only, and deliberately so. The predicate that decides
		// which integrity file governs a directory -- migratesum's hasFile --
		// looks at the root, so accepting a nested sub/atlas.sum here would
		// make the two disagree.
		//
		// Measured when they did: a directory holding a top-level ptah pair, a
		// nested pair and sub/atlas.sum applied version 1 only, exit 0, with
		// the success banner and no warning. The author's second migration
		// silently never ran -- the same silent-drop shape this change exists
		// to remove, pointed the other way.
		if p == "atlas.sum" {
			walk.hasAtlasSum = true
			return nil
		}
		if path.Base(p) == "atlas.sum" {
			return nil
		}
		if !strings.EqualFold(path.Ext(p), ".sql") {
			if IsMigrationCandidate(p) {
				walk.nativeCandidates = append(walk.nativeCandidates, p)
			}
			return nil
		}
		walk.sqlFiles = append(walk.sqlFiles, p)
		return nil
	})
	if err != nil {
		return directoryWalk{}, fmt.Errorf("failed to scan migrations directory: %w", err)
	}
	return walk, nil
}

// isAtlasSelection reports whether a walk selected Atlas files. Every file of
// one selection carries the same format.
func isAtlasSelection(files []File) bool {
	return len(files) > 0 && files[0].Format == DirFormatAtlas
}

// sortDiscovered orders the files of one selection: Ptah files by version,
// Atlas files by name, as Atlas orders a directory. So 10_b.sql comes before
// 9_a.sql, and v1_x.sql after 2_b.sql.
func sortDiscovered(files []File) {
	byName := isAtlasSelection(files)
	sort.Slice(files, func(i, j int) bool {
		if files[i].Version != files[j].Version && !byName {
			return files[i].Version < files[j].Version
		}
		return files[i].Path < files[j].Path
	})
}

// refuseUnreadAtlasFiles refuses an Atlas-format directory holding a SQL file
// at its top level that the Atlas name reading did not accept, such as _x.sql
// or R__.sql.
//
// Atlas runs every SQL file at the top level, under the text before the first
// underscore of its name, so _x.sql is version "" there, which no command line
// can name. Without this refusal the file is left out of the selection, and a
// directory holding 1_a.sql and _x.sql applies 1_a.sql alone, reports itself
// applied, and never runs _x.sql.
func refuseUnreadAtlasFiles(sqlFiles []string, atlasFiles []File) error {
	read := make(map[string]struct{}, len(atlasFiles))
	for _, file := range atlasFiles {
		read[file.Path] = struct{}{}
	}
	var unread, described []string
	for _, p := range sqlFiles {
		if _, ok := read[p]; ok || path.Base(p) != p {
			continue
		}
		version, _, _ := strings.Cut(strings.TrimSuffix(path.Base(p), ".sql"), "_")
		if _, err := ParseAtlasFileName(p); err != nil && strings.HasPrefix(version, ".") {
			return err
		}
		unread = append(unread, p)
		described = append(described, fmt.Sprintf("%s (version %q)", p, version))
	}
	if len(unread) == 0 {
		return nil
	}
	return unreadAtlasRefusal.refuse(unread, strings.Join(described, ", "))
}

// unreadAtlasRefusal refuses Atlas file names Ptah cannot run.
var unreadAtlasRefusal = unreadRefusal{
	reason: func(w filesWording, list string) string {
		return fmt.Sprintf("Atlas migration %s Ptah cannot run: %s. Atlas runs every SQL file at the top level of the "+
			"directory, under the text before the first underscore of its name, so Ptah refuses the "+
			"directory rather than leave %s unapplied", w.files, list, w.these)
	},
	remedy: func(w filesWording) string {
		return fmt.Sprintf("give %s a version before the first underscore of its name, or move %s out of the directory", w.each, w.them)
	},
}

// refuseOmittedAtlasFiles refuses a directory Atlas governs whose selection
// leaves out a top-level SQL file, such as v1_x.sql beside a Ptah pair in a
// directory hashed into atlas.sum. Auto mode reads the pair as Ptah files and
// v1_x.sql as no migration, while Atlas runs all three, so without this
// refusal the pair applies and the directory reports itself applied.
func refuseOmittedAtlasFiles(sqlFiles []string, files []File, repeatables []RepeatableFile) error {
	omitted := omittedTopLevelFiles(sqlFiles, files, repeatables)
	if len(omitted) == 0 {
		return nil
	}
	return omittedAtlasRefusal.refuse(omitted, strings.Join(omitted, ", "))
}

// omittedAtlasRefusal refuses the files a directory atlas.sum governs holds and
// the selected format does not read.
var omittedAtlasRefusal = unreadRefusal{
	reason: func(w filesWording, list string) string {
		return fmt.Sprintf("migration %s the selected format does not read: %s. atlas.sum covers %s and Atlas runs every "+
			"SQL file at the top level of the directory, so Ptah refuses the directory rather than leave %s unapplied",
			w.files, list, w.them, w.these)
	},
	remedy: func(w filesWording) string {
		return fmt.Sprintf("read the directory with --dir-format atlas, or remove %s from the directory", w.theFiles)
	},
}

// refuseUnreadFiles refuses a directory read in the Ptah format, or in auto
// mode with no atlas.sum, whose selection leaves out a SQL file at its top
// level, such as notes.sql beside a Ptah pair or v2_b.sql beside 1_a.sql. A
// migration directory is read whole: a file left out is a migration its
// author wrote and the run never applies, while the command reports the
// directory applied. The refusal names the grammar that selected the files. A
// nested file is a file of another directory, such as a template a migration
// includes, and is left alone.
func refuseUnreadFiles(sqlFiles []string, files []File, repeatables []RepeatableFile) error {
	omitted := omittedTopLevelFiles(sqlFiles, files, repeatables)
	if len(omitted) == 0 {
		return nil
	}
	if !isAtlasSelection(files) {
		return unreadPtahRefusal.refuse(omitted, strings.Join(omitted, ", "))
	}
	return unreadDetectionRefusal.refuse(omitted, strings.Join(omitted, ", "))
}

// unreadPtahRefusal refuses the files a directory read in the Ptah format
// leaves out. Its names are case-sensitive, so 0000000002_b.UP.sql is one of
// them.
var unreadPtahRefusal = unreadRefusal{
	reason: func(w filesWording, list string) string {
		return fmt.Sprintf("migration %s the Ptah format does not read: %s. Ptah reads a migration directory whole, "+
			"so it refuses the directory rather than leave %s unapplied", w.files, list, w.these)
	},
	remedy: func(w filesWording) string {
		return fmt.Sprintf("name %s NNNNNNNNNN_<name>.up.sql, NNNNNNNNNN_<name>.down.sql or R__<name>.sql, "+
			"with .up, .down and .sql in lower case, or move %s out of the directory", w.each, w.them)
	},
}

// unreadDetectionRefusal refuses the files format detection leaves out of a
// directory it reads as Atlas migrations.
var unreadDetectionRefusal = unreadRefusal{
	reason: func(w filesWording, list string) string {
		return fmt.Sprintf("migration %s format detection does not read: %s. The directory reads as Atlas migrations, "+
			"and Atlas runs every SQL file at the top level of the directory, so Ptah refuses the directory rather "+
			"than leave %s unapplied", w.files, list, w.these)
	},
	remedy: func(w filesWording) string {
		return fmt.Sprintf("read the directory with --dir-format atlas, or move %s out of the directory", w.theFiles)
	},
}

// omittedTopLevelFiles returns the SQL files at the top level of a directory
// that neither the selected files nor the repeatable migrations hold, in
// walk order.
func omittedTopLevelFiles(sqlFiles []string, files []File, repeatables []RepeatableFile) []string {
	selected := make(map[string]struct{}, len(files)+len(repeatables))
	for _, file := range files {
		selected[file.Path] = struct{}{}
	}
	for _, repeatable := range repeatables {
		selected[repeatable.Path] = struct{}{}
	}
	var omitted []string
	for _, p := range sqlFiles {
		if _, ok := selected[p]; !ok && path.Base(p) == p {
			omitted = append(omitted, p)
		}
	}
	return omitted
}

// readsRepeatables reports whether a walk resolved to the Ptah format, the
// only one whose directories hold repeatable migrations: it was asked for by
// name, or auto mode found Ptah versioned files and selected them, as
// [selectFiles] does.
func readsRepeatables(format DirFormat, ptahFiles []File) bool {
	switch format {
	case DirFormatPtah:
		return true
	case DirFormatAuto:
		return len(ptahFiles) > 0
	default:
		return false
	}
}

// atlasSumGovernsSelection reports whether the directory's integrity file is
// atlas.sum, which is also the condition migratesum.ComputeWithFormat uses to
// pick the Atlas hasher. The two must agree: whichever file the sum is written
// into decides which files it covers, and therefore which files may run.
//
// The ptah format is excluded outright rather than by absence of an atlas.sum,
// mirroring that same dispatch — a ptah.sum is computed over
// [Discover] itself, so its coverage follows the selection instead
// of constraining it.
func atlasSumGovernsSelection(format DirFormat, hasAtlasSum bool) bool {
	if format == DirFormatPtah {
		return false
	}
	return format == DirFormatAtlas || hasAtlasSum
}

// retainAtlasSumCovered keeps only the paths atlas.sum can cover: top-level
// files whose name ends in exactly ".sql".
//
// This is what stops Ptah executing SQL no checksum protects (stokaro/ptah#976).
// An Atlas-format sum is built from a shallow, case-sensitive `*.sql` glob
// (migratesum.computeAtlas, atlasmigrateimport.SumFileNames), so a migration in
// a subdirectory or spelled `.SQL` is structurally outside it. Discovering such
// a file anyway made the executed set a strict superset of the covered set: the
// file ran, `migrate validate` still reported the directory clean, and editing
// it afterwards changed what ran without changing any hash. Narrowing the
// candidates here converges the two sets rather than bolting a refusal on top,
// the same remedy stokaro/ptah#982 applied to the imported layouts.
//
// The uppercase half is the same bug seen from the other side: `.SQL` was
// collected and then rejected by the Atlas name parser, so a directory holding
// only `1_a.SQL` was refused as "unrecognized SQL files" while `1_a.sql`
// alongside `2_c.SQL` was silently accepted. One rule replaces both outcomes
// with the one the sum implies.
//
// Narrowing the set silently would only be half the fix, so the command layer
// names the files it declined; it derives them from
// atlasmigrateimport.SumFileNames rather than from a copy of this rule, and a
// test pins the two selections equal so neither can drift into the asymmetry
// this function exists to remove.
func retainAtlasSumCovered(sqlFiles []string) []string {
	covered := make([]string, 0, len(sqlFiles))
	for _, p := range sqlFiles {
		if atlasSumCoversFile(p) {
			covered = append(covered, p)
		}
	}
	return covered
}

// atlasSumCoversFile reports whether name, a slash-separated path relative to
// the migration directory root, belongs to the file set an Atlas-format
// atlas.sum covers: top level only, spelled exactly ".sql".
func atlasSumCoversFile(name string) bool {
	return !strings.Contains(name, "/") && strings.HasSuffix(name, ".sql")
}

func normalizeDirFormat(format DirFormat) (DirFormat, error) {
	if format == "" {
		return DirFormatAuto, nil
	}
	return ParseDirFormat(string(format))
}

func selectFiles(format DirFormat, ptahFiles, atlasFiles []File) []File {
	switch format {
	case DirFormatPtah:
		return ptahFiles
	case DirFormatAtlas:
		return atlasFiles
	default:
		if len(ptahFiles) > 0 {
			return ptahFiles
		}
		return atlasFiles
	}
}
