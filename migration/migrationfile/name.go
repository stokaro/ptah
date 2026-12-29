package migrationfile

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"ptah.run/internal/migrationname"
)

// Migration file naming pattern: NNNNNNNNNN_description.up.sql or NNNNNNNNNN_description.down.sql.
// The dot before the direction is literal: a description merely ending in
// "up"/"down" (cleanup, setup, teardown, ...) is not a migration file.
var fileNameRe = regexp.MustCompile(`^(\d{10})_(.*)\.(down|up)(\.sql)$`)

var errZeroVersion = errors.New("migration versions start at 1")

type atlasParseMode int

const (
	atlasParseExplicit atlasParseMode = iota
	atlasParseAuto
)

// File is the parsed identity of one migration file: what its name — and, for
// files found by [Discover], its path — says about it before any content is
// read.
type File struct {
	// Path is the slash-separated path of the file relative to the walked
	// filesystem root. [Discover] fills it; the name parsers, which see only
	// a file name, leave it empty.
	Path string
	// Version is the numeric version the name carries. An Atlas file whose
	// version is not a decimal number above zero, such as R__name.sql,
	// v1_name.sql or 1.x.sql, leaves it 0 and carries its identity in
	// [File.RevisionVersion].
	Version int64
	// OrderKey is the number the file runs under, which [Discover] fills: the
	// version for a Ptah file and for an Atlas file whose name spells one,
	// and above every such number for R__name.sql. Where
	// [AtlasKeyedByPosition] holds for the directory, every Atlas file runs
	// under its position in execution order instead. Comparing keys compares
	// execution order only there; elsewhere Atlas files run in file-name
	// order, so 10_b.sql runs before 9_a.sql. The name parsers leave it 0.
	OrderKey int64
	// Name is the humanized description: underscore (and, in Atlas names,
	// dot) separators become spaces and words are Title-Cased, so
	// "create_users_table" reads back as "Create Users Table". The raw
	// file-name token lives in RevisionDescription for Atlas files.
	Name string
	// Direction is "up" or "down". An Atlas name without a direction suffix
	// is "up".
	Direction string
	// Extension is the suffix the name carries after its direction, dot
	// included: ".sql", or a native format's, such as ".docfix.json".
	Extension string
	// MigrationFormat is the native migration format the file is written in,
	// its extension without the leading dot, such as "docfix.json". It is
	// empty for a SQL file. Only a reading that accepts the format returns
	// such a file; see [Reading].
	MigrationFormat string
	// Format records which naming family parsed the name: [DirFormatPtah] or
	// [DirFormatAtlas], never [DirFormatAuto].
	Format               DirFormat
	atlasRevisionVersion string
	// RevisionDescription is the raw, unnormalized description token an Atlas
	// file name carries, exactly as a revision table Ptah writes records it:
	// the name after its version and the separators that follow it, so
	// 1__init.sql and R__view.sql carry "init" and "view". Ptah files leave
	// it empty.
	RevisionDescription string
	// VerbatimDescription is the description Atlas itself records for an
	// Atlas file name: everything after the first underscore, read without
	// its .sql and direction suffixes, byte for byte. 1__init.sql carries
	// "_init", R__view.sql "_view", 1_a.b.sql "a.b", and a name with no
	// underscore, such as 1.sql, carries "". A migrator records it in place
	// of RevisionDescription when the caller selects that reading. Ptah
	// files leave it empty.
	VerbatimDescription string
	// Repeatable marks Flyway-style repeatable migrations imported by Atlas.
	// Atlas records them under an opaque string token such as "R" or "2R".
	Repeatable bool
	// IsCheckpoint marks a checkpoint migration whose up body is the full
	// cumulative schema at its version. A fresh database bootstraps from the
	// newest checkpoint instead of replaying pre-checkpoint history; an
	// already-migrated database ignores it. The Ptah marker is spelled
	// NNNNNNNNNN_description.checkpoint.(up|down).sql and is recognized here
	// at name-parse time. Atlas-format checkpoints instead carry an
	// `-- atlas:checkpoint` file directive, which name parsing cannot see;
	// the migrator's FSMigrationProvider detects it from file content when
	// loading, so this
	// field stays false for Atlas files parsed by name alone.
	IsCheckpoint bool
}

// RevisionVersion returns the token this file uses as its revision-table
// identity. Native Ptah files return the decimal numeric version. Ordinary
// Atlas files return the version exactly as the file name spells it, leading
// zeros included: Atlas records 001_init.sql as 001 and compares versions as
// strings, so 1 would read as a different revision. Atlas repeatable files
// return Atlas's opaque R-suffixed token.
func (f File) RevisionVersion() string {
	if f.atlasRevisionVersion != "" {
		return f.atlasRevisionVersion
	}
	return strconv.FormatInt(f.Version, 10)
}

// ParseFileName parses a migration filename into its components
// Expected format: NNNNNNNNNN_description.up.sql or NNNNNNNNNN_description.down.sql
// where NNNNNNNNNN is a 10-digit version number
func ParseFileName(filename string) (*File, error) {
	// A checkpoint file carries a ".checkpoint" marker between the description
	// and the direction (NNNN_desc.checkpoint.up.sql). Strip it before applying
	// the ordinary name regex so existing up/down parsing is untouched, and
	// remember it on the parsed file.
	original := filename
	isCheckpoint, filename := stripCheckpointMarker(filename)

	matches := fileNameRe.FindStringSubmatch(filename)

	if matches == nil || len(matches) != 5 {
		return nil, errors.New("invalid migration file name format")
	}

	version, err := strconv.ParseInt(matches[1], 10, 64)
	if err != nil {
		return nil, err
	}

	// Check if the name component is empty
	if version == 0 {
		return nil, fmt.Errorf("%s: %w", original, errZeroVersion)
	}
	if matches[2] == "" {
		return nil, errors.New("migration name cannot be empty")
	}

	name := strings.ReplaceAll(matches[2], "_", " ")
	// Capitalize name
	name = cases.Title(language.English).String(name)

	direction := matches[3]
	extension := matches[4]

	return &File{
		Version:      version,
		Name:         name,
		Direction:    direction,
		Extension:    extension,
		Format:       DirFormatPtah,
		IsCheckpoint: isCheckpoint,
	}, nil
}

// stripCheckpointMarker removes the ".checkpoint" marker that a checkpoint
// migration carries immediately before its direction, returning whether the
// marker was present and the filename with the marker removed so the ordinary
// migration name regex can parse it. NNNN_desc.checkpoint.up.sql becomes
// NNNN_desc.up.sql; a filename without the marker is returned unchanged.
func stripCheckpointMarker(filename string) (bool, string) {
	for _, direction := range []string{"up", "down"} {
		marker := ".checkpoint." + direction + ".sql"
		if stem, ok := strings.CutSuffix(filename, marker); ok {
			return true, stem + "." + direction + ".sql"
		}
	}
	return false, filename
}

// ParseAtlasFileName parses an Atlas versioned migration file name.
// Expected format: version.sql, version_description.sql, or numeric migration
// names emitted by Atlas importers such as version_description.up.sql,
// version_description.down.sql, and version.tool.sql.
func ParseAtlasFileName(filename string) (*File, error) {
	return parseAtlasFileName(filename, atlasParseExplicit)
}

// ParseAtlasFileNameForAutoDetection parses Atlas names accepted by
// auto-detection. It is stricter than explicit Atlas parsing so legacy
// suffixless Ptah-looking files keep surfacing as unrecognized in auto mode,
// while accepting short numeric names used by Atlas-imported migration tools.
func ParseAtlasFileNameForAutoDetection(filename string) (*File, error) {
	return parseAtlasFileName(filename, atlasParseAuto)
}

func parseAtlasFileName(filename string, mode atlasParseMode) (*File, error) {
	stem, ok := strings.CutSuffix(filename, ".sql")
	if !ok {
		return nil, errors.New("invalid Atlas migration file name format")
	}

	if migrationFile, ok := parseAtlasRepeatableStem(stem); ok {
		return migrationFile, nil
	}

	whole := stem
	direction := "up"
	for _, suffix := range []string{".up", ".down"} {
		if strings.HasSuffix(stem, suffix) {
			direction = strings.TrimPrefix(suffix, ".")
			stem = strings.TrimSuffix(stem, suffix)
			break
		}
	}

	versionDigits, rawName, ok := splitAtlasStem(stem)
	// Atlas reads the version as the text before the first underscore of the
	// whole name, whatever it holds, so it records 1.x.sql as 1.x, v1_x.sql
	// as v1 and v1.up.sql as v1.up, and runs v1.down.sql as a migration of
	// its own. Reading the digits alone would record 1.x.sql as 1, a version
	// Atlas never gives it. The direction suffix of a numbered name, as an
	// importer writes 1_a.up.sql and 1_a.down.sql, is read as a direction.
	if token, _, _ := strings.Cut(stem, "_"); mode == atlasParseExplicit && (!ok || !isAtlasNumber(token, versionDigits)) {
		token, description, _ := strings.Cut(whole, "_")
		return parseAtlasOpaqueVersion(filename, token, description, "up")
	}
	if !ok {
		return nil, errors.New("invalid Atlas migration file name format")
	}
	if mode == atlasParseAuto && len(versionDigits) == 10 && direction == "up" {
		return nil, errors.New("Atlas auto-detection rejects Ptah-width suffixless migration names")
	}

	version, err := strconv.ParseInt(versionDigits, 10, 64)
	if err != nil {
		return nil, err
	}
	if version <= 0 {
		return nil, errors.New("migration version must be greater than zero")
	}

	name := rawName
	if name == "" {
		name = versionDigits
	}
	name = strings.NewReplacer("_", " ", ".", " ").Replace(name)
	name = cases.Title(language.English).String(name)

	return &File{
		Version:              version,
		Name:                 name,
		Direction:            direction,
		Extension:            ".sql",
		Format:               DirFormatAtlas,
		atlasRevisionVersion: versionDigits,
		RevisionDescription:  rawName,
		VerbatimDescription:  atlasVerbatimDescription(stem),
	}, nil
}

// isAtlasNumber reports whether the version token of an Atlas name is the
// decimal number above zero that splitAtlasStem read from it, one an int64
// holds.
func isAtlasNumber(token, versionDigits string) bool {
	if token != versionDigits {
		return false
	}
	version, err := strconv.ParseInt(versionDigits, 10, 64)
	return err == nil && version > 0
}

// parseAtlasOpaqueVersion reads an Atlas name whose version is not a decimal
// number above zero, such as 1.x.sql, v1_x.sql or 00_x.sql. The file carries
// the version as its revision identity and no number: Version is 0, and a
// migrator gives it an order key of its own. An empty version, as in _x.sql,
// is refused, because no command line can name it.
func parseAtlasOpaqueVersion(filename, token, description, direction string) (*File, error) {
	if token == "" {
		return nil, fmt.Errorf("Atlas reads the version of %s as the empty string, which Ptah cannot address", filename)
	}
	// The Atlas revision table keeps rows of its own under versions that
	// start with a dot, such as .atlas_cloud_identifier, and Ptah reads every
	// such row as one of them. The community binary runs .draft_x.sql and
	// records .draft; Ptah refuses it rather than run it and then read its
	// row as table metadata, which reports the file pending forever.
	if strings.HasPrefix(token, ".") {
		return nil, fmt.Errorf("Atlas records the version of %s as %q, which starts with a dot as the revision "+
			"table's own rows do, so Ptah could not tell its row from them; rename the file", filename, token)
	}
	// A version spelled as a repeatable one, R or 3R, that the repeatable
	// grammar refused, as R__.sql or 3R_views.down.sql, stays refused.
	if digits, ok := strings.CutSuffix(token, "R"); ok && strings.Trim(digits, "0123456789") == "" {
		return nil, errors.New("invalid Atlas migration file name format")
	}
	name := strings.TrimLeft(description, "_")
	if name == "" {
		name = token
	}
	return &File{
		Name:                 titleAtlasName(name),
		Direction:            direction,
		Extension:            ".sql",
		Format:               DirFormatAtlas,
		atlasRevisionVersion: token,
		RevisionDescription:  strings.TrimLeft(description, "_"),
		VerbatimDescription:  description,
	}, nil
}

func parseAtlasRepeatableStem(stem string) (*File, bool) {
	repeatable, ok := atlasRepeatable(stem)
	if !ok {
		return nil, false
	}
	return &File{
		Version:              repeatable.version,
		Name:                 repeatable.name,
		Direction:            "up",
		Extension:            ".sql",
		Format:               DirFormatAtlas,
		atlasRevisionVersion: repeatable.revisionVersion,
		RevisionDescription:  repeatable.rawName,
		VerbatimDescription:  atlasVerbatimDescription(stem),
		Repeatable:           true,
	}, true
}

type atlasRepeatableParts struct {
	version         int64
	revisionVersion string
	rawName         string
	name            string
}

func atlasRepeatable(stem string) (atlasRepeatableParts, bool) {
	if strings.HasSuffix(stem, ".up") || strings.HasSuffix(stem, ".down") {
		return atlasRepeatableParts{}, false
	}
	switch {
	case strings.HasPrefix(stem, "R__"):
		rawName := strings.TrimPrefix(stem, "R__")
		if rawName == "" {
			return atlasRepeatableParts{}, false
		}
		return atlasRepeatableParts{
			revisionVersion: "R",
			rawName:         rawName,
			name:            titleAtlasName(rawName),
		}, true
	case strings.Contains(stem, "R_"):
		prefix, rawName, _ := strings.Cut(stem, "R_")
		if prefix == "" || !allDigits(prefix) || rawName == "" {
			return atlasRepeatableParts{}, false
		}
		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return atlasRepeatableParts{}, false
		}
		return atlasRepeatableParts{
			version:         version,
			revisionVersion: prefix + "R",
			rawName:         rawName,
			name:            titleAtlasName(rawName),
		}, true
	default:
		return atlasRepeatableParts{}, false
	}
}

// atlasVerbatimDescription returns the description the pinned community
// binary records for a file stem: the text after the first underscore,
// verbatim, or "" when there is none. It does not trim the underscores that
// follow, so the second underscore of R__view.sql and 1__init.sql stays in the
// description. The compatibility surface reads it for the revision table,
// `migrate apply` and `migrate status`, so a stem has one description on every
// surface there.
func atlasVerbatimDescription(stem string) string {
	_, description, _ := strings.Cut(stem, "_")
	return description
}

func titleAtlasName(name string) string {
	name = strings.NewReplacer("_", " ", ".", " ").Replace(name)
	return cases.Title(language.English).String(name)
}

func allDigits(value string) bool {
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return value != ""
}

func splitAtlasStem(stem string) (versionDigits, rawName string, ok bool) {
	i := 0
	for i < len(stem) && stem[i] >= '0' && stem[i] <= '9' {
		i++
	}
	if i == 0 {
		return "", "", false
	}
	if i == len(stem) {
		return stem, "", true
	}
	if stem[i] != '_' && stem[i] != '.' {
		return "", "", false
	}
	return stem[:i], strings.TrimLeft(stem[i:], "_."), true
}

// FileName returns the file name for one direction of a migration:
// NNNNNNNNNN_description.(up|down).sql, with the version zero-padded to the
// ten digits [ParseFileName] requires. The description is normalized to the
// filename stem. The stem keeps hyphens and underscores, lowercases letters,
// turns spaces into underscores, and removes characters outside [a-z0-9_-].
// The stem must contain at least one character to round-trip through
// [ParseFileName], which title-cases it into [File.Name]. Direction is used
// verbatim and must be "up" or "down" for the result to parse.
func FileName(version int64, description, direction string) string {
	return fmt.Sprintf("%010d_%s.%s.sql", version, migrationname.PairedDescription(description), direction)
}

// CheckpointFileName returns the file name for one direction of
// a checkpoint migration: NNNNNNNNNN_description.checkpoint.(up|down).sql. It
// mirrors FileName but carries the checkpoint marker that
// ParseFileName recognizes, so a written checkpoint file round-trips.
func CheckpointFileName(version int64, description, direction string) string {
	return fmt.Sprintf("%010d_%s.checkpoint.%s.sql", version, migrationname.PairedDescription(description), direction)
}

// NextVersion returns a version number for a new migration: the current time
// in Unix seconds. Two calls within the same second return the same value, so
// a writer creating several migrations in one run must ensure distinct
// versions itself.
func NextVersion() int64 {
	return time.Now().Unix()
}
