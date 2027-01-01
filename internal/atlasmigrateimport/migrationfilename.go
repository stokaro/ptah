package atlasmigrateimport

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"ptah.run/migration/migrationfile"
)

// This file names the files of a NEW migration. `migrate new` and `migrate
// diff` both compose their names here, so one name and one layout give one
// spelling, whichever verb writes the file.
//
// The caller's name goes into the file name unchanged, as the community binary
// writes it. A rewritten name is a file that a script looking for the name it
// asked for does not find, and, because atlas.sum covers the file name, another
// checksum for the same command.

// AtlasFileName is the file name of the migration name in the native Atlas
// layout. A migration without a name has the version alone.
func AtlasFileName(version, name string) string {
	if name == "" {
		return version + ".sql"
	}
	return version + "_" + name + ".sql"
}

// ValidateAtlasName refuses a migration name whose file in the native Atlas
// layout Ptah would not read back as the new up migration it wrote.
//
// [migrationfile.ParseAtlasFileName] classifies `<version>_x.down.sql` as the
// down half of a pair, because Atlas importers emit that spelling for
// golang-migrate directories, and `migrate status` then refuses a directory
// that has a down migration without its up migration. The check is a round trip
// rather than a list of suffixes, so a change to that grammar cannot reopen the
// hole silently.
//
// A control character is refused as in an external layout: a listing of the
// directory does not show it as it is, so a reader cannot tell the name from
// another one. A line break breaks the directory too. atlas.sum holds one file
// on each line, and the directory fails its own checksum. A byte that is not
// text is shown no better, and some file systems refuse it.
//
// The refusal of `<version>_x.down.sql` is stricter than the pinned community
// binary, which writes that file at exit 0 and reads it back as a pending
// migration at exit 0. It does not change how Ptah reads a directory that binary
// wrote.
func ValidateAtlasName(name string) error {
	if !printable(name) {
		return fmt.Errorf("migration name %q holds a control character or a byte that is not text, "+
			"which a listing of the directory does not show as it is", name)
	}
	// The version is a stand-in: the grammar this probes keys on the name's
	// suffix, not on the digits in front of it, and the message quotes the shape
	// rather than a version no caller asked for.
	const probeVersion = 1
	fileName := AtlasFileName(fmt.Sprint(probeVersion), name)
	parsed, err := migrationfile.ParseAtlasFileName(fileName)
	if err == nil && parsed.Version == probeVersion && parsed.Direction == "up" {
		return nil
	}
	return fmt.Errorf(
		"migration name %q composes the file name %s, which this tool does not read back as a new migration",
		name,
		AtlasFileName("<version>", name),
	)
}

// ExternalFileNames returns the names of the files that the migration name
// consists of in an external layout: the forward file, and the rollback file
// for the two layouts that keep one. down is empty for the others.
//
// The name is required and has to be a single, plain path element; see
// [ErrSkeletonNameRequired] and [ErrSkeletonNameNotAnElement].
func ExternalFileNames(format Format, version, name string) (up, down string, err error) {
	if err := validateSkeletonName(name); err != nil {
		return "", "", err
	}
	switch format {
	case FormatGolangMigrate:
		stem := version + "_" + name
		return stem + ".up.sql", stem + ".down.sql", nil
	case FormatFlyway:
		stem := version + "__" + name
		return "V" + stem + ".sql", "U" + stem + ".sql", nil
	case FormatGoose, FormatDBMate, FormatLiquibase:
		return version + "_" + name + ".sql", "", nil
	case FormatAtlas:
		return "", "", errNoAtlasSkeleton
	default:
		return "", "", fmt.Errorf("unknown migration import format %q", format)
	}
}

// printable reports whether name is text without a control character.
func printable(name string) bool {
	return utf8.ValidString(name) && !strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f })
}
