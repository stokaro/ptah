package atlasmigrateimport

import (
	"cmp"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/migration/migrationfile"
)

// importedMigration is one migration an import writes, before it has a file
// name of its own.
type importedMigration struct {
	// version is the version as the source file spells it. It is empty where the
	// source gives none: a Flyway repeatable, or a Liquibase changeset, whose
	// identity is not a number.
	version string
	// description is what follows the version in the file name.
	description string
	data        []byte
	// source and sourceData are [Entry.Source] and [Entry.SourceData].
	source     string
	sourceData []byte
}

// RenumberedVersion is a source version an import wrote with another spelling.
type RenumberedVersion struct {
	// Path is the source file, relative to the source directory.
	Path string
	// From is the version as the source file spells it, and To the version of
	// the file the import wrote. A command that names a version, such as
	// `migrate apply --baseline`, takes To.
	From, To string
}

// nameImported gives each migration its file name in the imported directory.
// migrations is in the order the source tool runs it, and now is the time of the
// import.
//
// An Atlas directory runs in file-name order, and `migrate new` and
// `migrate diff` name a file after the current time. So the names have to sort
// in the order of the source, and all of them before a name written from now on.
// Where the source versions do that as they are spelled, they are kept. The next
// choice pads the numbers with zeros, which keeps their value: 2 beside 10
// becomes 02, and 2 alone in front of 20261225010320 becomes 02 as well, because
// `2_` sorts after `20`. Where that cannot work, as for the Flyway versions 1.5
// and 1.10 or for a number above the current time, the files are numbered in order
// and the source version moves into the description.
//
// Measured with the community binary v1.4.0 on `1_a.sql` and `2_b.sql`, which it
// writes for the Flyway files V1__a.sql and V2__b.sql: after `migrate new`, a new
// database runs 1, the new file and then 2, and a database that has both refuses
// the new file as added out of order.
func nameImported(migrations []importedMigration, now time.Time) ([]Entry, []RenumberedVersion, error) {
	before := now.UTC().Format(migrationVersionLayout)
	for _, numbering := range []func([]importedMigration) ([]importedMigration, bool){
		sourceNumbering, paddedNumbering(0), paddedNumbering(1), sequentialNumbering(0), sequentialNumbering(1),
	} {
		numbered, ok := numbering(migrations)
		if !ok {
			continue
		}
		if entries, ok := orderedEntries(numbered, before); ok {
			return entries, renumberedVersions(migrations, numbered), nil
		}
	}
	return nil, nil, fmt.Errorf("the imported migrations cannot be named so that they run in the order of the source")
}

// migrationVersionLayout is the layout of the version `migrate new` and
// `migrate diff` give a file, as atlasmigrate.MigrationVersion writes it.
const migrationVersionLayout = "20060102150405"

// sourceNumbering keeps each source version. A migration without one takes the
// number after the migration in front of it, which works only behind a number.
func sourceNumbering(migrations []importedMigration) ([]importedMigration, bool) {
	numbered := slices.Clone(migrations)
	previous := "0"
	for i := range numbered {
		if numbered[i].version == "" {
			last, err := strconv.ParseInt(previous, 10, 64)
			if err != nil {
				return nil, false
			}
			numbered[i].version = fmt.Sprintf("%0*d", len(previous), last+1)
		}
		previous = numbered[i].version
	}
	return numbered, true
}

// paddedNumbering is [sourceNumbering] with every number padded with zeros to
// the widest one plus extra digits.
func paddedNumbering(extra int) func([]importedMigration) ([]importedMigration, bool) {
	return func(migrations []importedMigration) ([]importedMigration, bool) {
		numbered, ok := sourceNumbering(migrations)
		if !ok || slices.ContainsFunc(numbered, func(migration importedMigration) bool {
			return !isDecimal(migration.version)
		}) {
			return nil, false
		}
		width := 0
		for _, migration := range numbered {
			width = max(width, len(migration.version))
		}
		for i := range numbered {
			numbered[i].version = strings.Repeat("0", width+extra-len(numbered[i].version)) + numbered[i].version
		}
		return numbered, true
	}
}

// sequentialNumbering numbers the migrations from 1, with as many digits as the
// last number has plus extra. A source version goes into the description as
// v<version>, as `ptah migrations import` writes it.
func sequentialNumbering(extra int) func([]importedMigration) ([]importedMigration, bool) {
	return func(migrations []importedMigration) ([]importedMigration, bool) {
		numbered := slices.Clone(migrations)
		width := len(strconv.Itoa(len(numbered))) + extra
		for i, migration := range migrations {
			numbered[i].version = fmt.Sprintf("%0*d", width, i+1)
			if migration.version != "" {
				numbered[i].description = sanitizeName(
					"v" + strings.ReplaceAll(migration.version, ".", "_") + "_" + migration.description,
				)
			}
		}
		return numbered, true
	}
}

// orderedEntries names each migration and reports whether the result runs as the
// source does: the names sort in the order of migrations and before the version
// named before, and each one reads back as an up migration under a version of its
// own. 01 and 1 are two versions to Flyway and one number to the migrator, so a
// directory does not hold both.
//
// The number is smaller than that of before too. A baseline sets the mark behind
// which a migration is pending by its number, so a file `migrate new` writes would
// never run behind 20240201120000456 or 020270101000000.
func orderedEntries(migrations []importedMigration, before string) ([]Entry, bool) {
	entries := make([]Entry, 0, len(migrations))
	seen := make(map[string]struct{}, len(migrations))
	previous := ""
	for _, migration := range migrations {
		name := atlasEntryName(migration.version, migration.description)
		file, err := migrationfile.ParseAtlasFileName(name)
		if err != nil || file.Repeatable || file.Direction != "up" || file.RevisionVersion() != migration.version {
			return nil, false
		}
		number := strings.TrimLeft(migration.version, "0")
		if _, ok := seen[number]; ok || name <= previous || name >= before {
			return nil, false
		}
		if isDecimal(migration.version) && compareDecimals(migration.version, before) >= 0 {
			return nil, false
		}
		seen[number] = struct{}{}
		previous = name
		entries = append(entries, Entry{
			Name: name, Data: migration.data, Source: migration.source, SourceData: migration.sourceData,
		})
	}
	return entries, true
}

// atlasEntryName is the Atlas single-file name of a migration. A migration need
// not have a description: V1.sql and Video.sql are both ordinary Flyway
// migrations to Atlas, so the name is then the version alone.
//
// A description that ends in ".down" changes to "_down". An Atlas single-file
// migration has no direction, but Ptah reads 2_b.down.sql as the rollback of 2_b,
// and the source file is a migration to run.
func atlasEntryName(version, description string) string {
	if stem, ok := strings.CutSuffix(description, ".down"); ok {
		description = stem + "_down"
	}
	if description == "" {
		return version + ".sql"
	}
	return version + "_" + description + ".sql"
}

func renumberedVersions(source, numbered []importedMigration) []RenumberedVersion {
	var renumbered []RenumberedVersion
	for i, migration := range source {
		if migration.version != "" && migration.version != numbered[i].version {
			renumbered = append(renumbered, RenumberedVersion{
				Path: migration.source, From: migration.version, To: numbered[i].version,
			})
		}
	}
	return renumbered
}

// importedFromEntries is the migrations of a layout whose files are named
// <version>_<description>, in the order the source tool runs them.
//
// golang-migrate and Goose read the version as a number, so 2 runs before 10.
// dbmate sorts the file names, and Liquibase includes the files of a directory in
// the order of their names.
func importedFromEntries(entries []Entry, format Format) []importedMigration {
	migrations := make([]importedMigration, 0, len(entries))
	for _, entry := range entries {
		version, description, _ := strings.Cut(strings.TrimSuffix(entry.Name, ".sql"), "_")
		migrations = append(migrations, importedMigration{
			version: version, description: description,
			data: entry.Data, source: entry.Source, sourceData: entry.SourceData,
		})
	}
	if format == FormatGolangMigrate || format == FormatGoose {
		slices.SortStableFunc(migrations, func(a, b importedMigration) int {
			return compareDecimals(a.version, b.version)
		})
	}
	return migrations
}

// flywayImported is the migrations of a Flyway directory, in the order Atlas and
// Flyway run them. The version is the token of the file name rather than the
// number [flywayAtlasVersion] orders a directly applied directory by: that number
// is above every timestamp, so a directory that carries it takes no further
// migration.
func flywayImported(fsys fs.FS, display string) ([]importedMigration, error) {
	if err := checkToolRunsNoUncoveredFile(fsys, display, FormatFlyway); err != nil {
		return nil, err
	}
	covered, err := flywayCoveredFiles(fsys)
	if err != nil {
		return nil, err
	}
	// Direct apply records every repeatable under the same empty version.
	// Import assigns distinct numbers after the versioned files, so only
	// those files need the duplicate version check.
	versioned := len(covered)
	for versioned > 0 && covered[versioned-1].kind == flywaySumRepeatable {
		versioned--
	}
	slices.SortStableFunc(covered[versioned:], func(a, b flywaySumFile) int {
		return strings.Compare(a.description, b.description)
	})
	if err := rejectDuplicateFlywayVersions(covered[:versioned]); err != nil {
		return nil, err
	}
	migrations := make([]importedMigration, 0, len(covered))
	for _, file := range covered {
		raw, err := readRawImportSQLFile(fsys, file.name)
		if err != nil {
			return nil, err
		}
		up, err := flywayUpSQL(fsys, file.name, raw)
		if err != nil {
			return nil, err
		}
		migrations = append(migrations, importedMigration{
			version: flywayCEVersion(file), description: sanitizeName(file.description),
			data: up.data, source: file.name, sourceData: raw,
		})
	}
	return migrations, nil
}

func isDecimal(value string) bool {
	return value != "" && strings.Trim(value, "0123456789") == ""
}

// compareDecimals compares two strings of decimal digits by their value.
func compareDecimals(a, b string) int {
	a, b = strings.TrimLeft(a, "0"), strings.TrimLeft(b, "0")
	return cmp.Or(cmp.Compare(len(a), len(b)), strings.Compare(a, b))
}
