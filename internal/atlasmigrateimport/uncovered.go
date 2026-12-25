package atlasmigrateimport

import (
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/flywayfile"
	"ptah.run/migration/importer"
)

// atlas.sum covers a file by its name, and the tool that owns the layout has a rule
// of its own. This file compares the two: a directory where they select other files is
// refused, and an import names each other SQL file it leaves behind.

// flywayMigrationNameRe takes the names Flyway runs. It reads the extension in any
// case and the prefix as it is spelled, measured with Flyway 13.15.0.
var flywayMigrationNameRe = regexp.MustCompile(`^(?:[VB][0-9]+(?:[._][0-9]+)*|R)__.*\.(?i:sql)$`)

// liquibaseFormattedRe takes a file whose first line that is not blank is the header
// of formatted SQL. Liquibase 5.0.4 reads such a file under .SQL too.
var liquibaseFormattedRe = regexp.MustCompile(`(?i)^\s*--\s*liquibase formatted sql`)

// sourceFiles are the files of a source directory as the tool that owns it and
// atlas.sum select them. Flyway and Atlas start from one baseline and leave out the
// versions it holds, but Flyway compares versions as numbers and Atlas as text, so
// behind B2 Atlas leaves out V10. Measured with Flyway 13.15.0.
type sourceFiles struct {
	fsys   fs.FS
	format Format
	// names are all files in walk order, and covered the ones atlas.sum covers.
	names, covered []string
	// baseline is the file Flyway starts a new database from, nil without one.
	baseline *flywaySumFile
}

func readSourceFiles(fsys fs.FS, format Format) (sourceFiles, error) {
	covered, err := SumFileNames(fsys, format)
	if err != nil {
		return sourceFiles{}, err
	}
	names, err := sourceTreeNames(fsys, format)
	if err != nil {
		return sourceFiles{}, err
	}
	files := sourceFiles{fsys: fsys, format: format, names: names, covered: covered}
	if format == FormatFlyway {
		// Of two baselines with one version, which Flyway refuses, the covered one
		// comes first here.
		files.baseline = flywayFirstBaseline(slices.Concat(covered, names))
	}
	return files, nil
}

// checkToolRunsNoUncoveredFile refuses a directory with a file the source tool runs
// and atlas.sum does not cover. Such a file has no checksum and no place in the
// order, so it does not run here, and leaving it out would report a complete run.
// The community binary leaves it out and exits 0.
func checkToolRunsNoUncoveredFile(fsys fs.FS, display string, format Format) error {
	files, err := readSourceFiles(fsys, format)
	if err != nil {
		return err
	}
	for _, name := range files.names {
		if slices.Contains(files.covered, name) {
			continue
		}
		reason, err := files.whyToolRuns(name)
		if err != nil {
			return err
		}
		if reason != "" {
			return fmt.Errorf("cannot run %s in %s for format %q: %s", name, display, format, reason)
		}
	}
	return nil
}

// renameUncovered ends the reason for a file whose extension keeps it out of
// atlas.sum.
const renameUncovered = "; rename the file, or move it out of the directory"

// whyToolRuns says why the source tool runs the uncovered file name, and what to do
// about it. It returns "" for a file the tool does not run.
func (f sourceFiles) whyToolRuns(name string) (string, error) {
	switch {
	case f.format == FormatFlyway:
		return f.whyFlywayRuns(name), nil
	case f.format == FormatGolangMigrate:
		match := golangMigrateFileRe.FindStringSubmatch(name)
		if match != nil && match[3] == "up" {
			return "golang-migrate runs it as version " + match[1] + " whatever stands behind .up, and " +
				"atlas.sum covers <number>_<name>.up.sql alone" + renameUncovered, nil
		}
	case f.format == FormatLiquibase && hasSQLExtension(name):
		data, err := readRawImportSQLFile(f.fsys, name)
		if err != nil {
			return "", err
		}
		if liquibaseFormattedRe.Match(data) {
			return "Liquibase reads its changesets, and atlas.sum covers .sql alone" + renameUncovered, nil
		}
	}
	return "", nil
}

func (f sourceFiles) whyFlywayRuns(name string) string {
	if flywayfile.CallbackRunsOnMigrate(path.Base(name)) {
		return "Flyway runs this callback around its migrations, and Ptah runs no callback; " +
			"put its SQL into a migration, or move the file out of the directory"
	}
	file, ok := parseFlywayMigration(name)
	switch {
	case !ok || !f.flywayRuns(file):
		return ""
	case path.Ext(name) != ".sql":
		return "Flyway runs it, and atlas.sum covers .sql alone" + renameUncovered
	case file.kind == flywaySumBaseline:
		return fmt.Sprintf("Flyway starts from it, its highest baseline, and atlas.sum covers %s in its place%s",
			f.covered[0], comparedAsText)
	default:
		// Nothing but a baseline takes a versioned .sql file out of atlas.sum.
		baseline, _ := parseFlywaySumFile(f.covered[0])
		return fmt.Sprintf("Flyway runs it, and atlas.sum leaves it out behind the baseline %s%s",
			f.covered[0], whyAtlasDiffers(file, baseline))
	}
}

const comparedAsText = ", because it compares the versions as text; give both versions the same number of digits"

// whyAtlasDiffers ends the reason for a file that Atlas and Flyway put on different
// sides of baseline, with what to do. Where the two are in different directories,
// Atlas can compare a path with a version.
func whyAtlasDiffers(file, baseline flywaySumFile) string {
	if (file.version > baseline.version) != (compareFlywayNumbers(file, baseline) > 0) {
		return comparedAsText
	}
	return ", because it compares the path of one with the version of the other; put both files into one directory"
}

// flywayRuns reports whether Flyway runs file on a new database.
func (f sourceFiles) flywayRuns(file flywaySumFile) bool {
	switch {
	case file.kind == flywaySumRepeatable || f.baseline == nil:
		return true
	case file.kind == flywaySumBaseline:
		return file.name == f.baseline.name
	default:
		return compareFlywayNumbers(file, *f.baseline) > 0
	}
}

// flywayFirstBaseline returns the baseline with the highest version, which is where
// Flyway starts a new database.
func flywayFirstBaseline(names []string) *flywaySumFile {
	var highest *flywaySumFile
	for _, name := range names {
		file, ok := parseFlywayMigration(name)
		if ok && file.kind == flywaySumBaseline && (highest == nil || compareFlywayNumbers(file, *highest) > 0) {
			highest = &file
		}
	}
	return highest
}

// parseFlywayMigration parses a file that Flyway takes for a migration.
func parseFlywayMigration(name string) (flywaySumFile, bool) {
	if !flywayMigrationNameRe.MatchString(path.Base(name)) {
		return flywaySumFile{}, false
	}
	file, ok := parseFlywaySumFile(strings.TrimSuffix(name, path.Ext(name)) + ".sql")
	file.name = name
	return file, ok
}

// compareFlywayNumbers compares two versions as Flyway does, for which 2 and 2.0 are
// one version. [compareFlywaySumVersions] is the order of atlas.sum.
func compareFlywayNumbers(a, b flywaySumFile) int {
	length := max(len(a.components), len(b.components))
	return compareFlywaySumVersions(padFlywayVersion(a.components, length), padFlywayVersion(b.components, length))
}

func padFlywayVersion(components []int64, length int) []int64 {
	return append(slices.Clone(components), make([]int64, length-len(components))...)
}

// LeftOutFile is one SQL file of the source directory that an import does not carry
// into the Atlas directory.
type LeftOutFile struct {
	// Path is the file, relative to the source directory.
	Path string
	// Reason says why neither the source tool nor the import takes it for a
	// migration.
	Reason string
}

// leftOutFiles names the SQL files of the source that are neither converted nor a
// rollback, in walk order. The source tool runs none of them on a new database:
// [checkToolRunsNoUncoveredFile] refuses the directory otherwise.
func leftOutFiles(fsys fs.FS, format Format) ([]LeftOutFile, error) {
	files, err := readSourceFiles(fsys, format)
	if err != nil {
		return nil, err
	}
	var left []LeftOutFile
	for _, name := range files.names {
		if !hasSQLExtension(name) || slices.Contains(files.covered, name) {
			continue
		}
		if reason := whyLeftOut(format, name, files.covered); reason != "" {
			left = append(left, LeftOutFile{Path: name, Reason: reason})
		}
	}
	return left, nil
}

// whyLeftOut returns "" for a rollback, which [DroppedRollback] reports.
func whyLeftOut(format Format, name string, covered []string) string {
	notAMigration := string(format) + " does not take a file of this name for a migration"
	switch format {
	case FormatGolangMigrate:
		if golangMigrateFileRe.MatchString(name) {
			return ""
		}
	case FormatFlyway:
		if flywayfile.IsCallback(path.Base(name)) {
			return "it is a callback that `flyway migrate` does not run"
		}
		file, ok := parseFlywaySumFile(name)
		switch {
		case !ok:
			return notAMigration
		case file.kind == flywaySumUndo:
			return ""
		default:
			// Every other name of this shape is covered, unless a baseline
			// takes its place.
			return "the baseline " + covered[0] + " takes its place"
		}
	}
	return notAMigration
}

func hasSQLExtension(name string) bool {
	return strings.EqualFold(path.Ext(name), ".sql")
}

// declinedSQLFiles names the SQL files beside a serialized Liquibase changelog that
// the parser did not read.
func declinedSQLFiles(fsys fs.FS, parser importer.Parser, parsed *importer.ParseResult) ([]LeftOutFile, error) {
	declined, err := importer.AccountForSource(fsys, parser, parsed)
	if err != nil {
		return nil, err
	}
	var left []LeftOutFile
	for _, file := range importer.BlockingDeclines(declined) {
		left = append(left, LeftOutFile{Path: file.Path, Reason: file.Reason})
	}
	return left, nil
}
