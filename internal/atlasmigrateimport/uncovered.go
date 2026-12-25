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
// of its own. This file holds what the two leave between them: a file the tool runs
// and atlas.sum does not cover refuses the directory, and an import names each other
// SQL file it leaves behind.

// flywayMigrationNameRe takes the names Flyway runs. It reads the extension in any
// case and the prefix as it is spelled, measured with Flyway 13.15.0.
var flywayMigrationNameRe = regexp.MustCompile(`^(?:[VB][0-9]+(?:[._][0-9]+)*|R)__.*\.(?i:sql)$`)

// liquibaseFormattedRe takes a file whose first line that is not blank is the header
// of formatted SQL. Liquibase 5.0.4 reads such a file under .SQL too.
var liquibaseFormattedRe = regexp.MustCompile(`(?i)^\s*--\s*liquibase formatted sql`)

// checkToolRunsNoUncoveredFile refuses a directory with a file the source tool runs
// and atlas.sum does not cover. Such a file has no checksum and no place in the
// order, so it does not run here, and leaving it out would report a complete run.
// The community binary leaves it out and exits 0.
func checkToolRunsNoUncoveredFile(fsys fs.FS, display string, format Format) error {
	names, covered, err := uncoveredNames(fsys, format)
	if err != nil {
		return err
	}
	for _, name := range names {
		reason, err := whyToolRuns(fsys, format, name, covered)
		if err != nil {
			return err
		}
		if reason != "" {
			return fmt.Errorf("cannot run %s in %s for format %q: %s", name, display, format, reason)
		}
	}
	return nil
}

// uncoveredNames returns the files of fsys that atlas.sum does not cover, in walk
// order, and the ones it does.
func uncoveredNames(fsys fs.FS, format Format) (names, covered []string, err error) {
	covered, err = SumFileNames(fsys, format)
	if err != nil {
		return nil, nil, err
	}
	names, err = sourceTreeNames(fsys, format)
	if err != nil {
		return nil, nil, err
	}
	names = slices.DeleteFunc(names, func(name string) bool { return slices.Contains(covered, name) })
	return names, covered, nil
}

// renameUncovered ends the reason for a file whose extension keeps it out of
// atlas.sum.
const renameUncovered = "; rename the file, or move it out of the directory"

// whyToolRuns says why the source tool runs the uncovered file name, and what to do
// about it. It returns "" for a file the tool does not run.
func whyToolRuns(fsys fs.FS, format Format, name string, covered []string) (string, error) {
	switch format {
	case FormatGolangMigrate:
		match := golangMigrateFileRe.FindStringSubmatch(name)
		if match != nil && match[3] == "up" {
			return "golang-migrate runs it as version " + match[1] + " whatever stands behind .up, and " +
				"atlas.sum covers <number>_<name>.up.sql alone" + renameUncovered, nil
		}
	case FormatFlyway:
		return whyFlywayRuns(name, covered), nil
	case FormatLiquibase:
		if !hasSQLExtension(name) {
			return "", nil
		}
		data, err := readRawImportSQLFile(fsys, name)
		if err != nil {
			return "", err
		}
		if liquibaseFormattedRe.Match(data) {
			return "Liquibase reads its changesets, and atlas.sum covers .sql alone" + renameUncovered, nil
		}
	}
	return "", nil
}

func whyFlywayRuns(name string, covered []string) string {
	base := path.Base(name)
	if flywayfile.CallbackRunsOnMigrate(base) {
		return "Flyway runs this callback around its migrations, and Ptah runs no callback; " +
			"put its SQL into a migration, or move the file out of the directory"
	}
	if !flywayMigrationNameRe.MatchString(base) {
		return ""
	}
	file, ok := parseFlywaySumFile(name)
	if !ok {
		return "Flyway runs it, and atlas.sum covers .sql alone" + renameUncovered
	}
	if file.kind != flywaySumVersioned || len(covered) == 0 {
		return ""
	}
	// Atlas compares the versions as text, so B2 leaves out V10. A baseline is the
	// first file of the covered set, and there is at most one.
	baseline, ok := parseFlywaySumFile(covered[0])
	if !ok || baseline.kind != flywaySumBaseline ||
		compareFlywaySumVersions(file.components, baseline.components) <= 0 {
		return ""
	}
	return fmt.Sprintf("Flyway runs it after the baseline %s, and atlas.sum leaves it out, because it compares the two "+
		"versions as text; give both versions the same number of digits", covered[0])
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
	names, covered, err := uncoveredNames(fsys, format)
	if err != nil {
		return nil, err
	}
	var left []LeftOutFile
	for _, name := range names {
		if !hasSQLExtension(name) {
			continue
		}
		if reason := whyLeftOut(format, name, covered); reason != "" {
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
