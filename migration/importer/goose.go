package importer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/goosesql"
	"ptah.run/internal/sqlscript"
)

// gooseFileRE matches a Goose single-file migration name: <version>_<name>.sql.
var gooseFileRE = regexp.MustCompile(`^(\d+)_(.+)\.sql$`)

// gooseGoFileRE matches a Goose Go-based migration file, which this importer
// cannot convert (SQL only).
var gooseGoFileRE = regexp.MustCompile(`^(\d+)_(.+)\.go$`)

// gooseParser imports Goose SQL migrations. A Goose migration is a single
// <version>_<name>.sql file whose up and down statements are separated by
// `-- +goose Up` and `-- +goose Down` annotations. Go-based Goose migrations are
// out of scope and reported as an error.
type gooseParser struct{}

func (gooseParser) Name() string { return "goose" }

func (gooseParser) NamePattern() string {
	return "<version>_<name>.sql carrying a -- +goose Up marker"
}

func (gooseParser) Detect(fsys fs.FS) bool {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() || !gooseFileRE.MatchString(entry.Name()) {
			continue
		}
		content, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			continue
		}
		if opensGooseSection(string(content)) {
			return true
		}
	}
	return false
}

func (p gooseParser) Parse(ctx context.Context, fsys fs.FS) (*ParseResult, error) {
	return parseWithContext(ctx, func() (*ParseResult, error) { return p.parse(fsys) })
}

func (p gooseParser) parse(fsys fs.FS) (*ParseResult, error) {
	result := &ParseResult{}
	entries, err := topLevelOnly(fsys, p.Name(), result)
	if err != nil {
		return nil, err
	}

	var migrations []SourceMigration
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if gooseGoFileRE.MatchString(entry.Name()) {
			return nil, fmt.Errorf("Go-based Goose migration %q is not supported (SQL migrations only)", entry.Name())
		}
		match := gooseFileRE.FindStringSubmatch(entry.Name())
		if match == nil {
			continue // AccountForSource reports it by name
		}
		content, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read %q: %w", entry.Name(), err)
		}
		if !annotatesGoose(string(content)) {
			// The name is a Goose migration's, and the content is not. That is
			// the case worth naming: a README never carries this name, so this
			// is far more likely a migration missing its marker than a file
			// that was never meant to be one.
			result.decline(entry.Name(), "it has a Goose migration's name but no -- +goose Up marker")
			continue
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid goose version in %q: %w", entry.Name(), err)
		}
		result.consume(entry.Name())
		file, err := readGooseFile(entry.Name(), string(content))
		if err != nil {
			return nil, err
		}
		if file.up == "" {
			return nil, fmt.Errorf("goose migration %q has an empty up section", entry.Name())
		}
		migrations = append(migrations, SourceMigration{
			Version: version,
			Name:    match[2],
			UpSQL:   file.up,
			DownSQL: file.down,
			// Goose puts NO TRANSACTION on the file rather than on a
			// section, so it reaches both directions.
			UpNoTransaction:   file.noTransaction,
			DownNoTransaction: file.noTransaction,
		})
	}
	if len(migrations) == 0 {
		return nil, fmt.Errorf("no goose migration files (<version>_<name>.sql with -- +goose Up) found")
	}
	result.Migrations = migrations
	return result, nil
}

// gooseFile is one Goose migration file read apart.
type gooseFile struct {
	up   string
	down string
	// noTransaction reports NO TRANSACTION, which covers the whole file.
	noTransaction bool
}

// gooseReader collects the SQL of a Goose file line by line.
type gooseReader struct {
	file gooseFile
	// section is the open section, [goosesql.None] above the first Up.
	section goosesql.Annotation
	// inStatement reports an open StatementBegin block.
	inStatement bool
	// envsub reports an open ENVSUB section.
	envsub bool
	// text holds the lines read since the last section or statement boundary.
	text strings.Builder
	// up and down hold the SQL of the sections before the lines in text.
	up, down strings.Builder
}

// readGooseFile splits a Goose migration file into its up and down SQL by the
// annotations Goose knows ([goosesql.AnnotationOf]).
//
// It refuses what Goose refuses: an annotation Goose does not have, one out of
// place, and SQL above the first Up, which belongs to no section. The error
// names the file and the line. Comments above the first Up are left out.
//
// Inside a StatementBegin block only StatementEnd and the annotations that cover
// more than one statement count. A section marker there, or a line that only
// resembles an annotation, is text of the statement, for example a comment in a
// function body, and it does not change the section.
func readGooseFile(name, content string) (gooseFile, error) {
	reader := &gooseReader{}
	for index, line := range strings.Split(content, "\n") {
		if err := reader.read(line); err != nil {
			return gooseFile{}, fmt.Errorf("goose migration %q line %d: %w", name, index+1, err)
		}
	}
	if reader.inStatement {
		return gooseFile{}, fmt.Errorf("goose migration %q has a -- +goose StatementBegin without a -- +goose StatementEnd", name)
	}
	reader.closeText()
	reader.file.up = strings.TrimSpace(reader.up.String())
	reader.file.down = strings.TrimSpace(reader.down.String())
	return reader.file, nil
}

func (r *gooseReader) read(line string) error {
	annotation, err := goosesql.AnnotationOf(line)
	switch annotation {
	case goosesql.NoTransaction:
		r.file.noTransaction = true
		return nil
	case goosesql.EnvsubOn, goosesql.EnvsubOff:
		r.envsub = annotation == goosesql.EnvsubOn
		return nil
	case goosesql.StatementEnd:
		return r.endStatement()
	default:
	}
	switch {
	case r.inStatement, err == nil && annotation == goosesql.None:
		return r.write(line)
	case err != nil:
		return err
	case annotation == goosesql.StatementBegin:
		return r.beginStatement()
	default:
		return r.open(annotation)
	}
}

// open starts the up or the down section.
func (r *gooseReader) open(section goosesql.Annotation) error {
	switch {
	case section == goosesql.Up && r.section != goosesql.None:
		return errors.New("a Goose migration has one -- +goose Up")
	case section == goosesql.Down && r.section != goosesql.Up:
		return errors.New("-- +goose Down does not follow the -- +goose Up section it reverts")
	case r.section == goosesql.None && !sqlscript.CommentOnly(r.text.String()):
		return errors.New("SQL stands above -- +goose Up, so it belongs to no section, and Goose refuses such a file")
	}
	r.closeText()
	r.section = section
	return nil
}

func (r *gooseReader) beginStatement() error {
	if r.section == goosesql.None {
		return errors.New("-- +goose StatementBegin stands above -- +goose Up")
	}
	r.closeText()
	r.inStatement = true
	return nil
}

// endStatement closes the statement of a block. The annotations are its only
// boundary in Goose, so a block whose SQL ends in no semicolon takes one here.
func (r *gooseReader) endStatement() error {
	if !r.inStatement {
		return errors.New("-- +goose StatementEnd has no -- +goose StatementBegin above it")
	}
	r.inStatement = false
	statement := r.text.String()
	r.text.Reset()
	if closed := sqlscript.Terminated("", statement); closed != statement {
		statement = closed + "\n"
	}
	r.text.WriteString(statement)
	r.closeText()
	return nil
}

// write adds one line of SQL. In an ENVSUB section it is the line Goose runs. A
// comment line between statements is no part of what runs and stays as it is.
func (r *gooseReader) write(line string) error {
	if r.envsub && (r.inStatement || !strings.HasPrefix(strings.TrimSpace(line), "--")) {
		substituted, err := goosesql.Substitute(line)
		if err != nil {
			return err
		}
		line = substituted
	}
	r.text.WriteString(line)
	r.text.WriteByte('\n')
	return nil
}

// closeText moves the lines read so far into their section.
func (r *gooseReader) closeText() {
	switch r.section {
	case goosesql.Up:
		r.up.WriteString(r.text.String())
	case goosesql.Down:
		r.down.WriteString(r.text.String())
	default:
	}
	r.text.Reset()
}

// opensGooseSection reports whether a line of content opens an up or a down
// section, which is what makes a file a Goose migration.
func opensGooseSection(content string) bool {
	for line := range strings.SplitSeq(content, "\n") {
		annotation, _ := goosesql.AnnotationOf(line)
		if annotation == goosesql.Up || annotation == goosesql.Down {
			return true
		}
	}
	return false
}

// annotatesGoose reports whether content holds a line Goose reads as an
// annotation, one it refuses included.
func annotatesGoose(content string) bool {
	for line := range strings.SplitSeq(content, "\n") {
		if annotation, err := goosesql.AnnotationOf(line); err != nil || annotation != goosesql.None {
			return true
		}
	}
	return false
}
