package importer

import (
	"context"
	"fmt"
	"io/fs"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/goosesql"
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
		if goosesql.HasSection(string(content)) {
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
		if !goosesql.HasAnnotation(string(content)) {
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
		file, err := goosesql.Split(string(content), goosesql.Options{})
		if err != nil {
			return nil, fmt.Errorf("goose migration %q %w", entry.Name(), err)
		}
		up := strings.TrimSpace(file.Up)
		if up == "" {
			return nil, fmt.Errorf("goose migration %q has an empty up section", entry.Name())
		}
		migrations = append(migrations, SourceMigration{
			Version: version,
			Name:    match[2],
			UpSQL:   up,
			DownSQL: strings.TrimSpace(file.Down),
			// Goose puts NO TRANSACTION on the file rather than on a
			// section, so it reaches both directions.
			UpNoTransaction:   file.NoTransaction,
			DownNoTransaction: file.NoTransaction,
		})
	}
	if len(migrations) == 0 {
		return nil, fmt.Errorf("no goose migration files (<version>_<name>.sql with -- +goose Up) found")
	}
	result.Migrations = migrations
	return result, nil
}
