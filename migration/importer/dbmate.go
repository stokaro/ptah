package importer

import (
	"context"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/dbmatesql"
	"ptah.run/internal/sqlscript"
)

// dbmateFileRE matches a dbmate migration name: <version>_<name>.sql.
var dbmateFileRE = regexp.MustCompile(`^(\d+)_(.+)\.sql$`)

// dbmateParser imports dbmate SQL migrations. A dbmate migration is a single
// <version>_<name>.sql file whose up and down statements are separated by
// `-- migrate:up` and `-- migrate:down` directive lines, which
// [dbmatesql.Split] reads as dbmate does.
type dbmateParser struct{}

func (dbmateParser) Name() string { return "dbmate" }

func (dbmateParser) NamePattern() string {
	return "<version>_<name>.sql carrying a -- migrate:up directive"
}

func (dbmateParser) Detect(fsys fs.FS) bool {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() || !dbmateFileRE.MatchString(entry.Name()) {
			continue
		}
		content, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			continue
		}
		if dbmatesql.HasUp(string(content)) {
			return true
		}
	}
	return false
}

func (p dbmateParser) Parse(ctx context.Context, fsys fs.FS) (*ParseResult, error) {
	return parseWithContext(ctx, func() (*ParseResult, error) { return p.parse(fsys) })
}

func (p dbmateParser) parse(fsys fs.FS) (*ParseResult, error) {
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
		match := dbmateFileRE.FindStringSubmatch(entry.Name())
		if match == nil {
			continue // AccountForSource reports it by name
		}
		content, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read %q: %w", entry.Name(), err)
		}
		sections, err := readDbmateFile(entry.Name(), string(content))
		if err != nil {
			return nil, err
		}
		if !sections.found {
			// The name is a dbmate migration's and the content is not, which is
			// far more likely a migration missing its directive than a file
			// that was never one.
			result.decline(entry.Name(), "it has a dbmate migration's name but no -- migrate:up directive")
			continue
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid dbmate version in %q: %w", entry.Name(), err)
		}
		result.consume(entry.Name())
		if strings.TrimSpace(sections.up) == "" {
			return nil, fmt.Errorf("dbmate migration %q has an empty up section", entry.Name())
		}
		migrations = append(migrations, SourceMigration{
			Version: version,
			Name:    match[2],
			UpSQL:   sections.up,
			DownSQL: sections.down,
			// dbmate scopes transaction:false to one direction and so does
			// Ptah, so each side carries its own. Widening one direction's
			// option to both would take the transaction away from a
			// multi-statement direction that never asked, and a failure
			// partway through it would leave half the change behind.
			UpNoTransaction:   sections.upNoTransaction,
			DownNoTransaction: sections.downNoTransaction,
		})
	}
	if len(migrations) == 0 {
		return nil, fmt.Errorf("no dbmate migration files (<version>_<name>.sql with -- migrate:up) found")
	}
	result.Migrations = migrations
	return result, nil
}

// dbmateDirections is one dbmate file read apart: the SQL of each direction and
// whether that direction asked not to run inside a transaction. The four
// values travel together because the flag is meaningless without the SQL it
// applies to.
type dbmateDirections struct {
	// found reports that the file has a directive at all.
	found             bool
	up                string
	down              string
	upNoTransaction   bool
	downNoTransaction bool
}

// readDbmateFile reads a dbmate migration file as one up and one down script.
//
// A directive line is no part of the SQL, options included. What
// `transaction:false` says is carried in the result: it is how a dbmate author
// says a statement cannot run inside a transaction, which is what CREATE INDEX
// CONCURRENTLY and its relatives require.
//
// dbmate runs the up sections of a file with several in file order, and rolls
// them back last section first.
func readDbmateFile(file, content string) (dbmateDirections, error) {
	sections, err := dbmatesql.Split(content)
	if err != nil {
		return dbmateDirections{}, fmt.Errorf("dbmate migration %q %w", file, err)
	}
	read := dbmateDirections{found: len(sections) > 0}
	var ups, downs []string
	for _, section := range sections {
		switch section.Direction {
		case dbmatesql.Up:
			ups = append(ups, section.SQL)
			read.upNoTransaction = read.upNoTransaction || section.NoTransaction
		case dbmatesql.Down:
			downs = append(downs, section.SQL)
			read.downNoTransaction = read.downNoTransaction || section.NoTransaction
		}
	}
	slices.Reverse(downs)
	read.up, read.down = joinSourceSections(ups), joinSourceSections(downs)
	return read, nil
}

// joinSourceSections writes SQL texts the source tool ran one by one into one
// script. Each text that has another after it is closed, so its last statement
// does not take the next text in.
func joinSourceSections(sections []string) string {
	var written []string
	for _, section := range sections {
		if text := strings.TrimSpace(section); text != "" {
			written = append(written, text)
		}
	}
	for index := range max(len(written)-1, 0) {
		written[index] = sqlscript.Terminated("", written[index])
	}
	return strings.Join(written, "\n\n")
}
