package atlasmigrateimport

import (
	"cmp"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"ptah.run/internal/dbmatesql"
	"ptah.run/internal/goosesql"
	"ptah.run/internal/lexer"
	"ptah.run/internal/liquibaserun"
	"ptah.run/internal/sqlscript"
)

// ForeignRollbackError refuses a migration file of another tool, whose rollback
// the layout of the directory runs together with the migration.
type ForeignRollbackError struct {
	// File is the name of the file in the directory.
	File string
	// Tool is the layout the markers in the file belong to, and Layout the one
	// the directory is read in.
	Tool, Layout Format
}

func (e *ForeignRollbackError) Error() string {
	return fmt.Sprintf("migration file %s has the markers of %s, and the %s layout runs the rollback in it with the migration",
		e.File, e.Tool, e.Layout)
}

// CheckForeignRollbacks returns a [*ForeignRollbackError] when one of
// migrations, the files that layout runs, holds the rollback of another tool.
// To layout the markers of that tool are comments, so the migration runs and is
// undone at once.
//
// renamed maps a file the conversion named anew to its name in the directory.
func CheckForeignRollbacks(migrations fs.FS, renamed map[string]string, layout Format) error {
	entries, err := fs.ReadDir(migrations, ".")
	if err != nil {
		return fmt.Errorf("list migration directory: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || path.Ext(name) != ".sql" {
			continue
		}
		body, err := fs.ReadFile(migrations, name)
		if err != nil {
			return fmt.Errorf("read migration file %s: %w", name, err)
		}
		if tool := foreignRollback(name, string(body), layout); tool != "" {
			return &ForeignRollbackError{File: cmp.Or(renamed[name], name), Tool: tool, Layout: layout}
		}
	}
	return nil
}

// foreignRollback names the layout that separates a rollback from the migration
// in sql, where layout runs both. The reader of each tool says what a marker is.
//
// Liquibase writes the rollback in comments, which every layout skips, unless a
// comment inside the block ends the block early. golang-migrate and Flyway keep
// it in a file of its own.
func foreignRollback(name, sql string, layout Format) Format {
	marked := markedLines(sql)
	switch {
	case layout != FormatGoose && goosesql.HasSection(marked) && runsRollback(marked, gooseSections()):
		return FormatGoose
	case layout != FormatDBMate && dbmatesql.HasUp(marked) && runsRollback(marked, dbmateSection):
		return FormatDBMate
	case layout != FormatLiquibase && endsRollbackBlockEarly(name, sql):
		return FormatLiquibase
	default:
		return ""
	}
}

// markedSection is what a line of a migration file opens, as its tool reads it.
type markedSection int

const (
	// sameSection is a line that opens nothing.
	sameSection markedSection = iota
	upSection
	// downSection is also what a line opens that has the form of a marker and
	// is none. It may be a misspelled one, and the lines under it the rollback.
	downSection
)

// runsRollback reports whether sql holds a statement below a marker of a
// rollback. A project that moved to another layout can have left the markers of
// a migration that has none.
func runsRollback(sql string, opens func(line string) markedSection) bool {
	var rollback strings.Builder
	section := upSection
	for line := range strings.Lines(sql) {
		section = cmp.Or(opens(line), section)
		if section == downSection {
			rollback.WriteString(line)
		}
	}
	return !sqlscript.CommentOnly(rollback.String())
}

// gooseSections returns what each line of a Goose file opens, asked for one line
// after the other. In a StatementBegin block, a line that only resembles a marker
// is text of the statement.
func gooseSections() func(line string) markedSection {
	inBlock := false
	return func(line string) markedSection {
		annotation, err := goosesql.AnnotationOf(strings.TrimRight(line, "\r\n"))
		switch {
		case annotation == goosesql.StatementBegin || annotation == goosesql.StatementEnd:
			inBlock = annotation == goosesql.StatementBegin
			return sameSection
		case annotation == goosesql.Up:
			return upSection
		case annotation == goosesql.Down || err != nil && !inBlock:
			return downSection
		default:
			return sameSection
		}
	}
}

func dbmateSection(line string) markedSection {
	line = strings.TrimRight(line, "\r\n")
	direction, _, ok := dbmatesql.DirectiveOf(line)
	if !ok {
		direction, ok = dbmatesql.Resembled(line)
	}
	switch {
	case !ok:
		return sameSection
	case direction == dbmatesql.Up:
		return upSection
	default:
		return downSection
	}
}

// markedLines returns sql with every block comment and every string literal
// blanked, line breaks apart, so that a marker inside one is no marker. A comment
// that MySQL or MariaDB executes stays.
//
// Where a string ends depends on the server: 'C:\' is a whole one on PostgreSQL
// and an open one on MySQL. A text is blanked only where both readings agree, so
// that no reading hides the rollback of a real migration.
func markedLines(sql string) string {
	blanked := []byte(sql)
	standard := blankedText(sql, lexer.Options{StandardStrings: true})
	for i, hidden := range blankedText(sql, lexer.Options{}) {
		if hidden && standard[i] {
			blanked[i] = ' '
		}
	}
	return string(blanked)
}

// blankedText reports, for each byte of sql, whether it stands in a block
// comment or a string literal and is no line break.
func blankedText(sql string, options lexer.Options) []bool {
	hidden := make([]bool, len(sql))
	scanner := lexer.NewLexerWithOptions(sql, options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		text := sql[token.Start:token.End]
		executed := strings.HasPrefix(text, "/*!") || strings.HasPrefix(text, "/*M!")
		if token.Type != lexer.TokenString && (executed || !strings.HasPrefix(text, "/*")) {
			continue
		}
		for i := token.Start; i < token.End; i++ {
			hidden[i] = sql[i] != '\n' && sql[i] != '\r'
		}
	}
	return hidden
}

// endsRollbackBlockEarly reports whether sql is a Liquibase changelog with a
// rollback block that holds the end of a comment. Its header alone says nothing:
// an import can leave it in an Atlas file.
func endsRollbackBlockEarly(name, sql string) bool {
	if !liquibaseFormattedRe.MatchString(sql) {
		return false
	}
	changelog, err := liquibaserun.ReadFormattedSQL(name, sql)
	return err == nil && slices.ContainsFunc(changelog.Changesets, func(changeset liquibaserun.FormattedChangeset) bool {
		return changeset.Rollback.LeavesComment()
	})
}
