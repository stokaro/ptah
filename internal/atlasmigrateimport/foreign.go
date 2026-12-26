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
	switch {
	case layout != FormatGoose && hasGooseRollback(sql):
		return FormatGoose
	case layout != FormatDBMate && hasDBMateRollback(sql):
		return FormatDBMate
	case layout != FormatLiquibase && endsRollbackBlockEarly(name, sql):
		return FormatLiquibase
	default:
		return ""
	}
}

// hasGooseRollback reports whether sql is a Goose migration with a statement to
// undo it. A project that moved to another layout can have left the markers of
// a migration without one. A file that Goose refuses may hold a rollback under a
// misspelled marker, so it counts as one with a rollback.
func hasGooseRollback(sql string) bool {
	if !goosesql.HasSection(sql) {
		return false
	}
	file, err := goosesql.Split(sql, goosesql.Options{SQLAboveUp: true, OpenBlock: true})
	return err != nil || !sqlscript.CommentOnly(file.Down)
}

// hasDBMateRollback is [hasGooseRollback] for dbmate.
func hasDBMateRollback(sql string) bool {
	if !dbmatesql.HasUp(sql) {
		return false
	}
	sections, err := dbmatesql.Split(sql)
	return err != nil || slices.ContainsFunc(sections, func(section dbmatesql.Section) bool {
		return section.Direction == dbmatesql.Down && !sqlscript.CommentOnly(section.SQL)
	})
}

// endsRollbackBlockEarly reports whether sql is a Liquibase changelog with a
// rollback that holds the end of a comment. Its header alone says nothing: an
// import can leave it in an Atlas file.
func endsRollbackBlockEarly(name, sql string) bool {
	if !liquibaseFormattedRe.MatchString(sql) {
		return false
	}
	changelog, err := liquibaserun.ReadFormattedSQL(name, sql)
	return err == nil && slices.ContainsFunc(changelog.Changesets, func(changeset liquibaserun.FormattedChangeset) bool {
		return strings.Contains(changeset.Rollback.Text(), "*/")
	})
}
