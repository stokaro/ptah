package atlasmigrateimport

import (
	"slices"
	"strings"

	"ptah.run/internal/dbmatesql"
	"ptah.run/internal/goosesql"
	"ptah.run/internal/liquibaserun"
)

// ForeignRollback names the layout whose markers separate a rollback in sql,
// and the marker, for SQL that layout would run whole. It returns "" for SQL
// that holds no rollback of another tool.
//
// The reader of each tool says what a marker is. To every other layout such a
// line is a comment, so the rollback below it runs with the migration:
//
//   - goose and dbmate mark both parts of a file, and a file with their marker
//     is a file of theirs whether or not it has a rollback;
//   - Liquibase writes the rollback in comments, which another layout skips as
//     well, unless a comment inside the block ends the block early. Only that
//     rollback runs, so its header alone says nothing: `migrate import` can
//     leave it in an Atlas file.
//
// The other layouts keep a rollback in a file of its own, which has no marker.
func ForeignRollback(name, sql string, layout Format) (foreign Format, marker string) {
	switch {
	case layout != FormatGoose && goosesql.HasSection(sql):
		return FormatGoose, "-- +goose Up"
	case layout != FormatDBMate && dbmatesql.HasUp(sql):
		return FormatDBMate, "-- migrate:up"
	case layout != FormatLiquibase && endsRollbackBlockEarly(name, sql):
		return FormatLiquibase, "/* liquibase rollback"
	default:
		return "", ""
	}
}

// endsRollbackBlockEarly reports whether sql is a Liquibase changelog with a
// rollback that holds the end of a comment.
func endsRollbackBlockEarly(name, sql string) bool {
	if !liquibaseFormattedRe.MatchString(sql) {
		return false
	}
	changelog, err := liquibaserun.ReadFormattedSQL(name, sql)
	return err == nil && slices.ContainsFunc(changelog.Changesets, func(changeset liquibaserun.FormattedChangeset) bool {
		return strings.Contains(changeset.Rollback.Text(), "*/")
	})
}
