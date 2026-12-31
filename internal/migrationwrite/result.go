package migrationwrite

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"ptah.run/internal/atlasreport"
	"ptah.run/internal/fsnapshot"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/sqlscript"
	"ptah.run/migration/migrationfile"
)

const lockFileName = ".ptah-migrate-diff.lock"

// DiffResult describes the planned changes and any artifacts published or previewed.
type DiffResult struct {
	Synced bool
	// NotPlanned counts the differences the run left as they are, each named in
	// a warning, where it had nothing else to write. Synced is false then.
	NotPlanned int
	SQL        string
	// PreviewFiles holds would-be artifacts for a structured dry run.
	PreviewFiles []PublicationArtifact
	// MigrationPaths lists every file written by this diff run, in apply order.
	// A plan that mixes transactional statements with concurrent index builds is
	// split into two files (see BuildMigrationFileContents), and a foreign layout
	// that carries its transaction mode beside the migration rather than inside
	// it contributes that file too -- Flyway's `<migration>.sql.conf` is the one
	// such sidecar today.
	MigrationPaths []string
	SumPath        string
}

// RenderMigrationDiffSQL formats statements for a migration plan.
func RenderMigrationDiffSQL(dialect string, statements []Statement, format FileFormat) (string, error) {
	changes := make([]atlasreport.SchemaChange, 0, len(statements))
	explaining := make([]int, 0, len(statements))
	for _, statement := range statements {
		changes = append(changes, atlasreport.SchemaChange{Cmd: endCommentLine(statement.SQL), Comment: statement.Change})
		explaining = append(explaining, statement.ExplainingLines)
	}
	report := atlasreport.NewSchemaDiff(atlasreport.SchemaDiffOptions{
		Dialect:           dialect,
		Changes:           changes,
		ExplainingLines:   explaining,
		CommentsAsWritten: format.Foreign,
		ForeignLayout:     format.Foreign,
	})
	var out bytes.Buffer
	if err := atlasreport.WriteMigrateDiff(&out, format.Template, report); err != nil {
		return "", err
	}
	return out.String(), nil
}

// endCommentLine is statement with a line break after it when it is only
// comments, such as a planner's note, or ends in a line comment, such as a view
// body written with a comment before its semicolon. A template that writes the
// statements on one line, such as `{{ range .Changes }}{{ .Cmd }}; {{ end }}`,
// would otherwise put the semicolon and the next statement inside the comment,
// where the server never runs them.
func endCommentLine(statement string) string {
	if strings.HasSuffix(statement, "\n") {
		return statement
	}
	if sqlscript.CommentOnly(statement) || sqlscript.EndsInLineComment(statement) {
		return statement + "\n"
	}
	return statement
}

// VerifyDirSum is the default recheck. It deliberately accepts a directory
// carrying no atlas.sum, because diffing into a directory that does not have
// one yet is how the first migration is created; a caller that needs the
// stricter rule -- an unhashed directory that already holds migrations is a
// checksum error -- supplies it through the migration diff options.
func VerifyDirSum(fsys fs.FS) error {
	result, err := migratesum.VerifyWithFormat(fsys, migrationfile.DirFormatAtlas)
	if errors.Is(err, migratesum.ErrSumFileMissing) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("migration directory checksum verification failed: %w", err)
	}
	if !result.OK() {
		return fmt.Errorf("migration directory checksum verification failed:\n%s", result.Describe())
	}
	return nil
}

// VerifyMigrationDirUnchanged checks that publication still targets the replayed snapshot.
func VerifyMigrationDirUnchanged(w *WriterDir, expected fsnapshot.Snapshot) error {
	fsys, err := w.FS()
	if err != nil {
		return err
	}
	current, err := migrationsnapshot.CaptureStable(fsys)
	if err != nil {
		return fmt.Errorf("recapture migration directory: %w", err)
	}
	if !expected.Equal(current) {
		return errors.New("migration directory changed during migrate diff planning")
	}
	return nil
}
