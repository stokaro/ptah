package generator

// SQL and the artifacts around it: the up and down bodies, the directives that
// go above them, and the safety report beside them.

import (
	"bytes"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/migrationwrite"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/sqlscript"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/safety"
)

func renderSafetyReport(
	upFile, format string,
	assessments []safety.StatementAssessment,
) (string, []byte, error) {
	var contents bytes.Buffer
	var reportFile string
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "html":
		reportFile = strings.TrimSuffix(upFile, ".up.sql") + ".safety.html"
		if err := safety.RenderHTML(&contents, assessments); err != nil {
			return "", nil, err
		}
	case "json":
		reportFile = strings.TrimSuffix(upFile, ".up.sql") + ".safety.json"
		if err := safety.RenderJSON(&contents, assessments); err != nil {
			return "", nil, err
		}
	default:
		return "", nil, fmt.Errorf("unsupported safety report format %q", format)
	}
	return reportFile, contents.Bytes(), nil
}

// hasActualSQLStatements checks if the statements contain actual SQL operations (not just comments)
func hasActualSQLStatements(statements []string) bool {
	return slices.ContainsFunc(statements, func(statement string) bool {
		return !sqlscript.CommentOnly(statement)
	})
}

// joinScriptStatements writes statements as the body of a migration file of
// dialect, one after another, each executable statement ended with a
// semicolon and, on SQL Server, with GO. A statement that is only comments --
// a planner's note with nothing to run after it -- gets neither; see
// [sqlscript.StatementEnd].
func joinScriptStatements(statements []string, dialect string) string {
	var script strings.Builder
	for i, statement := range statements {
		if i > 0 {
			script.WriteString("\n")
		}
		script.WriteString(statement)
		script.WriteString(sqlscript.StatementEnd(dialect, statement))
	}
	return script.String()
}

type generatedDirectiveOptions struct {
	// skipTimeouts leaves the generated timeouts off a file that runs outside a
	// transaction. Such a file holds a concurrent index build or a constraint
	// validation, which runs as long as the table is large under a lock that
	// blocks no reader or writer: the generated 30s statement timeout would
	// cancel it on a large table, and the 3s lock timeout stops a concurrent
	// build that waits on a write transaction, leaving an invalid index. A run
	// that wants the bound sets it with --lock-timeout.
	skipTimeouts bool
	// indexesOnNewTables exempts a build on a table created in the same file.
	indexesOnNewTables bool
	// preamble is written after the header, before the first statement, and
	// ends with a line break: the checks a statement of the file needs read
	// before it runs.
	preamble string
}

// preambleBlock is the preamble followed by the blank line that separates it
// from the statements, or nothing without one.
func (opts generatedDirectiveOptions) preambleBlock() string {
	if opts.preamble == "" {
		return ""
	}
	return opts.preamble + "\n"
}

func withGeneratedTimeoutDirectivesForOptions(sql, dialect string, opts generatedDirectiveOptions) string {
	if opts.skipTimeouts {
		return sql
	}
	if !opts.indexesOnNewTables {
		return withGeneratedTimeoutDirectives(sql, dialect)
	}
	return timeoutDirectives(sql, dialect, true)
}

// withGeneratedTimeoutDirectives states the GeneratedTimeouts of the
// dialect's descriptor ([ptah.run/core/platform/descriptor.Dialect]) at the
// head of sql when one of its statements waits for a lock on a table. A
// dialect that states none, and a file whose statements wait for no table
// lock, are left as they are.
func withGeneratedTimeoutDirectives(sql, dialect string) string {
	return timeoutDirectives(sql, dialect, false)
}

func timeoutDirectives(sql, dialect string, indexesOnNewTables bool) string {
	body := sqlutil.StripComments(sql)
	indexWait := !indexesOnNewTables && indexBuild.MatchString(body)
	if !tableLockWaiter.MatchString(body) && !indexWait {
		return sql
	}
	described, _ := platform.Lookup(dialect)
	var directives string
	if timeout := described.GeneratedTimeouts.Lock; timeout != "" {
		directives += "-- +ptah lock_timeout=" + timeout + "\n"
	}
	if timeout := described.GeneratedTimeouts.Statement; timeout != "" && !indexWait {
		directives += "-- +ptah statement_timeout=" + timeout + "\n"
	}
	if directives == "" {
		return sql
	}
	separator := "\n\n"
	if before, after, ok := strings.Cut(sql, separator); ok {
		return before + "\n" + directives + "\n" + after
	}
	return directives + sql
}

// These statements can wait for an existing table's metadata lock.
// A blocking index build needs the lock limit, but the build itself can
// take longer than the ordinary statement timeout on a large table.
var indexBuild = regexp.MustCompile(`(?im)^\s*CREATE\s+(UNIQUE\s+|FULLTEXT\s+|SPATIAL\s+)?INDEX\b`)
var tableLockWaiter = regexp.MustCompile(
	`(?im)^\s*(ALTER\s+TABLE|LOCK\s+TABLES?|DROP\s+(TRIGGER|TABLE|INDEX)|CREATE\s+(OR\s+REPLACE\s+)?(DEFINER\s*=\s*\S+\s+)?TRIGGER)\b`,
)

func onlyNewTableIndexes(nodes []ast.Node) bool {
	created := make(map[string]bool)
	found := false
	for _, node := range nodes {
		switch n := node.(type) {
		case *ast.CreateTableNode:
			created[n.Name] = !n.IfNotExists
		case *ast.IndexNode:
			if !created[n.Table] {
				return false
			}
			found = true
		}
	}
	return found
}

func withNoTransactionDirective(sql string) string {
	if strings.TrimSpace(sql) == "" {
		return sql
	}
	if directive, ok := migrationfile.ParseDirectives(sql)[migrationfile.DirectiveNoTransaction]; ok && directive == "true" {
		return sql
	}
	return noTransactionDirectiveLine + "\n" + sql
}

// noTransactionDirectiveLine is the line [withNoTransactionDirective] puts
// first in a migration body.
const noTransactionDirectiveLine = "-- +ptah " + migrationfile.DirectiveNoTransaction

func renderMigrationArtifacts(
	outputDir, reportFormat string,
	specs []generatedMigrationSpec,
) ([]migrationwrite.PublicationArtifact, []MigrationFilePair, error) {
	artifacts := make([]migrationwrite.PublicationArtifact, 0, len(specs)*3)
	pairs := make([]MigrationFilePair, 0, len(specs))
	for _, spec := range specs {
		up, down := spec.files()
		pair := MigrationFilePair{
			UpFile:        filepath.Join(outputDir, up.Name),
			DownFile:      filepath.Join(outputDir, down.Name),
			Version:       spec.Version,
			NoTransaction: spec.NoTransaction,
		}
		artifacts = append(artifacts, up, down)
		if reportFormat != "" {
			reportName, reportContents, err := renderSafetyReport(
				up.Name,
				reportFormat,
				spec.Assessments,
			)
			if err != nil {
				return nil, nil, fmt.Errorf("error creating safety report: %w", err)
			}
			pair.ReportFile = filepath.Join(outputDir, reportName)
			artifacts = append(artifacts, migrationwrite.PublicationArtifact{
				Name:     reportName,
				Contents: reportContents,
			})
		}
		pairs = append(pairs, pair)
	}
	return artifacts, pairs, nil
}
