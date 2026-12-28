package lint_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

func TestAnalyzeFS_CancellationDuringRuleStopsAnalysis(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()

	calls := 0
	stop := lint.Rule{Name: "design/stop", Title: "stop", Severity: lint.SeverityWarning, CheckStatement: func(*lint.Statement) (bool, string) {
		calls++
		cancel()
		return false, ""
	}}
	_, err := lint.AnalyzeFS(ctx, builtintest.Runtime(), fixture(map[string]string{
		"1_setup.sql": "CREATE TABLE a (id int); CREATE TABLE b (id int);",
	}), lint.Options{Dialect: "postgres", DirFormat: migrationfile.DirFormatAtlas, ExtraRules: []lint.Rule{stop}})
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(calls, qt.Equals, 1)
}

// BenchmarkAnalyzeFSRepeatedStatements measures how analysis grows as a file
// doubles. The fixtures exercise lookups across statements of the same file.
func BenchmarkAnalyzeFSRepeatedStatements(b *testing.B) {
	for _, tt := range []struct {
		name, statement string
		opts            lint.Options
	}{
		{name: "drops", statement: "ALTER TABLE t%[1]d DROP CONSTRAINT c%[1]d;\n", opts: lint.Options{Dialect: "postgres"}},
		{name: "plain", statement: "CREATE TABLE t%[1]d (id bigint PRIMARY KEY, email text, name text, created_at timestamptz, c1 int, c2 int, c3 int, c4 int);\nCREATE UNIQUE INDEX u%[1]d ON t%[1]d (email);\n", opts: lint.Options{Dialect: "postgres"}},
		{name: "conditional", statement: "CREATE TABLE IF NOT EXISTS t%[1]d (id bigint PRIMARY KEY, email text, name text, created_at timestamptz, c1 int, c2 int, c3 int, c4 int);\nCREATE UNIQUE INDEX IF NOT EXISTS u%[1]d ON t%[1]d (email);\n", opts: lint.Options{Dialect: "postgres"}},
		{name: "conditionalBaseline", statement: "CREATE TABLE IF NOT EXISTS t%[1]d (id bigint PRIMARY KEY, email text, name text, created_at timestamptz, c1 int, c2 int, c3 int, c4 int);\nCREATE UNIQUE INDEX IF NOT EXISTS u%[1]d ON t%[1]d (email);\n", opts: lint.Options{Dialect: "postgres", Baseline: accountsAt2()}},
		{name: "modifies", statement: "ALTER TABLE orders MODIFY note VARCHAR(10) COMMENT 'c%d';\n", opts: lint.Options{Dialect: "mysql", Baseline: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "latin1", "latin1")}}},
	} {
		for _, size := range []int{125, 250, 500} {
			b.Run(fmt.Sprintf("%s/%d", tt.name, size), func(b *testing.B) {
				var sql strings.Builder
				for i := range size {
					fmt.Fprintf(&sql, tt.statement, i)
				}
				fsys := fixture(map[string]string{"2_change.sql": sql.String()})
				runtime := builtintest.Runtime()
				opts := tt.opts
				opts.DirFormat = migrationfile.DirFormatAtlas
				for b.Loop() {
					if _, err := lint.AnalyzeFS(b.Context(), runtime, fsys, opts); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
