//go:build integration

package integration_test

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A program that reads a --format json document reads no standard error, so the
// warning about an exclude selector that matched nothing reaches it only
// through the document (stokaro/ptah#7593). These tests run the shipped ptah
// on the SQLite fixtures of ptah_yaml_exclude_e2e_test.go and read the list
// from each document beside the warning it repeats. The run document of
// `migrations up --check-drift --format json` is read on PostgreSQL by
// migrateup_drift_exclude_unmatched_e2e_test.go.

// unmatchedExcludeRow is one project file and one command line, with the
// selectors each document lists and the warning standard error carries.
type unmatchedExcludeRow struct {
	name     string
	project  string
	args     []string
	want     []string
	warnings []string
}

// comparisonUnmatchedRows are the rows of the verbs that compare the fixture's
// desired schema with its target. The fixture declares reporting_cache, which
// the target lacks, and the target holds external_audit, which the schema does
// not declare, so a selector for either matches on one side.
var comparisonUnmatchedRows = []unmatchedExcludeRow{
	{
		name:     "a selector the project file lists that matches nothing",
		project:  yamlExcludeUnmatched,
		want:     []string{"nosuch_table"},
		warnings: []string{`Warning: the exclude selection from ptah.yaml matched no objects: "nosuch_table".`},
	},
	{
		name:    "a selector of the project file and one of the flag that match nothing",
		project: "exclude: [nosuch_file, external_audit]\n",
		args:    []string{"--exclude", "nosuch_flag", "--exclude", "reporting_cache"},
		want:    []string{"nosuch_file", "nosuch_flag"},
		warnings: []string{`Warning: the exclude selection from ptah.yaml matched no objects: "nosuch_file"; ` +
			`the --exclude selection matched no objects: "nosuch_flag".`},
	},
	{
		name:    "selectors that all match",
		project: yamlExcludeBoth,
	},
}

// TestSchemaPlanJSONListsUnmatchedExclude_HappyPathE2E reads unmatched_exclude
// from the document `schema plan --format json` prints. The plan adds the column the
// target lacks in every row, so a row whose selectors all match is a plan with
// changes and no list.
func TestSchemaPlanJSONListsUnmatchedExclude_HappyPathE2E(t *testing.T) {
	for _, row := range comparisonUnmatchedRows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := writeYAMLExcludeFixture(c, row.project)

			got := fixture.run(c, nil, slices.Concat([]string{
				"schema", "plan", "--db-url", fixture.targetURL, "--schema-file", "schema.sql", "--dry-run", "--format=json",
			}, row.args)...)

			var document struct {
				Outcome          string   `json:"outcome"`
				UnmatchedExclude []string `json:"unmatched_exclude"`
			}
			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(json.Unmarshal([]byte(got.Stdout), &document), qt.IsNil, historyComment(got))
			c.Assert(document.Outcome, qt.Equals, "changes")
			c.Assert(document.UnmatchedExclude, qt.DeepEquals, row.want)
			c.Assert(stderrWarnings(got.Stderr), qt.DeepEquals, row.warnings, historyComment(got))
		})
	}
}

// TestSchemaDriftJSONListsUnmatchedExclude_HappyPathE2E reads
// unmatched_exclude from the report `schema drift --format json` prints. The
// column the target lacks is drift in every row, so each run exits 1 and the
// list does not change that.
func TestSchemaDriftJSONListsUnmatchedExclude_HappyPathE2E(t *testing.T) {
	for _, row := range comparisonUnmatchedRows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := writeYAMLExcludeFixture(c, row.project)

			got := fixture.run(c, nil, slices.Concat([]string{
				"schema", "drift", "--db-url", fixture.targetURL, "--schema-file", "schema.sql", "--format", "json",
			}, row.args)...)

			var report struct {
				Drift            bool     `json:"drift"`
				UnmatchedExclude []string `json:"unmatched_exclude"`
			}
			c.Assert(got.ExitCode, qt.Equals, 1, historyComment(got))
			c.Assert(json.Unmarshal([]byte(got.Stdout), &report), qt.IsNil, historyComment(got))
			c.Assert(report.Drift, qt.IsTrue)
			c.Assert(report.UnmatchedExclude, qt.DeepEquals, row.want)
			c.Assert(stderrWarnings(got.Stderr), qt.DeepEquals, row.warnings, historyComment(got))
		})
	}
}

// historyUnmatchedRows are the rows of a verb that compares the target with
// the schema its applied history produces, where external_audit is a table
// another tool created.
var historyUnmatchedRows = []unmatchedExcludeRow{
	{
		name:     "a selector the project file lists that matches nothing",
		project:  "exclude: [external_audit, nosuch_table]\n",
		want:     []string{"nosuch_table"},
		warnings: []string{`Warning: the exclude selection from ptah.yaml matched no objects: "nosuch_table".`},
	},
	{
		name:    "selectors that all match",
		project: yamlExcludeAudit,
	},
}

// TestMigrationsDriftJSONListsUnmatchedExclude_HappyPathE2E reads
// check.unmatched_exclude from the report `migrations drift --format json` prints,
// which carries the check in the shape the run document does.
func TestMigrationsDriftJSONListsUnmatchedExclude_HappyPathE2E(t *testing.T) {
	for _, row := range historyUnmatchedRows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := writeYAMLExcludeHistory(c, row.project)
			shadowURL := "sqlite://" + filepath.ToSlash(filepath.Join(fixture.dir, "shadow.db"))

			got := fixture.run(c, nil, "migrations", "drift", "--db-url", fixture.targetURL,
				"--migrations-dir", fixture.migrationsDir, "--shadow-db", shadowURL, "--format=json")

			var report struct {
				Check struct {
					Outcome          string   `json:"outcome"`
					UnmatchedExclude []string `json:"unmatched_exclude"`
				} `json:"check"`
			}
			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(json.Unmarshal([]byte(got.Stdout), &report), qt.IsNil, historyComment(got))
			c.Assert(report.Check.Outcome, qt.Equals, "clean")
			c.Assert(report.Check.UnmatchedExclude, qt.DeepEquals, row.want)
			c.Assert(stderrWarnings(got.Stderr), qt.DeepEquals, row.warnings, historyComment(got))
		})
	}
}
