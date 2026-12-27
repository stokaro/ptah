package lint_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// openCommentFile is a migration whose comment holds a glob: the /* of
// logs/*.csv opens a comment of its own, so the comment runs to the end of the
// file and the DROP TABLE after it is comment text the server never runs.
const openCommentFile = "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
	"/* load files logs/*.csv */\nDROP TABLE b;\n"

// lintedFindings lints a directory of files on dialect under the
// compatibility profile.
func lintedFindings(c *qt.C, files map[string]string, dialect string, compatibility lint.CompatibilityProfile) []lint.Finding {
	c.Helper()
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(files), lint.Options{
		Dialect:       dialect,
		Compatibility: compatibility,
	})
	c.Assert(err, qt.IsNil)
	return findings
}

// locatedRules is each finding as its file, line and rule.
func locatedRules(findings []lint.Finding) []string {
	located := make([]string, 0, len(findings))
	for _, finding := range findings {
		located = append(located, finding.File+":"+strconv.Itoa(finding.Line)+" "+finding.Rule)
	}
	return located
}

// A file that ends inside a block comment is reported where the comment
// begins, with the message `migrations up` refuses the file with, on every
// engine whose block comments nest. The DROP TABLE inside the comment is not
// reported: nothing runs it.
func TestOpenCommentReportsTheFile(t *testing.T) {
	for _, dialect := range []string{"clickhouse", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			findings := lintedFindings(c, map[string]string{"1_load.sql": openCommentFile}, dialect, lint.CompatibilityProfileNative)
			c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_load.sql:2 correctness/syntax-error"})
			c.Assert(findings[0].Severity, qt.Equals, lint.SeverityError)
			c.Assert(findings[0].Message, qt.Equals, "the script ends inside a block comment that begins at line 2, column 1: "+
				"each /* inside a block comment opens a comment that needs a */ of its own, so the statements after it are "+
				"comment text; close it, or take the /* out")
		})
	}
}

func TestOpenCommentReportsAnUnclosedFlatComment(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			findings := lintedFindings(c, map[string]string{
				"1_load.sql": "CREATE TABLE a (id int);\n/* missing closing delimiter\nCREATE TABLE b (id int);\n",
			}, dialect, lint.CompatibilityProfileNative)
			c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_load.sql:2 correctness/syntax-error"})
			c.Assert(findings[0].Severity, qt.Equals, lint.SeverityError)
		})
	}
}

// A line comment ends at a line feed alone on ClickHouse and MySQL, so in a
// file whose lines end in a carriage return alone the first line comment runs
// to the end of the file, and the finding names the carriage return.
func TestOpenCommentReportsACarriageReturnInALineComment(t *testing.T) {
	for _, dialect := range []string{"clickhouse", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			findings := lintedFindings(c, map[string]string{
				"1_load.sql": "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n-- drop the old one\rDROP TABLE b;\r",
			}, dialect, lint.CompatibilityProfileNative)
			c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_load.sql:2 correctness/syntax-error"})
			c.Assert(findings[0].Message, qt.Equals, "a line comment holds a carriage return that no line feed follows at line 2, "+
				"column 20: the server reads the text after it as part of the comment, up to the next line feed, so the statements "+
				"there do not run; end the line with a line feed")
		})
	}
}

// The comment closes at its first */ on MySQL, so the DROP TABLE after it is
// a statement the server runs, and the file does not end inside a comment.
// ptah-compat keeps the community binary's lint output, which has no such
// check.
func TestOpenCommentLeavesTheFile(t *testing.T) {
	for _, test := range []struct {
		name, dialect string
		compatibility lint.CompatibilityProfile
		want          []string
	}{
		{"a flat comment engine", "mysql", lint.CompatibilityProfileNative,
			[]string{"1_load.sql:3 destructive/drop-table", "1_load.sql:3 rollout/drop-table"}},
		{"the compatibility profile", "clickhouse", lint.CompatibilityProfileAtlas, make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			findings := lintedFindings(c, map[string]string{"1_load.sql": openCommentFile}, test.dialect, test.compatibility)
			c.Assert(locatedRules(findings), qt.DeepEquals, test.want)
		})
	}
}

// A ClickHouse block comment holds block comments, so the DROP TABLE inside
// one is comment text and the DROP TABLE after it is read.
func TestClickHouseNestedCommentHidesItsText(t *testing.T) {
	c := qt.New(t)
	findings := lintedFindings(c, map[string]string{
		"1_nested.sql": "/* a /* b */ DROP TABLE c; */\nDROP TABLE d;\n",
	}, "clickhouse", lint.CompatibilityProfileNative)
	c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_nested.sql:2 destructive/drop-table", "1_nested.sql:2 rollout/drop-table"})
	c.Assert(findings[0].Message, qt.Matches, `DROP TABLE permanently deletes table d .*`)
}
