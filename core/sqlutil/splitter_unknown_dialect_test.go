package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
)

// hashDelimiterScript sets a delimiter behind a `#` comment that holds an
// apostrophe. Read as an operator, the # leaves the apostrophe to open a string,
// which hides the directives.
const hashDelimiterScript = "SELECT 1; # it's\nDELIMITER //\nSELECT 2; SELECT 3//\nDELIMITER ;\nSELECT 4;\n"

// A name no registry knows splits a script as no name does.
func TestSplitStatementsWithCommentsForDialect_AnUnknownDialectSplitsAsNone(t *testing.T) {
	for _, script := range []string{
		hashDelimiterScript,
		"DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END//\nDELIMITER ;\nSELECT 2;\n",
		"-- atlas:delimiter \\n--- end\nSELECT 'a\\'b;c';\n--- end\nSELECT 2\n",
		"SELECT $tag$ a; b $tag$; SELECT [a;b]; SELECT 'it\\'s; one';\n",
	} {
		t.Run(script, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitStatementsWithCommentsForDialect(script, "nosuch")

			c.Assert(got, qt.DeepEquals, sqlutil.SplitStatementsWithCommentsForDialect(script, ""))
			c.Assert(got, qt.DeepEquals, sqlutil.SplitStatementsWithComments(script))
		})
	}
}

// The control: the script splits at its own delimiter, and the directives are in
// no statement.
func TestSplitStatementsWithCommentsForDialect_ReadsADelimiterBehindAHashComment(t *testing.T) {
	c := qt.New(t)

	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(hashDelimiterScript, "nosuch"), qt.DeepEquals,
		[]string{"SELECT 1", "# it's\nSELECT 2", "SELECT 3", "SELECT 4"})
}

// An engine whose provider declared its rules keeps them: one that lists no #
// comment reads the apostrophe as the start of a string.
func TestSplitStatementsWithCommentsForDialect_ADeclaredEngineKeepsItsRules(t *testing.T) {
	c := qt.New(t)
	release, err := dialectlexer.DeclareLexical("", descriptor.Lexical{}, "plain-splitter-engine")
	c.Assert(err, qt.IsNil)
	c.Cleanup(release)

	got := sqlutil.SplitStatementsWithCommentsForDialect(hashDelimiterScript, "plain-splitter-engine")

	c.Assert(got[1], qt.Contains, "DELIMITER //")
}
