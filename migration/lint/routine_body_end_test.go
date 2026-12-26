package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/lint"
)

// untoldRoutineEndFile leaves untold where the body of its procedure ends, so
// SQL Server would take the CREATE TABLE into the procedure.
const untoldRoutineEndFile = "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\nCREATE TABLE t (id int PRIMARY KEY);\n"

// A SQL Server file that leaves untold where a routine's body ends is reported
// at the declaration after it, with the message `migrations up` refuses the
// file with. The notice that the body is not read is every routine's.
func TestRoutineBodyEndReportsTheFile(t *testing.T) {
	c := qt.New(t)

	findings := lintedFindings(c, map[string]string{"1_p.sql": untoldRoutineEndFile}, "sqlserver", lint.CompatibilityProfileNative)

	c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_p.sql:1 coverage/routine-body", "1_p.sql:2 correctness/syntax-error"})
	c.Assert(findings[1].Severity, qt.Equals, lint.SeverityError)
	c.Assert(findings[1].Message, qt.Equals, "line 2, column 1: cannot tell where the routine body ends: CREATE follows the END of a "+
		"block that is not the whole body, and no GO line follows. SQL Server reads it as part of the body; write GO where the body ends")
}

// A GO line on either side of the declaration states where the body ends.
// ptah-compat keeps the community binary's lint output, which has no such
// check.
func TestRoutineBodyEndLeavesTheFile(t *testing.T) {
	const routine, table = "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n", "CREATE TABLE t (id int PRIMARY KEY);\n"
	tests := []struct {
		name          string
		sql           string
		compatibility lint.CompatibilityProfile
	}{
		{name: "GO before the table", sql: routine + "GO\n" + table, compatibility: lint.CompatibilityProfileNative},
		{name: "GO after the table", sql: routine + table + "GO\n", compatibility: lint.CompatibilityProfileNative},
		{name: "the Atlas profile", sql: untoldRoutineEndFile, compatibility: lint.CompatibilityProfileAtlas},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := lintedFindings(c, map[string]string{"1_p.sql": test.sql}, "sqlserver", test.compatibility)

			c.Assert(locatedRules(findings), qt.DeepEquals, []string{"1_p.sql:1 coverage/routine-body"})
		})
	}
}
