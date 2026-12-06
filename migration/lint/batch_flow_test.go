package lint_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// batchFlowRule is the rule under test, spelled as a reader of the output
// sees it.
const batchFlowRule = "side-effect/batch-control-flow"

// batchFlowFindings lints a directory of fsys files on dialect under the
// compatibility profile, and returns each side-effect/batch-control-flow
// finding as its file, line and message.
func batchFlowFindings(c *qt.C, files map[string]string, dialect string, compatibility lint.CompatibilityProfile) []string {
	c.Helper()
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(files), lint.Options{
		Dialect:       dialect,
		Compatibility: compatibility,
	})
	c.Assert(err, qt.IsNil)
	located := make([]string, 0)
	for _, finding := range findings {
		if finding.Rule == batchFlowRule {
			located = append(located, finding.File+":"+strconv.Itoa(finding.Line)+" "+string(finding.Severity)+" "+finding.Message)
		}
	}
	return located
}

// guardReturn is the migration of stokaro/ptah#7066: a RETURN meant to skip
// the ALTER TABLE and the UPDATE after it when the column exists.
const guardReturn = "CREATE TABLE dbo.t (id int);\nINSERT INTO dbo.t (id) VALUES (1);\n" +
	"IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 0;\n"

// returnMessage and gotoMessage are what the rule says about each kind.
const (
	returnMessage = "Ptah sends each statement of a SQL Server batch on its own, so this RETURN ends only its own statement " +
		"and the statements after it still run; put the RETURN and the statements it guards in one BEGIN ... END block, " +
		"which the server compiles as one batch, so a statement that reads a column the block adds runs through EXEC"
	gotoMessage = "Ptah sends each statement of a SQL Server batch on its own, so this GOTO cannot reach the label done " +
		"in another statement and the server refuses it (Msg 133); put the GOTO and its label in one BEGIN ... END block"
)

// TestLintFS_ReportsBatchControlFlow_HappyPath lints SQL Server migrations
// whose RETURN or GOTO acts on one statement once the migrator sends the batch
// as pieces, in an up and in a down half, since the migrator sends both the
// same way. A header line before the SQL moves the reported line with it.
func TestLintFS_ReportsBatchControlFlow_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{
			name:  "a guard RETURN in an up file",
			files: map[string]string{"0000000001_guard.up.sql": guardReturn, "0000000001_guard.down.sql": "DROP TABLE dbo.t;\n"},
			want:  []string{"0000000001_guard.up.sql:3 warning " + returnMessage},
		},
		{
			name: "a GOTO in a down file",
			files: map[string]string{
				"0000000001_jump.up.sql":   "CREATE TABLE dbo.g (v int);\n",
				"0000000001_jump.down.sql": "GOTO done;\nDELETE FROM dbo.g;\ndone:\nDROP TABLE dbo.g;\n",
			},
			want: []string{"0000000001_jump.down.sql:1 warning " + gotoMessage},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := batchFlowFindings(c, test.files, "sqlserver", lint.CompatibilityProfileNative)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLintFS_ReportsBatchControlFlow_AtTheLineOfTheSource lints an Atlas
// txtar migration, whose SQL section starts on the fourth line of the file:
// the finding names the line of the RETURN in the file, not in the section.
func TestLintFS_ReportsBatchControlFlow_AtTheLineOfTheSource(t *testing.T) {
	c := qt.New(t)
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), routineFS("-- atlas:txtar\n\n-- migration.sql --\n"+guardReturn), lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "sqlserver",
	})
	c.Assert(err, qt.IsNil)
	located := make([]string, 0)
	for _, finding := range findings {
		located = append(located, finding.Rule+" "+finding.File+":"+strconv.Itoa(finding.Line))
	}

	c.Assert(located, qt.Contains, batchFlowRule+" 1_routine.sql:6")
}

// TestLintFS_ReportsBatchControlFlow_FailurePath lints migrations the rule
// leaves alone: the RETURN and the statements it guards in one block, a
// module body, a dialect whose text is not T-SQL, and the compatibility
// profile, which reports what the community binary reports and has no such
// check.
func TestLintFS_ReportsBatchControlFlow_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		up            string
		dialect       string
		compatibility lint.CompatibilityProfile
	}{
		{
			name: "the guarded statements in one block",
			up: "CREATE TABLE dbo.t (id int);\nBEGIN\n  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n" +
				"  ALTER TABLE dbo.t ADD c int;\n  EXEC(N'UPDATE dbo.t SET c = 0');\nEND;\n",
			dialect:       "sqlserver",
			compatibility: lint.CompatibilityProfileNative,
		},
		{
			name:          "a procedure body",
			up:            "CREATE PROCEDURE dbo.p AS\nBEGIN\n  IF 1 = 1 RETURN;\n  SELECT 1;\nEND;\nCREATE TABLE dbo.t (id int);\n",
			dialect:       "sqlserver",
			compatibility: lint.CompatibilityProfileNative,
		},
		{
			name:          "a dialect whose text is not T-SQL",
			up:            guardReturn,
			dialect:       "postgres",
			compatibility: lint.CompatibilityProfileNative,
		},
		{
			name: "a directive above the statement",
			up: "CREATE TABLE dbo.t (id int);\n-- ptah:nolint side-effect/batch-control-flow\n" +
				"IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\n",
			dialect:       "sqlserver",
			compatibility: lint.CompatibilityProfileNative,
		},
		{
			name: "a directive above the block",
			up: "CREATE TABLE dbo.t (id int);\n-- ptah:nolint side-effect\nIF OBJECT_ID(N'dbo.u') IS NOT NULL\nBEGIN\n" +
				"  PRINT N'skip';\n  RETURN;\nEND;\nCREATE TABLE dbo.u (id int);\n",
			dialect:       "sqlserver",
			compatibility: lint.CompatibilityProfileNative,
		},
		{
			name:          "the compatibility profile",
			up:            guardReturn,
			dialect:       "sqlserver",
			compatibility: lint.CompatibilityProfileAtlas,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			files := map[string]string{"0000000001_x.up.sql": test.up, "0000000001_x.down.sql": "SELECT 1;\n"}

			got := batchFlowFindings(c, files, test.dialect, test.compatibility)

			c.Assert(got, qt.DeepEquals, make([]string, 0))
		})
	}
}
