package sqllint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

// batchFlowOf lints sql on dialect and returns the side-effect/batch-control-flow
// findings, each reduced to where it points and what it says.
func batchFlowOf(c *qt.C, sql, dialect string, disabled ...string) []sqllint.Finding {
	c.Helper()
	findings, err := sqllint.LintSource(c.Context(), sqllint.Source{Name: "guard.sql", SQL: sql}, sqllint.Options{
		SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: dialect, DisabledRules: disabled,
	})
	c.Assert(err, qt.IsNil)
	located := make([]sqllint.Finding, 0)
	for _, finding := range findings {
		if finding.Rule == sqllint.RuleBatchControlFlow {
			located = append(located, sqllint.Finding{
				Rule: finding.Rule, Severity: finding.Severity, File: finding.File,
				Line: finding.Line, Column: finding.Column, Dialect: finding.Dialect, Message: finding.Message,
			})
		}
	}
	return located
}

// TestLintSource_ReportsBatchControlFlow_HappyPath lints a SQL Server file
// whose guard RETURN Ptah sends apart from the statements it guards, and one
// whose GOTO names a label in another statement. Each finding points at the
// RETURN or GOTO word.
func TestLintSource_ReportsBatchControlFlow_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []sqllint.Finding
	}{
		{
			name: "a guard RETURN",
			sql:  "CREATE TABLE dbo.t (id int PRIMARY KEY);\nIF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\n",
			want: []sqllint.Finding{{
				Rule: sqllint.RuleBatchControlFlow, Severity: sqllint.SeverityWarning, File: "guard.sql", Line: 2, Column: 41,
				Dialect: platform.SQLServer,
				Message: "Ptah sends each statement of a SQL Server batch on its own, so this RETURN ends only its own statement " +
					"and the statements after it still run; put the RETURN and the statements it guards in one BEGIN ... END block, " +
					"which the server compiles as one batch, so a statement that reads a column the block adds runs through EXEC",
			}},
		},
		{
			name: "a GOTO and its label in two statements",
			sql:  "CREATE TABLE dbo.g (v int PRIMARY KEY);\n  GOTO done;\nINSERT INTO dbo.g VALUES (1);\ndone:\nINSERT INTO dbo.g VALUES (2);\n",
			want: []sqllint.Finding{{
				Rule: sqllint.RuleBatchControlFlow, Severity: sqllint.SeverityWarning, File: "guard.sql", Line: 2, Column: 3,
				Dialect: platform.SQLServer,
				Message: "Ptah sends each statement of a SQL Server batch on its own, so this GOTO cannot reach the label done " +
					"in another statement and the server refuses it (Msg 133); put the GOTO and its label in one BEGIN ... END block",
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := batchFlowOf(c, test.sql, platform.SQLServer)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLintSource_ReportsBatchControlFlow_FailurePath lints files the rule
// leaves alone: the guarded statements in one block, the same guard on a
// dialect whose text is not T-SQL, and the rule disabled by name and by its
// category.
func TestLintSource_ReportsBatchControlFlow_FailurePath(t *testing.T) {
	guard := "CREATE TABLE dbo.t (id int PRIMARY KEY);\nIF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\n"
	tests := []struct {
		name     string
		sql      string
		dialect  string
		disabled []string
	}{
		{
			name: "the guarded statements in one block",
			sql: "CREATE TABLE dbo.t (id int PRIMARY KEY);\nBEGIN\n  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n" +
				"  ALTER TABLE dbo.t ADD c int;\nEND;\n",
			dialect: platform.SQLServer,
		},
		{name: "a dialect whose text is not T-SQL", sql: guard, dialect: platform.Postgres},
		{name: "the rule disabled", sql: guard, dialect: platform.SQLServer, disabled: []string{sqllint.RuleBatchControlFlow}},
		{name: "the category disabled", sql: guard, dialect: platform.SQLServer, disabled: []string{"side-effect"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := batchFlowOf(c, test.sql, test.dialect, test.disabled...)

			c.Assert(got, qt.DeepEquals, make([]sqllint.Finding, 0))
		})
	}
}
