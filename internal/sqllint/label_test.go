package sqllint_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

// TestLintSource_ReportsATransactSQLLabelAsUnread lints a SQL Server file
// with a label. SQL Server has the statement and the parser reads no label,
// so the finding is coverage/unsupported-statement, as for the GOTO before it,
// and not correctness/syntax-error (stokaro/ptah#7079).
func TestLintSource_ReportsATransactSQLLabelAsUnread(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(c.Context(), sqllint.Source{
		Name: "label.sql",
		SQL:  "CREATE TABLE dbo.g (v int PRIMARY KEY);\nGOTO done;\ndone:\nSELECT 1;\n",
	}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.SQLServer})
	c.Assert(err, qt.IsNil)
	located := make([]string, 0, len(findings))
	for _, finding := range findings {
		located = append(located, finding.Rule+" "+finding.File+":"+strconv.Itoa(finding.Line))
	}

	c.Assert(located, qt.DeepEquals, []string{
		"coverage/unsupported-statement label.sql:2",
		"coverage/unsupported-statement label.sql:3",
		"side-effect/batch-control-flow label.sql:2",
	})
}
