package mysql_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// replacedJavaScriptFunction is a diff that changes the source of f, a
// function written in JavaScript.
func replacedJavaScriptFunction() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		FunctionsModified: []difftypes.FunctionDiff{{
			FunctionName: "f",
			Changes:      map[string]string{"body": "return x; -> return x + 1;"},
			Desired: schemamodel.Function{
				Name: "f", Parameters: "x int", Returns: "int", Volatility: "IMMUTABLE",
				Language: "javascript", Body: "return x + 1;",
			},
		}},
	}
}

// TestPlan_ReplacesAJavaScriptRoutineWhereTheTargetRunsIt replaces a function
// written in JavaScript. MySQL runs it, so the plan drops the function and
// creates it again in JavaScript. MariaDB runs no JavaScript, so the plan
// names the function and plans no DROP, which would delete a routine nothing
// creates again. The planner and the renderer read the same descriptor field.
func TestPlan_ReplacesAJavaScriptRoutineWhereTheTargetRunsIt(t *testing.T) {
	for _, test := range []struct {
		dialect string
		want    []string
	}{
		{
			dialect: "mysql",
			want: []string{
				"-- Replace function f: body\nDROP FUNCTION IF EXISTS `f`",
				"-- Modify function f: body\nCREATE FUNCTION `f`(x int) RETURNS int DETERMINISTIC LANGUAGE JAVASCRIPT AS 'return x + 1;'",
			},
		},
		{
			dialect: "mariadb",
			want: []string{
				"-- MARIADB: CREATE FUNCTION `f` declares language javascript, which this target does not run; skipped.\n" +
					"--   If this body is SQL, declare language=\"sql\" or no language.",
			},
		},
	} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planner.GenerateSchemaDiffSQLStatements(
				context.Background(), must.Must(builtin.New()), replacedJavaScriptFunction(), test.dialect,
			)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}
