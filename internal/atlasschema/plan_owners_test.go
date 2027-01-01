package atlasschema_test

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
	"ptah.run/internal/builtintest"
)

// readPlanDocument reads a plan file, its statements judged by the bundled
// runtime's owners.
func readPlanDocument(c *qt.C, path string) (atlasschema.PlanFile, atlasschema.PlanFormat, error) {
	c.Helper()
	return atlasschema.ReadPlanDocument(c.Context(), builtintest.Runtime(), path)
}

// withStatements is plan with the statements of sqlText, judged by the
// bundled runtime's owners.
func withStatements(c *qt.C, plan atlasschema.PlanFile, sqlText string) atlasschema.PlanFile {
	c.Helper()
	edited, err := plan.WithStatementsFromSQL(c.Context(), builtintest.Runtime(), sqlText)
	c.Assert(err, qt.IsNil)
	return edited
}

// withDirectives is plan with a directive header, its statements judged by
// the bundled runtime's owners.
func withDirectives(c *qt.C, plan atlasschema.PlanFile, directives []atlasschema.PlanDirective) atlasschema.PlanFile {
	c.Helper()
	decorated, err := plan.WithDirectiveHeader(c.Context(), builtintest.Runtime(), directives)
	c.Assert(err, qt.IsNil)
	return decorated
}
