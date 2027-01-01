package schema_test

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
	"ptah.run/internal/builtintest"
)

// withDirectives is plan with a directive header, its statements judged by
// the bundled runtime's owners.
func withDirectives(c *qt.C, plan atlasschema.PlanFile, directives []atlasschema.PlanDirective) atlasschema.PlanFile {
	c.Helper()
	decorated, err := plan.WithDirectiveHeader(c.Context(), builtintest.Runtime(), directives)
	c.Assert(err, qt.IsNil)
	return decorated
}
