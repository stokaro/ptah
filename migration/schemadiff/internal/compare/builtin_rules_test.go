package compare_test

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemacomparison"
	"ptah.run/internal/builtintest"
)

// builtinRules returns the comparison rules the built-in runtime registers for
// dialect, so a test of an engine's index or expression reading compares with
// the rules a comparison for that engine is given. An unnamed dialect has no
// target and gets no rules, as a comparison that names none does.
func builtinRules(c *qt.C, dialect string) schemacomparison.Rules {
	c.Helper()
	if dialect == "" {
		return schemacomparison.Rules{}
	}
	rules, err := builtintest.Runtime().ComparisonRules(dialect)
	c.Assert(err, qt.IsNil)
	return rules
}
