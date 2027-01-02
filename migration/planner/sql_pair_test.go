package planner_test

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// planBetweenSQL is the plan that takes a database of the document held to the
// document desired, both written in the SQL of dialect, or the refusal of the
// comparison or the planner.
func planBetweenSQL(c *qt.C, dialect, held, desired string) ([]string, error) {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(text string) *schemamodel.Database {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte(text), dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil, qt.Commentf("%s", text))
		return &schema
	}
	current, err := goschematodb.ToDBSchema(c.Context(), read(held), dialect, runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(c.Context(), read(desired), current, dialect, runtime)
	if err != nil {
		return nil, err
	}
	return planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), runtime, diff, dialect,
		planext.Options{Capabilities: capability.ForDialect(dialect), Statements: planext.StatementStyleExact})
}
