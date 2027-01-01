package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

func TestPlanBidirectionalSchemaDiff_SQLServerKeyClustering(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	options := sqlschema.Options{Owners: runtime.SQL(), Vocabulary: runtime.CoverageVocabulary()}
	const table = "CREATE TABLE u (id int NOT NULL, m int NOT NULL, "
	before, _, err := sqlschema.ReadWith(c.Context(), []byte(table+
		"CONSTRAINT u_pk PRIMARY KEY NONCLUSTERED (id), CONSTRAINT u_m UNIQUE CLUSTERED (m));"), platform.SQLServer, nil, options)
	c.Assert(err, qt.IsNil)
	after, _, err := sqlschema.ReadWith(c.Context(), []byte(table+
		"CONSTRAINT u_pk PRIMARY KEY (id));"), platform.SQLServer, nil, options)
	c.Assert(err, qt.IsNil)
	current := must.Must(goschematodb.ToDBSchema(c.Context(), &before, platform.SQLServer, runtime))
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), &after, current, platform.SQLServer, runtime))
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &after, CurrentSchema: current, Dialect: platform.SQLServer,
	})
	c.Assert(err, qt.IsNil)
	forward, err := builtin.RenderSQLWithCapabilities(platform.SQLServer, capability.SQLServer2022(), plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(forward, qt.Contains, "DROP CONSTRAINT IF EXISTS [u_m]")
	c.Assert(forward, qt.Not(qt.Contains), "[u_pk]")
	reverse, err := builtin.RenderSQLWithCapabilities(platform.SQLServer, capability.SQLServer2022(), plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(reverse, qt.Contains, "CONSTRAINT [u_m] UNIQUE CLUSTERED ([m])")
}
