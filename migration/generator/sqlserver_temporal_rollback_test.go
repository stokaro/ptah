package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

func TestPlanBidirectionalSchemaDiff_SQLServerTemporalRollback(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const ddl = "CREATE TABLE dbo.price (id int NOT NULL PRIMARY KEY, vf datetime2 GENERATED ALWAYS AS ROW START NOT NULL, vt datetime2 GENERATED ALWAYS AS ROW END NOT NULL, PERIOD FOR SYSTEM_TIME (vf,vt)) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.price_history));"
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(ddl), platform.SQLServer, nil, sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{}
	caps := capability.SQLServer2022()
	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), &desired, current, catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps})

	c.Assert(err, qt.ErrorMatches, `.*cannot drop system-versioned table dbo\.price and its history implicitly.*`)
	c.Assert(plan, qt.IsNil)
}
