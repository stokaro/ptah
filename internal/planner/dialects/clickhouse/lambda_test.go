package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestClickHouseSQLFunctionPlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.Read([]byte(`
CREATE FUNCTION plus_one AS (x) -> x + 1;
CREATE TABLE t (id UInt32, n UInt32 DEFAULT plus_one(id)) ENGINE = MergeTree ORDER BY id;
CREATE VIEW v AS SELECT plus_one(id) AS n FROM t;`), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, platform.ClickHouse, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.HasLen, 3)
	c.Assert(plan[0], qt.Contains, "CREATE FUNCTION `plus_one` AS (x) -> x + 1")
	c.Assert(plan[1], qt.Contains, "CREATE TABLE")
	c.Assert(plan[2], qt.Contains, "CREATE VIEW")
}
func TestClickHouseHCLFunctionPlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(`function "plus_one" { as = "(x) -> x + 1" }`), "schema.hcl", atlashcl.Options{Dialect: platform.ClickHouse, HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{Functions: []catalog.Function{{Name: "plus_one", Body: "x -> (x + 1)"}, {Name: "unmanaged", Body: "x -> x"}}}
	info := catalog.ServerInfo{Dialect: platform.ClickHouse, WholeServer: true}
	same, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current, info, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(same.HasChanges(), qt.IsFalse)
	current.Functions[0].Body = "x -> x + 2"
	changed, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current, info, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, changed, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.DeepEquals, []string{"CREATE OR REPLACE FUNCTION `plus_one` AS (x) -> x + 1"})
}
