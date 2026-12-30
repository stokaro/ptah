package clickhouse_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const dictionarySource = "CREATE DICTIONARY dd (id UInt64, n String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(HASHED()) LIFETIME(300);"

func TestDictionaryPlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.Read([]byte("CREATE TABLE t (id UInt64, n String) ENGINE=MergeTree ORDER BY id;"+dictionarySource+"CREATE VIEW lookups AS SELECT dictGet('dd', 'n', id) AS n FROM t;"), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(desired.Dictionaries, qt.HasLen, 1)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, platform.ClickHouse, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.HasLen, 3)
	c.Assert(plan[0], qt.Contains, "CREATE TABLE")
	c.Assert(plan[1], qt.Contains, "CREATE DICTIONARY `dd`")
	c.Assert(plan[2], qt.Contains, "CREATE VIEW")
}

func TestDictionaryIndependentSourceRollback(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const sql = `CREATE TABLE t1 (id UInt64, n String) ENGINE=MergeTree ORDER BY id;
 CREATE TABLE t2 (id UInt64, n String) ENGINE=MergeTree ORDER BY id;
 CREATE DICTIONARY d1 (id UInt64, n String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't1')) LAYOUT(HASHED()) LIFETIME(300);
 CREATE DICTIONARY d2 (id UInt64, n String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't2')) LAYOUT(HASHED()) LIFETIME(300);`
	desired, _, err := sqlschema.Read([]byte(sql), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{}
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, current, platform.ClickHouse, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: platform.ClickHouse})
	c.Assert(err, qt.IsNil)
	up, err := builtin.RenderSQL(platform.ClickHouse, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	down, err := builtin.RenderSQL(platform.ClickHouse, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	for _, n := range []string{"1", "2"} {
		c.Check(up, qt.Matches, "(?s).*CREATE TABLE [^;]*`t"+n+"`.*CREATE DICTIONARY `d"+n+"`.*")
		c.Check(down, qt.Matches, "(?s).*DROP DICTIONARY `d"+n+"`.*DROP TABLE [^;]*`t"+n+"`.*")
	}
}

func TestDictionaryPlanCatalog(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(`dictionary "dd" {
 attributes="id UInt64, n String"
 primary_key="id"
 source="CLICKHOUSE(TABLE 't')"
 layout="HASHED()"
 lifetime="300"
 }`), "schema.hcl", atlashcl.Options{Dialect: platform.ClickHouse, HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)
	observed, err := chdictionary.Parse(dictionarySource)
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{Dictionaries: []schemaext.Dictionary{observed}}
	same, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.ClickHouse, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(same.HasChanges(), qt.IsFalse)
	current.Dictionaries[0].Lifetime = "600"
	changed, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.ClickHouse, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(changed.HasChanges(), qt.IsTrue)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, changed, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.HasLen, 1)
	c.Assert(plan[0], qt.Contains, "CREATE OR REPLACE DICTIONARY")
}

func TestDictionaryRefusesCredential(t *testing.T) {
	c := qt.New(t)
	_, _, err := sqlschema.Read([]byte(strings.Replace(dictionarySource, "TABLE", "PASSWORD 'do-not-echo' TABLE", 1)), platform.ClickHouse)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "do-not-echo")
}
