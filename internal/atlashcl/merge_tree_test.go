package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

func TestMergeTreeAtlasSettings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		compat bool
	}{{"native", false}, {"compat", true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.ParseWithOptions(c.Context(), []byte(`
 schema "main" {}
 table "t" {
 schema = schema.main
 engine = MergeTree
 ttl = sql("d + toIntervalMonth(3)")
 settings = {index_granularity=4096,storage_policy="hot"}
 column "id" { type = UInt64 }
 column "d" { type = Date }
 column "derived" {
   type = UInt64
   default_kind = MATERIALIZED
   default = sql("id + 1")
 }
 primary_key { columns = [column.id] }
 sort {
 on { expr="id" }
 on { expr="d" }
 }
 partition { columns=[column.d] }
 projection "p" { as="SELECT d, count() GROUP BY d" }
 index "i" {
 type="minmax"
 granularity=4
 on { expr="d" }
 }
 }`), "schema.hcl", atlashcl.Options{Dialect: "clickhouse", IgnoreUnknownNames: tc.compat, HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			stmts, err := builtin.GetOrderedCreateStatements(db, "clickhouse")
			c.Assert(err, qt.IsNil)
			sql := strings.Join(stmts, "\n")
			for _, want := range []string{"ORDER BY (id, d)", "PARTITION BY", "TTL d + toIntervalMonth(3)", "SETTINGS index_granularity = 4096", "storage_policy = 'hot'", "MATERIALIZED id + 1", "GRANULARITY 4", "PROJECTION `p` (SELECT d, count() GROUP BY d)"} {
				c.Assert(sql, qt.Contains, want)
			}
		})
	}
}

func TestMergeTreeAtlasRefusals(t *testing.T) {
	for _, tc := range []struct{ name, source string }{
		{"workload", `workload "job" {}`},
		{"resource", `resource "cpu" {}`},
		{"a name", `table "t" {
 check {
 expr="n>0"
 assume=true
 }
 }`},
		{"assume and enforced", `table "t" {
 check "positive" {
 expr="n>0"
 assume=true
 enforced=false
 }
 }`},
		{"assumptions = ", `table "t" {
 assumptions = ["positive"]
 }`},
		{"definer", `view "v" {
 as="SELECT 1"
 definer="someone"
 }`},
		{"granularity", `table "t" {
 index "i" {
 columns=[column.id]
 granularity=0
 }
 }`},
		{"sort", `table "t" {
 sort { columns=[] }
 }`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.ParseWithOptions(c.Context(), []byte(tc.source), "schema.hcl", atlashcl.Options{Dialect: "clickhouse", IgnoreUnknownNames: true, HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.ErrorMatches, "(?s).*"+tc.name+".*")
		})
	}
}

// A check block with assume = true declares an ASSUME constraint of the table
// and no CHECK, and `assumptions = []` states that the table has none.
func TestMergeTreeAssumptions(t *testing.T) {
	for _, tc := range []struct {
		name, dialect, source string
		want                  []schemaext.TableAssumption
		wantStated            bool
	}{
		{
			name: "a declared one", dialect: "clickhouse",
			source: `table "t" {
  check "positive" {
    expr   = "n > 0"
    assume = true
  }
}`,
			want: []schemaext.TableAssumption{{Name: "positive", Expression: "n > 0"}},
		},
		{
			name: "a document for no target",
			source: `table "t" {
  check "positive" {
    expr   = "n > 0"
    assume = true
  }
}`,
			want: []schemaext.TableAssumption{{Name: "positive", Expression: "n > 0"}},
		},
		{name: "a stated empty set", dialect: "clickhouse", source: `table "t" { assumptions = [] }`, wantStated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.ParseWithOptions(c.Context(), []byte(tc.source), "schema.hcl", atlashcl.Options{Dialect: tc.dialect, HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].Assumptions, qt.DeepEquals, tc.want)
			c.Assert(db.Tables[0].AssumptionsStated, qt.Equals, tc.wantStated)
			c.Assert(db.Constraints, qt.HasLen, 0)
		})
	}
}

// A schema block of a ClickHouse document keeps its engine, written as the bare
// name or as SQL.
func TestMergeTreeDatabaseEngine(t *testing.T) {
	c := qt.New(t)
	source := `schema "a" { engine = Atomic }
schema "b" { engine = sql("Lazy(60)") }
schema "c" {}
`
	db, err := atlashcl.ParseWithOptions(c.Context(), []byte(source), "schema.hcl", atlashcl.Options{Dialect: "clickhouse", HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "a", Engine: "Atomic"}, {Name: "b", Engine: "Lazy(60)"}, {Name: "c"}})
}
