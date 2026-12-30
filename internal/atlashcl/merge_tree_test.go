package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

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
		{"assume", `table "t" {
 check "positive" {
 expr="n>0"
 assume=true
 }
 }`},
		{"definer", `view "v" {
 as="SELECT 1"
 definer="someone"
 }`},
		{"engine", `schema "main" {engine=Atomic}`},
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
