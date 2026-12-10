package chcompare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// stockReplicaDefaults are default_replica_path and default_replica_name as a
// server that leaves them alone reports them, measured on 24.10 and 26.11.
var stockReplicaDefaults = chschema.ReplicaDefaults{Path: "/clickhouse/tables/{uuid}/{shard}", Name: "{replica}"}

// configuredReplicaDefaults are the defaults of a server configured with
// /clickhouse/tables/{shard}/{database}/{table} and {replica}_x, as the
// reader records them for table app.events.
var configuredReplicaDefaults = chschema.ReplicaDefaults{Path: "/clickhouse/tables/{shard}/app/events", Name: "{replica}_x"}

// A Replicated engine declared without its Keeper path and replica name is the
// table's engine when the table names the server's defaults: the server wrote
// them into the table's metadata when it created the table from that
// declaration. Every member of the family pairs the same way, with its own
// arguments after the two.
func TestTableComparison_BareReplicatedEngineMatchesServerDefaults(t *testing.T) {
	for _, test := range []struct {
		name, held, declared string
		defaults             chschema.ReplicaDefaults
	}{
		{name: "MergeTree", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "an empty argument list", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree()", defaults: stockReplicaDefaults},
		{name: "ReplacingMergeTree with a version", held: "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)", declared: "ReplicatedReplacingMergeTree(ver)", defaults: stockReplicaDefaults},
		{name: "ReplacingMergeTree with a deletion flag", held: "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver, is_deleted)", declared: "ReplicatedReplacingMergeTree(ver, is_deleted)", defaults: stockReplicaDefaults},
		{name: "SummingMergeTree", held: "ReplicatedSummingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedSummingMergeTree", defaults: stockReplicaDefaults},
		{name: "SummingMergeTree with columns", held: "ReplicatedSummingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', (a, b))", declared: "ReplicatedSummingMergeTree((a, b))", defaults: stockReplicaDefaults},
		{name: "AggregatingMergeTree", held: "ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedAggregatingMergeTree", defaults: stockReplicaDefaults},
		{name: "CollapsingMergeTree", held: "ReplicatedCollapsingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', sign)", declared: "ReplicatedCollapsingMergeTree(sign)", defaults: stockReplicaDefaults},
		{name: "VersionedCollapsingMergeTree", held: "ReplicatedVersionedCollapsingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', sign, ver)", declared: "ReplicatedVersionedCollapsingMergeTree(sign, ver)", defaults: stockReplicaDefaults},
		{name: "GraphiteMergeTree with its rollup configuration", held: "ReplicatedGraphiteMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', 'graphite_rollup')", declared: "ReplicatedGraphiteMergeTree('graphite_rollup')", defaults: stockReplicaDefaults},
		{name: "the engine as the server reports it", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", defaults: stockReplicaDefaults},
		{name: "a server configured with other defaults", held: "ReplicatedMergeTree('/clickhouse/tables/{shard}/app/events', '{replica}_x')", declared: "ReplicatedMergeTree", defaults: configuredReplicaDefaults},
		{name: "a path with an escaped quote", held: `ReplicatedMergeTree('/clickhouse/tables/o\'brien', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/o'brien", Name: "{replica}"}},
		{name: "a path with hexadecimal escapes", held: `ReplicatedMergeTree('/clickhouse/tables/\x7Buuid\x7d/{shard}', '{replica}')`, declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "a path with escaped slashes and an escaped N", held: `ReplicatedMergeTree('\/clickhouse\/tables/{uuid}\N/{shard}', '{replica}')`, declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "a path where the server keeps the backslash", held: `ReplicatedMergeTree('/clickhouse/tables/\%/{shard}', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: `/clickhouse/tables/\%/{shard}`, Name: "{replica}"}},
		{name: "a path with control character escapes", held: `ReplicatedMergeTree('/clickhouse/tables/\a\b\e\f\n\r\t\v', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/\a\b\x1b\f\n\r\t\v", Name: "{replica}"}},
		{name: "a path with an escaped equals sign", held: `ReplicatedMergeTree('/clickhouse/tables/a\=b', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/a=b", Name: "{replica}"}},
		{name: "a path where the server keeps the backslash before DEL", held: "ReplicatedMergeTree('/clickhouse/tables/a\\\x7f', '{replica}')", declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/a\\\x7f", Name: "{replica}"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := &chschema.ObservedTable{Engine: test.held, OrderBy: "id", PrimaryKey: "id", ReplicaDefaults: test.defaults}
			after := &chschema.ObservedTable{Engine: test.declared, OrderBy: "id", PrimaryKey: "id"}
			result, err := comparisonRuntime().CompareFacets(t.Context(), tableRequest(before, after))
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
		})
	}
}

// A declaration that names a path or replica other than the table's is a
// change, and so is a bare declaration where the table's path or replica is
// not the server's default, or where the read recorded no defaults to decide
// with.
func TestTableComparison_ReplicatedEngineOutsideServerDefaultsChanges(t *testing.T) {
	for _, test := range []struct {
		name, held, declared string
		defaults             chschema.ReplicaDefaults
	}{
		{name: "another path", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree('/clickhouse/tables/custom/{shard}', '{replica}')", defaults: stockReplicaDefaults},
		{name: "another replica", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', 'r2')", defaults: stockReplicaDefaults},
		{name: "a table at another path", held: "ReplicatedMergeTree('/clickhouse/tables/custom/{shard}', '{replica}')", declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "a table under another replica name", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', 'r2')", declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "a server configured with other defaults", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree", defaults: configuredReplicaDefaults},
		{name: "no defaults recorded", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedMergeTree"},
		{name: "another version column", held: "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)", declared: "ReplicatedReplacingMergeTree(version)", defaults: stockReplicaDefaults},
		{name: "a version column the table lacks", held: "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedReplacingMergeTree(ver)", defaults: stockReplicaDefaults},
		{name: "another family member", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "ReplicatedReplacingMergeTree", defaults: stockReplicaDefaults},
		{name: "another rollup configuration", held: "ReplicatedGraphiteMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', 'graphite_rollup')", declared: "ReplicatedGraphiteMergeTree('other_rollup')", defaults: stockReplicaDefaults},
		{name: "an engine that is not replicated", held: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')", declared: "MergeTree", defaults: stockReplicaDefaults},
		{name: "an escaped letter that names a control character", held: `ReplicatedMergeTree('/clickhouse/tables/\b', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/b", Name: "{replica}"}},
		{name: "an escape the server keeps the backslash of", held: `ReplicatedMergeTree('/clickhouse/tables/\{uuid}/{shard}', '{replica}')`, declared: "ReplicatedMergeTree", defaults: stockReplicaDefaults},
		{name: "a hexadecimal escape without two digits", held: `ReplicatedMergeTree('/clickhouse/tables/\x7/{shard}', '{replica}')`, declared: "ReplicatedMergeTree", defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/x7/{shard}", Name: "{replica}"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := &chschema.ObservedTable{Engine: test.held, OrderBy: "id", PrimaryKey: "id", ReplicaDefaults: test.defaults}
			after := &chschema.ObservedTable{Engine: test.declared, OrderBy: "id", PrimaryKey: "id"}
			result, err := comparisonRuntime().CompareFacets(t.Context(), tableRequest(before, after))
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Change.Value.(*chdiff.Table).Before, qt.DeepEquals, before)
		})
	}
}
