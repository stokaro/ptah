package chsql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
)

// stockReplicaDefaults are the replica defaults of a server that leaves
// default_replica_path and default_replica_name as shipped.
var stockReplicaDefaults = chschema.ReplicaDefaults{Path: "/clickhouse/tables/{uuid}/{shard}", Name: "{replica}"}

// TestDeclaredEngine_WritesTheBareEngine pins the engine a declaration of a
// table writes when its Keeper path and replica name are the server's
// defaults: the bare engine, with every argument after the two as the server
// reported it. A Replicated database on 24.10 refuses the two spelled out.
func TestDeclaredEngine_WritesTheBareEngine(t *testing.T) {
	tests := []struct {
		name     string
		engine   string
		defaults chschema.ReplicaDefaults
		want     string
	}{
		{
			name:     "MergeTree",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
			defaults: stockReplicaDefaults,
			want:     "ReplicatedMergeTree",
		},
		{
			name:     "ReplacingMergeTree with a version",
			engine:   "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)",
			defaults: stockReplicaDefaults,
			want:     "ReplicatedReplacingMergeTree(ver)",
		},
		{
			name:     "arguments that hold commas and brackets",
			engine:   "ReplicatedSummingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', (a, b))",
			defaults: stockReplicaDefaults,
			want:     "ReplicatedSummingMergeTree((a, b))",
		},
		{
			name:     "two arguments after the replica",
			engine:   "ReplicatedVersionedCollapsingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', sign, ver)",
			defaults: stockReplicaDefaults,
			want:     "ReplicatedVersionedCollapsingMergeTree(sign, ver)",
		},
		{
			name:     "defaults with the database and table filled in",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/app/events/{shard}', '{replica}')",
			defaults: chschema.ReplicaDefaults{Path: "/clickhouse/tables/app/events/{shard}", Name: "{replica}"},
			want:     "ReplicatedMergeTree",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := chsql.DeclaredEngine(&chschema.ObservedTable{Engine: test.engine, ReplicaDefaults: test.defaults})
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestDeclaredEngine_KeepsTheEngineAsReported pins the engines a declaration
// writes as the server reports them: a path or replica the server would not
// give the table, which the bare engine would move, a table read without
// replica defaults, and an engine that is not replicated.
func TestDeclaredEngine_KeepsTheEngineAsReported(t *testing.T) {
	tests := []struct {
		name     string
		engine   string
		defaults chschema.ReplicaDefaults
	}{
		{
			name:     "a path of its own",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/elsewhere/{shard}', '{replica}')",
			defaults: stockReplicaDefaults,
		},
		{
			name:     "a replica name of its own",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', 'r2')",
			defaults: stockReplicaDefaults,
		},
		{
			name:   "no replica defaults read",
			engine: "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
		},
		{
			name:     "an engine that is not replicated",
			engine:   "ReplacingMergeTree(ver)",
			defaults: stockReplicaDefaults,
		},
		{
			name:     "the bare engine",
			engine:   "ReplicatedReplacingMergeTree(ver)",
			defaults: stockReplicaDefaults,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := chsql.DeclaredEngine(&chschema.ObservedTable{Engine: test.engine, ReplicaDefaults: test.defaults})
			c.Assert(got, qt.Equals, test.engine)
		})
	}
}

// TestSameEngine_StoredSpelling pins the engines the server stores in another
// spelling than the one written: 26.12 quotes the name Null, and 24.10 drops
// the parentheses around one column of SummingMergeTree. Two columns are a
// list, and another argument is another engine.
func TestSameEngine_StoredSpelling(t *testing.T) {
	tests := []struct {
		name, stored, written string
		want                  bool
	}{
		{name: "a quoted name", stored: "`Null`", written: "Null", want: true},
		{name: "one column in parentheses", stored: "SummingMergeTree(v)", written: "SummingMergeTree((v))", want: true},
		{name: "two columns", stored: "SummingMergeTree((v, n))", written: "SummingMergeTree((`v`, n))", want: true},
		{name: "two columns and two arguments", stored: "SummingMergeTree((v, n))", written: "SummingMergeTree(v, n)"},
		{name: "another column", stored: "SummingMergeTree(v)", written: "SummingMergeTree((n))"},
		{name: "another engine", stored: "`Null`", written: "Memory"},
		{name: "names stored as strings", stored: "Distributed('default', 'db', 't', cityHash64(id))", written: "Distributed(default, `db`, t, cityHash64(id))", want: true},
		{name: "a format stored as a string", stored: "File('CSV')", written: "File(CSV)", want: true},
		{name: "keywords stored as written", stored: "Join(ANY, LEFT, id)", written: "Join(ANY, LEFT, id)", want: true},
		{name: "another table", stored: "Distributed('default', 'db', 't')", written: "Distributed(default, db, u)"},
		{name: "a number and a string", stored: "Redis('h', 0)", written: "Redis('h', '0')"},
		{name: "the format of the file", stored: "S3('http://h/b/a.csv', 'key', 'secret', 'CSV')", written: "S3('http://h/b/a.csv', 'key', 'secret')", want: true},
		{name: "the format of a compressed file", stored: "URL('http://h/a.jsonl.gz', 'JSONEachRow')", written: "URL('http://h/a.jsonl.gz')", want: true},
		{name: "the format of a file read without a key", stored: "S3('http://h/b/a.tsv', 'NOSIGN', 'TSV')", written: "S3('http://h/b/a.tsv', NOSIGN)", want: true},
		{name: "a format left to the server", stored: "S3('http://h/b/a.csv', 'NOSIGN', 'CSV', 'gzip')", written: "S3('http://h/b/a.csv', NOSIGN, 'auto', 'gzip')", want: true},
		{name: "the format before the named arguments", stored: "S3('http://h/b/a.csv', 'CSV', access_key_id = 'key', format = 'CSV')", written: "S3('http://h/b/a.csv', access_key_id = 'key', format = 'CSV')", want: true},
		{name: "the format an argument names", stored: "S3('http://h/b/a.csv', 'key', 'secret', 'TSV', format = 'TSV')", written: "S3('http://h/b/a.csv', 'key', 'secret', format = 'TSV')", want: true},
		{name: "the format before the headers", stored: "URL('http://h/a.csv', 'CSV', headers('X' = 'y'))", written: "URL('http://h/a.csv', headers('X' = 'y'))", want: true},
		{name: "another address", stored: "S3('http://h/b/a.csv', 'NOSIGN', 'CSV')", written: "S3('http://h/b/b.csv', NOSIGN)"},
		{name: "another key", stored: "S3('http://h/b/a.csv', 'key', 'secret', 'CSV')", written: "S3('http://h/b/a.csv', 'other', 'secret')"},
		{name: "another named argument", stored: "S3('http://h/b/a.csv', 'CSV', access_key_id = 'key')", written: "S3('http://h/b/a.csv', access_key_id = 'other')"},
		{name: "a format the declaration adds", stored: "S3('http://h/b/a.csv', 'CSV')", written: "S3('http://h/b/a.csv', 'CSV', 'gzip')"},
		{name: "an argument of an engine that reads no file", stored: "Distributed('c', 'db', 't', rand())", written: "Distributed('c', 'db', 't')"},
		{name: "a column and a string of a MergeTree engine", stored: "ReplacingMergeTree('v')", written: "ReplacingMergeTree(v)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameEngine(&chschema.ObservedTable{Engine: test.stored}, test.written), qt.Equals, test.want)
			c.Assert(chsql.EngineUndecided(&chschema.ObservedTable{Engine: test.stored}, test.written), qt.Equals, "")
		})
	}
}

// TestEngineUndecided pins the engines that may differ and cannot be shown to.
// They are no change, and the reason holds no argument, which may be a secret.
func TestEngineUndecided(t *testing.T) {
	const computed = "the declaration computes an argument of the engine, and the server holds its value alone"
	const filled = "the engine holds an argument the declaration leaves to the server, and it is not the format the name of the file gives"
	for _, test := range []struct{ name, stored, written, want string }{
		{name: "an address the server evaluated", stored: "URL('http://h/a.csv', 'CSV')", written: "URL(concat('http://h/', 'a.csv'), 'CSV')", want: computed},
		{name: "a secret the server evaluated", stored: "MySQL('h', 'db', 't', 'u', 'pw')", written: "MySQL('h', 'db', 't', 'u', concat('p', 'w'))", want: computed},
		{name: "another format than the file's", stored: "URL('http://h/a.csv', 'TSV')", written: "URL('http://h/a.csv')", want: filled},
		{name: "a compression", stored: "URL('http://h/a.csv', 'CSV', 'gzip')", written: "URL('http://h/a.csv')", want: filled},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &chschema.ObservedTable{Engine: test.stored}
			c.Assert(chsql.EngineUndecided(current, test.written), qt.Equals, test.want)
			c.Assert(chsql.SameEngine(current, test.written), qt.IsFalse)
			c.Assert(chsql.SameTable(current, &chschema.ObservedTable{Engine: test.written}), qt.IsTrue)
			c.Assert(chsql.Changed(current, &chschema.ObservedTable{Engine: test.written, Settings: "a = 1"}), qt.DeepEquals, []chsql.Clause{chsql.Settings})
		})
	}
}

// TestSameTable_SettingsTheServerDoesNotPrint pins the settings of a table on
// S3, which 26.12 leaves out of system.tables: their absence is no change, and a
// value it prints is compared.
func TestSameTable_SettingsTheServerDoesNotPrint(t *testing.T) {
	tests := []struct {
		name, engine, stored, declared string
		want                           bool
	}{
		{name: "a setting left out on S3", engine: "S3('http://h/x', 'CSV')", declared: "s3_truncate_on_insert = 1", want: true},
		{name: "one left out and one printed on S3", engine: "S3('http://h/x', 'CSV')", stored: "input_format_allow_errors_num = 1", declared: "input_format_allow_errors_num = 1, s3_truncate_on_insert = 1", want: true},
		{name: "another value on S3", engine: "S3('http://h/x', 'CSV')", stored: "input_format_allow_errors_num = 1", declared: "input_format_allow_errors_num = 2"},
		{name: "a setting the declaration leaves out on S3", engine: "S3('http://h/x', 'CSV')", stored: "input_format_allow_errors_num = 1"},
		{name: "a setting left out on File", engine: "File('CSV')", declared: "engine_file_truncate_on_insert = 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			same := chsql.SameTable(&chschema.ObservedTable{Engine: test.engine, Settings: test.stored}, &chschema.ObservedTable{Engine: test.engine, Settings: test.declared})

			c.Assert(same, qt.Equals, test.want)
		})
	}
}

func TestSameEngine_Shared(t *testing.T) {
	const paths = "('/clickhouse/tables/{uuid}/{shard}', '{replica}')"
	for _, tc := range []struct {
		observed, declared string
		same               bool
	}{
		{"SharedMergeTree", "MergeTree", true},
		{"SharedMergeTree" + paths, "MergeTree", true},
		{"SharedMergeTree" + paths, "ReplicatedMergeTree", true},
		{"SharedReplacingMergeTree(ver)", "ReplacingMergeTree(ver)", true},
		{"SharedReplacingMergeTree('/path','replica',ver)", "ReplicatedReplacingMergeTree(ver)", true},
		{"SharedReplacingMergeTree(ver)", "ReplacingMergeTree(v)", false},
		{"SharedMergeTree", "ReplacingMergeTree(ver)", false},
		{"SharedMergeTree" + paths, "ReplicatedMergeTree('/custom','name')", false},
		{"MergeTree", "SharedMergeTree", false},
	} {
		t.Run(tc.declared+"/"+tc.observed, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameEngine(&chschema.ObservedTable{Engine: tc.observed}, tc.declared), qt.Equals, tc.same)
		})
	}
}
