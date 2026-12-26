package indexkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
)

// sameKey compares an index over one key, declared as part and reported as held.
func sameKey(part schemamodel.IndexPart, held catalog.IndexPart, unstated schemamodel.IndexUnstated) bool {
	part.Name, held.Name = "a", "a"
	return indexkey.SameKeys(
		schemamodel.Index{Parts: []schemamodel.IndexPart{part}, Unstated: unstated},
		catalog.Index{Parts: []catalog.IndexPart{held}},
		platform.YugabyteDB,
	)
}

func TestSameKeys_Collation(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		held     catalog.IndexPart
		unstated bool
		want     bool
	}{
		{name: "neither", want: true},
		{name: "the same", declared: "C", held: catalog.IndexPart{Collation: "C"}, want: true},
		{name: "another", declared: "C", held: catalog.IndexPart{Collation: "POSIX"}},
		{name: "added", declared: "C"},
		{name: "taken out", held: catalog.IndexPart{Collation: "C"}},
		{name: "the column's, stated", declared: "C", held: catalog.IndexPart{Collation: "C", CollationImplied: true}, want: true},
		{name: "the column's, unstated", held: catalog.IndexPart{Collation: "C", CollationImplied: true}, want: true},
		{name: "another than the column's", declared: "POSIX", held: catalog.IndexPart{Collation: "C", CollationImplied: true}},
		{name: "the default of the database, stated", declared: "default", want: true},
		{name: "the schema of the collations PostgreSQL ships", declared: `"pg_catalog"."C"`, held: catalog.IndexPart{Collation: "C"}, want: true},
		{name: "one name in another schema", declared: `"app"."C"`, held: catalog.IndexPart{Collation: "C"}},
		{name: "a bare name of a collation in a schema", declared: "mixed", held: catalog.IndexPart{Collation: `"app"."mixed"`}, want: true},
		{name: "a source with no place for it", held: catalog.IndexPart{Collation: "C"}, unstated: true, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := sameKey(schemamodel.IndexPart{Collation: test.declared}, test.held, schemamodel.IndexUnstated{Collations: test.unstated})
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestSameOperatorClass(t *testing.T) {
	tests := []struct {
		name, declared, reported string
		want                     bool
	}{
		{name: "neither", want: true},
		{name: "case", declared: "TEXT_PATTERN_OPS", reported: "text_pattern_ops", want: true},
		{name: "another class", declared: "text_ops", reported: "text_pattern_ops"},
		{name: "one side alone", declared: "text_ops"},
		{name: "a schema on the read alone", declared: "gin_trgm_ops", reported: "extensions.gin_trgm_ops", want: true},
		{name: "a schema on the declaration alone", declared: "extensions.gin_trgm_ops", reported: "gin_trgm_ops", want: true},
		{name: "two schemas", declared: "app.gin_trgm_ops", reported: "extensions.gin_trgm_ops"},
		{name: "quotes", declared: `"extensions"."gin_trgm_ops"`, reported: "extensions.gin_trgm_ops", want: true},
		{name: "the spacing of parameters", declared: "ext.gist_ops (siglen='64')", reported: "ext.gist_ops(siglen=64)", want: true},
		{name: "other parameters", declared: "gist_ops(siglen=32)", reported: "gist_ops(siglen=64)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(indexkey.SameOperatorClass(test.declared, test.reported, platform.Postgres), qt.Equals, test.want)
		})
	}
}

// TestSameKeys_Sharding compares how YugabyteDB splits an index with what the
// declaration says, where the reader reports what the server would have done by
// itself, and where no reader did.
func TestSameKeys_Sharding(t *testing.T) {
	hash := catalog.IndexPart{Sharding: "HASH", ShardingImplied: true}
	ordered := catalog.IndexPart{Sharding: "RANGE"}
	colocated := catalog.IndexPart{Sharding: "RANGE", ShardingImplied: true}
	tests := []struct {
		name     string
		declared schemamodel.IndexPart
		held     catalog.IndexPart
		unstated bool
		want     bool
	}{
		{name: "neither says", want: true},
		{name: "a hash by default", held: hash, want: true},
		{name: "HASH, and a hash by default", declared: schemamodel.IndexPart{Sharding: "HASH"}, held: hash, want: true},
		{name: "ASC, and a hash", declared: schemamodel.IndexPart{Sharding: "RANGE"}, held: hash},
		{name: "ASC, and a range", declared: schemamodel.IndexPart{Sharding: "RANGE"}, held: ordered, want: true},
		{name: "nothing, and a range somebody asked for", held: ordered},
		{name: "nothing, and a range in a colocated table", held: colocated, want: true},
		{name: "ASC, and a range in a colocated table", declared: schemamodel.IndexPart{Sharding: "RANGE"}, held: colocated, want: true},
		{name: "HASH, and nothing said by another file", declared: schemamodel.IndexPart{Sharding: "HASH"}, want: true},
		{name: "ASC, and nothing said by another file", declared: schemamodel.IndexPart{Sharding: "RANGE"}},
		{name: "DESC on both sides", declared: schemamodel.IndexPart{Desc: true}, held: catalog.IndexPart{Desc: true, Sharding: "RANGE"}, want: true},
		{name: "a NULLS ordering, which orders the key", declared: schemamodel.IndexPart{NullsOrder: "LAST"}, held: ordered, want: true},
		{name: "a NULLS ordering, and a hash", declared: schemamodel.IndexPart{NullsOrder: "LAST"}, held: hash},
		{name: "a source with no place for it", held: ordered, unstated: true, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sameKey(test.declared, test.held, schemamodel.IndexUnstated{Sharding: test.unstated}), qt.Equals, test.want)
		})
	}
}

// TestSameKeys_ALaterKey orders a key after the first unless it says HASH.
func TestSameKeys_ALaterKey(t *testing.T) {
	c := qt.New(t)
	held := catalog.Index{Parts: []catalog.IndexPart{
		{Name: "a", Sharding: "HASH", ShardingImplied: true}, {Name: "b", Sharding: "RANGE", ShardingImplied: true},
	}}
	declared := func(second string) schemamodel.Index {
		return schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: "a"}, {Name: "b", Sharding: second}}}
	}

	c.Assert(indexkey.SameKeys(declared(""), held, platform.YugabyteDB), qt.IsTrue)
	c.Assert(indexkey.SameKeys(declared("RANGE"), held, platform.YugabyteDB), qt.IsTrue)
	c.Assert(indexkey.SameKeys(declared("HASH"), held, platform.YugabyteDB), qt.IsFalse)
}
