package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin/internal/dialects/postgres"
)

// TestRenderer_IndexKeyClauses_HappyPath writes the clauses of a key in the
// order PostgreSQL's grammar has them: the collation, the operator class, the
// direction and the NULLS ordering.
func TestRenderer_IndexKeyClauses_HappyPath(t *testing.T) {
	c := qt.New(t)
	r := postgres.NewWithCapabilities(capability.Postgres17(), platform.Postgres)

	got, err := r.Render(&ast.IndexNode{Name: "i", Table: "t", Parts: []ast.IndexPart{
		{Name: "a", Collation: "C", Operator: "text_pattern_ops", Desc: true, NullsOrder: ast.NullsOrderLast},
		{Expr: "lower(b)", Collation: `"app"."Mixed"`},
		{Name: "c", Operator: "extensions.gin_trgm_ops"},
	}})

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Equals, `CREATE INDEX "i" ON "t" ("a" COLLATE "C" text_pattern_ops DESC NULLS LAST, `+
		`(lower(b)) COLLATE "app"."Mixed", "c" extensions.gin_trgm_ops);`+"\n")
}

// TestRenderer_IndexSharding_HappyPath writes how YugabyteDB splits an index
// where the declaration says so. YugabyteDB 2026.1.2 hashes the first key
// without a word and takes several hashed keys in parentheses alone.
func TestRenderer_IndexSharding_HappyPath(t *testing.T) {
	hash, ordered := ast.IndexShardingHash, ast.IndexShardingRange
	tests := []struct {
		name  string
		parts []ast.IndexPart
		want  string
	}{
		{name: "nothing said", parts: []ast.IndexPart{{Name: "a"}, {Name: "b"}}, want: `("a", "b")`},
		{name: "a range key", parts: []ast.IndexPart{{Name: "a", Sharding: ordered}}, want: `("a" ASC)`},
		{name: "a hash key", parts: []ast.IndexPart{{Name: "a", Sharding: hash}, {Name: "b"}}, want: `("a" HASH, "b")`},
		{name: "a hash of an expression", parts: []ast.IndexPart{{Expr: "a + 1", Sharding: hash}}, want: `((a + 1) HASH)`},
		{name: "a hash of two keys", parts: []ast.IndexPart{{Name: "a"}, {Name: "b", Sharding: hash}, {Name: "c", Desc: true, Sharding: ordered}},
			want: `(("a", "b") HASH, "c" DESC)`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := postgres.NewWithCapabilities(capability.YugabyteDB25(), platform.YugabyteDB)

			got, err := r.Render(&ast.IndexNode{Name: "i", Table: "t", Parts: test.parts})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, `CREATE INDEX "i" ON "t" `+test.want+";\n")
		})
	}
}

// TestRenderer_IndexSharding_FailurePath refuses a hash the server has no
// syntax for, rather than write an index that is split another way.
func TestRenderer_IndexSharding_FailurePath(t *testing.T) {
	hash := ast.IndexShardingHash
	const together = ".*index i: YugabyteDB hashes the first keys of an index together.*"
	tests := []struct {
		name    string
		parts   []ast.IndexPart
		wantErr string
	}{
		{name: "after an ordered key", parts: []ast.IndexPart{{Name: "a", Sharding: ast.IndexShardingRange}, {Name: "b", Sharding: hash}}, wantErr: together},
		{name: "an expression beside a column", parts: []ast.IndexPart{{Expr: "a + 1", Sharding: hash}, {Name: "b", Sharding: hash}}, wantErr: together},
		{name: "with a direction", parts: []ast.IndexPart{{Name: "a", Sharding: hash, Desc: true}}, wantErr: `.*index i: the key "a" is a HASH key, which has no direction`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := postgres.NewWithCapabilities(capability.YugabyteDB25(), platform.YugabyteDB)

			got, err := r.Render(&ast.IndexNode{Name: "i", Table: "t", Parts: test.parts})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, "")
		})
	}
}
