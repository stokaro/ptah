package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// sequenceSQL renders one CREATE SEQUENCE.
func sequenceSQL(c *qt.C, build func(*ast.CreateSequenceNode)) string {
	c.Helper()
	node := ast.NewCreateSequence("s")
	build(node)
	sql, err := builtin.RenderSQL("oracle", node)
	c.Assert(err, qt.IsNil)
	return sql
}

// TestCreateSequence_WritesTheCacheSize pins the clause.
//
// sequenceOptions handled start, increment, minvalue, maxvalue and cycle and had
// no branch for cache, so a declared cache was never applied: Oracle used its
// own default of 20, the reader reported 20, and the comparator recorded
// `cache: 20 -> N` on every run against a change the plan could not make.
// Measured on Oracle 23, two consecutive dry runs planned the same modification
// (stokaro/ptah#2207).
//
// The function's own doc comment already recorded that Oracle accepts the clause
// -- `CREATE SEQUENCE s START WITH 5 INCREMENT BY 2 MAXVALUE 100 CACHE 5 CYCLE`
// was measured whole -- so the clause was known and simply not written.
func TestCreateSequence_WritesTheCacheSize(t *testing.T) {
	c := qt.New(t)

	sql := sequenceSQL(c, func(node *ast.CreateSequenceNode) { node.SetCache(42) })

	c.Assert(sql, qt.Contains, "CACHE 42")
}

// TestCreateSequence_LeavesAnUndeclaredCacheAlone is the control.
//
// A sequence that declares no cache must not gain one: Oracle's default is 20
// and writing it would put a number nobody chose into every rendered sequence.
func TestCreateSequence_LeavesAnUndeclaredCacheAlone(t *testing.T) {
	c := qt.New(t)

	sql := sequenceSQL(c, func(_ *ast.CreateSequenceNode) {})

	c.Assert(sql, qt.Not(qt.Contains), "CACHE")
}

// TestSequenceCache_HappyPath pins the spelling of a cache of 0. Oracle answers
// `CACHE 0` with ORA-04010 and stores NOCACHE as a CACHE_SIZE of 0, which is
// what a read reports and what `schema inspect` writes back, measured on 21.3
// and 23.26.3.
func TestSequenceCache_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{name: "create with a cache of 0", node: ast.NewCreateSequence("s").SetCache(0), want: "CREATE SEQUENCE s NOCACHE;"},
		{name: "create with a cache of 2", node: ast.NewCreateSequence("s").SetCache(2), want: "CREATE SEQUENCE s CACHE 2;"},
		{name: "alter to a cache of 0", node: ast.NewAlterSequence("s").SetCache(0), want: "ALTER SEQUENCE s NOCACHE;"},
		{name: "disable cycling", node: ast.NewAlterSequence("s").SetCycle(false), want: "ALTER SEQUENCE s NOCYCLE;"},
		{name: "disable cycling and change cache", node: ast.NewAlterSequence("s").SetCycle(false).SetCache(50), want: "ALTER SEQUENCE s CACHE 50 NOCYCLE;"},
		{name: "alter to a cache of 20", node: ast.NewAlterSequence("s").SetCache(20), want: "ALTER SEQUENCE s CACHE 20;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL("oracle", test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
		})
	}
}

// TestSequenceCache_FailurePath refuses a size Oracle has no statement for:
// `CACHE 1` and a negative size answer ORA-04010 as `CACHE 0` does.
func TestSequenceCache_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		node    ast.Node
		wantErr string
	}{
		{
			name:    "create with a cache of 1",
			node:    ast.NewCreateSequence("s").SetCache(1),
			wantErr: `.*sequence "s" declares a cache of 1: Oracle caches at least 2 values \(ORA-04010\).*`,
		},
		{
			name:    "alter to a negative cache",
			node:    ast.NewAlterSequence("s").SetCache(-1),
			wantErr: `.*sequence "s" declares a cache of -1: Oracle caches at least 2 values \(ORA-04010\).*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL("oracle", test.node)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
