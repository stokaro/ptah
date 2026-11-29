package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin/internal/dialects/postgres"
)

// A cache CockroachDB keeps per session renders as PER SESSION CACHE there,
// on CREATE and on ALTER. CockroachDB v26.4.1 takes CACHE n as the cache each
// node keeps, so CACHE n would rebuild the sequence with another scope, and an
// ALTER with it would change a cache that is not in effect. A session cache of
// 1 sets the node cache to 1 too, since the node cache takes effect once the
// session cache is 1. PostgreSQL and YugabyteDB know no scope and render
// CACHE.
func TestPostgreSQLRenderer_RendersTheCacheScope(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		caps       capability.Capabilities
		cache      int64
		perSession bool
		create     string
		alter      string
	}{
		{
			name: "cockroachdb per session", dialect: platform.CockroachDB, caps: capability.CockroachDB26(), cache: 5, perSession: true,
			create: `CREATE SEQUENCE "s" PER SESSION CACHE 5;`, alter: `ALTER SEQUENCE "s" PER SESSION CACHE 5;`,
		},
		{
			name: "cockroachdb per session cache of one", dialect: platform.CockroachDB, caps: capability.CockroachDB26(), cache: 1,
			perSession: true,
			create:     `CREATE SEQUENCE "s" PER SESSION CACHE 1 PER NODE CACHE 1;`,
			alter:      `ALTER SEQUENCE "s" PER SESSION CACHE 1 PER NODE CACHE 1;`,
		},
		{
			name: "cockroachdb per node", dialect: platform.CockroachDB, caps: capability.CockroachDB26(), cache: 5,
			create: `CREATE SEQUENCE "s" CACHE 5;`, alter: `ALTER SEQUENCE "s" CACHE 5;`,
		},
		{
			name: "postgresql", dialect: platform.Postgres, caps: capability.Postgres18(), cache: 5, perSession: true,
			create: `CREATE SEQUENCE "s" CACHE 5;`, alter: `ALTER SEQUENCE "s" CACHE 5;`,
		},
		{
			name: "yugabytedb", dialect: platform.YugabyteDB, caps: capability.YugabyteDB25(), cache: 5, perSession: true,
			create: `CREATE SEQUENCE "s" CACHE 5;`, alter: `ALTER SEQUENCE "s" CACHE 5;`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			renderer := postgres.NewWithCapabilities(test.caps, test.dialect)

			created, err := renderer.Render(ast.NewCreateSequence("s").SetCache(test.cache).SetCachePerSession(test.perSession))
			c.Assert(err, qt.IsNil)
			c.Assert(created, qt.Contains, test.create)

			altered, err := postgres.NewWithCapabilities(test.caps, test.dialect).
				Render(ast.NewAlterSequence("s").SetCache(test.cache).SetCachePerSession(test.perSession))
			c.Assert(err, qt.IsNil)
			c.Assert(altered, qt.Contains, test.alter)
		})
	}
}
