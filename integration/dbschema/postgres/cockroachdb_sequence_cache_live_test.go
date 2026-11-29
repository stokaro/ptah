//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	"github.com/jackc/pgx/v5"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// A CockroachDB sequence reads with the cache it was created with, and a
// declaration compares against that cache.
//
// pg_sequence.seqcache reads 1 for every sequence on CockroachDB v26.4.1;
// pg_sequences.cache_size reads the cache. Read from seqcache, a declaration
// of cache=10 over a sequence created with CACHE 10 plans `CACHE 10` on every
// comparison, and one of cache=1 over the same sequence plans nothing while
// the sequence caches 10 values. The cache's scope, PER NODE or PER SESSION,
// is read and not compared: a declaration cannot name it, so a sequence moved
// to PER SESSION with the same size compares as synced, and a changed size
// keeps the scope. CACHE n changes the cache each node keeps, which v26.4.1
// leaves out of effect while the sequence keeps one per session, so an ALTER
// with it plans the same change on every comparison. A declared cache of 1
// over a session cache reaches 1 in one plan, though a node cache of 10 waits
// behind the session cache and takes effect once the session cache is 1.
func TestCockroachDBSequenceCache_LiveComparesTheCreatedCache(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 2*time.Minute)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.URL(c, dbtarget.CockroachDB))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	schemaName := fmt.Sprintf("ptah_sequence_cache_%d", time.Now().UnixNano())
	schema := pgx.Identifier{schemaName}.Sanitize()
	defer func() {
		_, err := conn.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		c.Check(err, qt.IsNil)
	}()
	for _, statement := range []string{
		"CREATE SCHEMA " + schema,
		"CREATE SEQUENCE " + schema + ".counter AS bigint START 7 INCREMENT 3 MINVALUE 1 MAXVALUE 900 CACHE 10",
	} {
		_, err := conn.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}

	c.Assert(readSequenceCache(c, ctx, conn, schemaName), qt.Equals, sequenceCacheRead{Cache: 10})
	c.Assert(compareCachedSequence(c, ctx, conn, schemaName, 10).SequencesModified, qt.HasLen, 0)

	smaller := compareCachedSequence(c, ctx, conn, schemaName, 1)
	c.Assert(smaller.SequencesModified, qt.HasLen, 1)
	c.Assert(smaller.SequencesModified[0].Changes, qt.DeepEquals, map[string]string{"cache": "10 -> 1"})
	applyCachedSequencePlan(c, ctx, conn, smaller)
	c.Assert(readServerSequenceCache(c, ctx, conn, schemaName), qt.Equals, int64(1))
	c.Assert(compareCachedSequence(c, ctx, conn, schemaName, 1).SequencesModified, qt.HasLen, 0)

	_, err = conn.ExecContext(ctx, "ALTER SEQUENCE "+schema+".counter PER SESSION CACHE 10")
	c.Assert(err, qt.IsNil)
	c.Assert(readSequenceCache(c, ctx, conn, schemaName), qt.Equals, sequenceCacheRead{Cache: 10, PerSession: true})
	c.Assert(compareCachedSequence(c, ctx, conn, schemaName, 10).SequencesModified, qt.HasLen, 0)

	resized := compareCachedSequence(c, ctx, conn, schemaName, 3)
	c.Assert(resized.SequencesModified, qt.HasLen, 1)
	c.Assert(resized.SequencesModified[0].Changes, qt.DeepEquals, map[string]string{"cache": "10 -> 3"})
	applyCachedSequencePlan(c, ctx, conn, resized)
	c.Assert(readServerSequenceCache(c, ctx, conn, schemaName), qt.Equals, int64(3))
	c.Assert(readServerCreateSequence(c, ctx, conn, schema), qt.Matches, `.* PER SESSION CACHE 3;`)
	c.Assert(compareCachedSequence(c, ctx, conn, schemaName, 3).SequencesModified, qt.HasLen, 0)

	_, err = conn.ExecContext(ctx, "ALTER SEQUENCE "+schema+".counter PER NODE CACHE 10")
	c.Assert(err, qt.IsNil)
	c.Assert(readSequenceCache(c, ctx, conn, schemaName), qt.Equals, sequenceCacheRead{Cache: 3, PerSession: true})
	uncached := compareCachedSequence(c, ctx, conn, schemaName, 1)
	c.Assert(uncached.SequencesModified, qt.HasLen, 1)
	c.Assert(uncached.SequencesModified[0].Changes, qt.DeepEquals, map[string]string{"cache": "3 -> 1"})
	applyCachedSequencePlan(c, ctx, conn, uncached)
	c.Assert(readServerSequenceCache(c, ctx, conn, schemaName), qt.Equals, int64(1))
	c.Assert(compareCachedSequence(c, ctx, conn, schemaName, 1).SequencesModified, qt.HasLen, 0)
}

// sequenceCacheRead is the cache a read reports for a sequence, and whether
// each session keeps it.
type sequenceCacheRead struct {
	Cache      int64
	PerSession bool
}

// cachedSequence declares schemaName.counter as the test created it, with a
// cache of cache.
func cachedSequence(schemaName string, cache int64) *schemamodel.Database {
	return &schemamodel.Database{Sequences: []schemamodel.Sequence{{
		Name: "counter", Schema: schemaName, AsType: "bigint",
		Start: new(int64(7)), Increment: new(int64(3)), MinValue: new(int64(1)), MaxValue: new(int64(900)),
		Cache: new(cache),
	}}}
}

// readSequenceCache is the cache Ptah's read of schemaName reports for
// schemaName.counter.
func readSequenceCache(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, schemaName string) sequenceCacheRead {
	c.Helper()
	read, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	c.Assert(read.Sequences, qt.HasLen, 1)
	c.Assert(read.Sequences[0].Cache, qt.IsNotNil)
	return sequenceCacheRead{Cache: *read.Sequences[0].Cache, PerSession: read.Sequences[0].CachePerSession}
}

// readServerCreateSequence is what SHOW CREATE SEQUENCE prints for
// schema.counter, schema quoted.
func readServerCreateSequence(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, schema string) string {
	c.Helper()
	var statement string
	c.Assert(conn.QueryRowContext(ctx, "SELECT create_statement FROM [SHOW CREATE SEQUENCE "+schema+".counter]").Scan(&statement), qt.IsNil)
	return statement
}

// readServerSequenceCache is the cache the server reports for
// schemaName.counter, asked without Ptah's reader.
func readServerSequenceCache(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, schemaName string) int64 {
	c.Helper()
	var cache int64
	c.Assert(conn.QueryRowContext(ctx,
		"SELECT cache_size FROM pg_sequences WHERE schemaname = $1 AND sequencename = 'counter'", schemaName,
	).Scan(&cache), qt.IsNil)
	return cache
}

// compareCachedSequence compares schemaName, read from the server, with
// [cachedSequence] of cache.
func compareCachedSequence(
	c *qt.C,
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	schemaName string,
	cache int64,
) *difftypes.SchemaDiff {
	c.Helper()
	read, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, cachedSequence(schemaName, cache), read, nil, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	return diff
}

// applyCachedSequencePlan plans diff for CockroachDB and runs every statement
// of the plan.
func applyCachedSequencePlan(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, diff *difftypes.SchemaDiff) {
	c.Helper()
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(
		ctx, must.Must(builtin.New()), diff, platform.CockroachDB, planext.Options{Capabilities: conn.Info().Capabilities},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.Not(qt.HasLen), 0)
	for _, statement := range statements {
		_, err := conn.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
}
