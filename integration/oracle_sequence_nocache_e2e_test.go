//go:build integration

package integration_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// TestOracleNoCacheSequenceE2E inspects a NOCACHE sequence, applies the file
// the inspection wrote, and moves a cached sequence to NOCACHE. Oracle stores
// NOCACHE as a CACHE_SIZE of 0 and answers `CACHE 0` with ORA-04010, so a cache
// of 0 written as a number fails the apply of a file `schema inspect` wrote
// from that database. Written as NOCACHE, each apply succeeds, USER_SEQUENCES
// reads 0, and the next apply finds the schema synced.
func TestOracleNoCacheSequenceE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{"CREATE SEQUENCE sn NOCACHE"})
	run := func(args ...string) (string, string, error) {
		return runCLIProcess(ctx, c.TempDir(), binary, args...)
	}
	apply := func(schema string) (string, string, error) {
		return run("schema", "apply", "--db-url", dbURL, "--schema-file", schema, "--auto-approve")
	}

	inspected, stderr, err := run("schema", "inspect", "--db-url", dbURL, "--format", "sql")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(inspected, qt.Contains, "CREATE SEQUENCE SN START WITH 1 INCREMENT BY 1")
	c.Assert(inspected, qt.Contains, "NOCACHE;")
	stdout, stderr, err := apply(writeDeclaredSchemaFile(c, "inspected.sql", inspected))
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Contains, "Schema is synced")

	cached := writeDeclaredSchemaFile(c, "cached.sql", inspected+"CREATE SEQUENCE sq START WITH 1 MAXVALUE 100 CACHE 5 CYCLE;\n")
	stdout, stderr, err = apply(cached)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	uncached := writeDeclaredSchemaFile(c, "uncached.sql", inspected+"CREATE SEQUENCE sq START WITH 1 MAXVALUE 100 NOCACHE NOCYCLE;\n")
	stdout, stderr, err = apply(uncached)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Contains, "ALTER SEQUENCE sq NOCACHE NOCYCLE;")
	again, stderr, err := apply(uncached)
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", again, stderr))
	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(accountNames(c, ctx, conn, "SELECT sequence_name || ' ' || TO_CHAR(cache_size) || cycle_flag FROM user_sequences ORDER BY sequence_name"),
		qt.DeepEquals, []string{"SN 0N", "SQ 0N"})
}
