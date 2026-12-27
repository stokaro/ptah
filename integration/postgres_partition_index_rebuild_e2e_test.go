//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/enumrebuild"
)

// partitionIndexesQuery is every index of p and its partitions with its table, the
// index of the parent table it is attached to, whether the server uses and
// enforces it, and its comment.
const partitionIndexesQuery = `SELECT i.indrelid::regclass || ' ' || i.indexrelid::regclass || ' of ' || COALESCE(h.inhparent::regclass::text, 'none') ||
	CASE WHEN i.indisvalid AND i.indisready THEN ' valid ' ELSE ' INVALID ' END || COALESCE(obj_description(i.indexrelid, 'pg_class'), '-')
	FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid LEFT JOIN pg_inherits h ON h.inhrelid = i.indexrelid
	WHERE c.relnamespace = 'public'::regnamespace AND i.indrelid::regclass::text ~ '^p[0-9a]*$' ORDER BY 1`

// partitionedRebuilds are changes that take an index of a partitioned table out
// of the way of a type change. The partitions hold their copies under a name of
// their own, one of them on two levels.
var partitionedRebuilds = []struct {
	name, held, want string
	// index creates the unique index of the table, and in the last changes one
	// more with the same keys. copy is the name the server gave the one of p1,
	// and count how many indexes the table and its partitions have.
	index, copy string
	count       int
}{
	{name: "an enum with another order of values",
		held:  "CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE p (id int, k int, s st) PARTITION BY RANGE (k);",
		want:  "CREATE TYPE st AS ENUM ('b','a'); CREATE TABLE p (id int, k int, s st) PARTITION BY RANGE (k);",
		index: "CREATE UNIQUE INDEX p_key ON p (k, id) WHERE s = 'a';", copy: "p1_k_id_idx", count: 4},
	{name: "a column a generated column reads",
		held:  "CREATE TABLE p (id int, k int, s varchar(10), u text GENERATED ALWAYS AS (s || 'x') STORED) PARTITION BY RANGE (k);",
		want:  "CREATE TABLE p (id int, k int, s varchar(20), u text GENERATED ALWAYS AS (s || 'x') STORED) PARTITION BY RANGE (k);",
		index: "CREATE UNIQUE INDEX p_key ON p (k, id, lower(u));", copy: "p1_k_id_lower_idx", count: 4},
	{name: "an enum under two indexes with equal keys",
		held:  "CREATE TYPE st AS ENUM ('a','b'); CREATE TABLE p (id int, k int, s st) PARTITION BY RANGE (k);",
		want:  "CREATE TYPE st AS ENUM ('b','a'); CREATE TABLE p (id int, k int, s st) PARTITION BY RANGE (k);",
		index: "CREATE UNIQUE INDEX p_key ON p (k, id) WHERE s = 'a'; CREATE UNIQUE INDEX p_twin ON p (k, id) WITH (fillfactor = 70) WHERE s = 'a';",
		copy:  "p1_k_id_idx", count: 8},
	{name: "a generated column under two indexes with equal keys",
		held:  "CREATE TABLE p (id int, k int, s varchar(10), u text GENERATED ALWAYS AS (s || 'x') STORED) PARTITION BY RANGE (k);",
		want:  "CREATE TABLE p (id int, k int, s varchar(20), u text GENERATED ALWAYS AS (s || 'x') STORED) PARTITION BY RANGE (k);",
		index: "CREATE INDEX p_key ON p (u); CREATE INDEX p_twin ON p (u) WITH (fillfactor = 70);", copy: "p1_u_idx", count: 8},
}

// partitionTables are the partitions of p, one of them partitioned again, and a
// row the unique index holds.
const partitionTables = " CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (id);" +
	" CREATE TABLE p2a PARTITION OF p2 FOR VALUES FROM (0) TO (100); "

// heldPartitions is a database with the table held creates and index, whose
// copy on p1 has a name and a comment of its own.
func heldPartitions(c *qt.C, held, index, copyName string) string {
	c.Helper()
	return databaseBuiltFrom(c, held+partitionTables+index+" ALTER INDEX "+copyName+" RENAME TO p1_key; COMMENT ON INDEX p1_key IS 'one';"+
		" COMMENT ON INDEX p_key IS 'all'; INSERT INTO p (id, k, s) VALUES (1, 1, 'a');")
}

// declaredPartitions writes a schema file with the table want creates and
// index. No schema file names the copy of an index.
func declaredPartitions(c *qt.C, want, index string) string {
	c.Helper()
	return writeSchemaSQL(c, want+partitionTables+index+" COMMENT ON INDEX p_key IS 'all';")
}

// TestSchemaApplyKeepsTheIndexesOfPartitionsE2E applies each change of
// partitionedRebuilds and compares every index with what the database held.
//
// pg_get_indexdef writes the index of a partitioned table with ON ONLY. Run as
// written, that statement leaves the table with an index the server does not
// enforce and its partitions with none, and reports no error.
func TestSchemaApplyKeepsTheIndexesOfPartitionsE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	for _, test := range partitionedRebuilds {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := heldPartitions(c, test.held, test.index, test.copy)
			held := readStrings(c, target, partitionIndexesQuery)
			schema := declaredPartitions(c, test.want, test.index)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(held, qt.HasLen, test.count)
			c.Assert(readStrings(c, target, partitionIndexesQuery), qt.DeepEquals, held)
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}

// TestMigrationsKeepTheIndexesOfPartitionsBothWaysE2E runs the same changes as a
// migration and takes them back, and adds a value to an enum, whose rollback
// alone creates the type again.
func TestMigrationsKeepTheIndexesOfPartitionsBothWaysE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	added := partitionedRebuilds[0]
	added.name, added.want = "an enum that gains a value", "CREATE TYPE st AS ENUM ('a','b','c'); CREATE TABLE p (id int, k int, s st) PARTITION BY RANGE (k);"
	for _, test := range append(slices.Clip(partitionedRebuilds), added) {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := heldPartitions(c, test.held, test.index, test.copy)
			held := readStrings(c, target, partitionIndexesQuery)
			dir := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)

			runPtahNative(c, "migrations", "generate", "--db-url", target, "--migrations-dir", dir,
				"--schema-file", declaredPartitions(c, test.want, test.index), "--name", "rebuild")
			runPtahNative(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
			c.Assert(readStrings(c, target, partitionIndexesQuery), qt.DeepEquals, held)
			runPtahNative(c, "migrations", "down", "--db-url", target, "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(held, qt.HasLen, test.count)
			c.Assert(readStrings(c, target, partitionIndexesQuery), qt.DeepEquals, held)
		})
	}
}
