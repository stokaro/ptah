//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// recordNamedTable is a user table in Atlas's bookkeeping schema, named like
// the record of repeatable migrations, atlas_schema_revisions_repeatable.
type recordNamedTable struct {
	name string
	// ddl creates the table and writes its rows.
	ddl string
	env []string
}

// recordNamedTables are user tables a run reads as somebody else's: shapes
// without every column of the record, and, under strict mode, the record's
// own shape, which the community binary has no notion of.
var recordNamedTables = []recordNamedTable{
	{
		name: "a table without the key column",
		ddl:  "CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (id int)",
	},
	{
		name: "a table holding the key column alone",
		ddl: "CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (identity text); " +
			"INSERT INTO atlas_schema_revisions.atlas_schema_revisions_repeatable VALUES ('x')",
	},
	{
		name: "a table holding the key column alone, strict mode",
		ddl: "CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (identity text); " +
			"INSERT INTO atlas_schema_revisions.atlas_schema_revisions_repeatable VALUES ('x')",
		env: []string{"PTAH_ATLAS_STRICT_COMPAT=1"},
	},
	{
		name: "a table holding the key column alone, repeatable migrations on",
		ddl: "CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (identity text); " +
			"INSERT INTO atlas_schema_revisions.atlas_schema_revisions_repeatable VALUES ('x')",
		env: compatRepeatableEnv,
	},
	{
		name: "a table of the record's shape, strict mode",
		ddl: "CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (identity text, " +
			"checksum text, state text, attempt_checksum text, attempt_order int, transactional int, " +
			"run_id text, attempted_at timestamp, applied_at timestamp, error text, body bytea); " +
			"INSERT INTO atlas_schema_revisions.atlas_schema_revisions_repeatable (identity, checksum, state) " +
			"VALUES ('x', 'y', 'applied')",
		env: []string{"PTAH_ATLAS_STRICT_COMPAT=1"},
	},
}

// TestCompatCleanGateCountsATableNamedLikeTheRepeatableRecordE2E adopts a
// PostgreSQL database whose bookkeeping schema holds a user table named like
// the record of repeatable migrations. A table is the record only with every
// column of it, and strict mode has no record, so the run counts the table as
// the community binary counts any table it did not create, and refuses before
// anything runs. The PostgreSQL catalog answers which columns the table has.
func TestCompatCleanGateCountsATableNamedLikeTheRepeatableRecordE2E(t *testing.T) {
	placement := compatSchemaPlacement{name: "the default placement", args: []string{"--url", "{url}", "--dir", "{dir}"}}
	for _, table := range recordNamedTables {
		t.Run(table.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{"1_notes.sql": "CREATE TABLE notes (id int);\n"})
			_, err := connectDevDialect(c, run.target).ExecContext(c.Context(),
				"CREATE SCHEMA atlas_schema_revisions; "+table.ddl)
			c.Assert(err, qt.IsNil)

			refused := run.compat(c, table.env, compatApply)

			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Equals, "Error: sql/migrate: connected database is not clean: "+
				"found 2 tables in schema \"atlas_schema_revisions\". baseline version or allow-dirty is required\n")
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM information_schema.tables "+
				"WHERE table_name = 'notes'"), qt.Equals, "0")
		})
	}
}

// TestCompatApplyAdoptedBesideATableNamedLikeTheRepeatableRecordE2E applies
// the next migration of an adopted database whose bookkeeping schema holds the
// same user tables. The community binary applies it, and so does ptah-compat:
// the table is neither read as the record nor changed.
func TestCompatApplyAdoptedBesideATableNamedLikeTheRepeatableRecordE2E(t *testing.T) {
	placement := compatSchemaPlacement{name: "the default placement", args: []string{"--url", "{url}", "--dir", "{dir}"}}
	for _, table := range recordNamedTables {
		t.Run(table.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{"1_notes.sql": "CREATE TABLE notes (id int);\n"})
			adopted := run.compat(c, table.env, compatApply)
			c.Assert(adopted.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", adopted.Stdout, adopted.Stderr))
			_, err := connectDevDialect(c, run.target).ExecContext(c.Context(), table.ddl)
			c.Assert(err, qt.IsNil)
			rows := heldColumns(c, run.target, "SELECT count(*) FROM atlas_schema_revisions.atlas_schema_revisions_repeatable")
			writeFiles(c, run.dir, map[string]string{"2_tags.sql": "CREATE TABLE tags (id int);\n"})
			rehashCompatDirectory(c, run.dirURL)

			applied := run.compat(c, table.env, compatApply)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", applied.Stdout, applied.Stderr))
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM information_schema.tables "+
				"WHERE table_name = 'tags'"), qt.Equals, "1")
			c.Assert(heldColumns(c, run.target,
				"SELECT count(*) FROM atlas_schema_revisions.atlas_schema_revisions_repeatable"), qt.Equals, rows)
		})
	}
}
