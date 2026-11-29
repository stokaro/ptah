//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestCompatCleanGateCountsATableNamedLikeTheRepeatableRecordE2E adopts a
// PostgreSQL database whose bookkeeping schema holds a user table named like
// the record of repeatable migrations, atlas_schema_revisions_repeatable. A
// run that does not read repeatable migrations never writes that table, so it
// counts it as the community binary counts any table it did not create, and
// refuses before anything runs. Strict mode refuses the same way.
func TestCompatCleanGateCountsATableNamedLikeTheRepeatableRecordE2E(t *testing.T) {
	placement := compatSchemaPlacement{name: "the default placement", args: []string{"--url", "{url}", "--dir", "{dir}"}}
	tests := []struct {
		name string
		env  []string
	}{
		{name: "repeatable migrations off"},
		{name: "strict mode", env: []string{"PTAH_ATLAS_STRICT_COMPAT=1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCompatNamedSchemaRun(c, placement, map[string]string{"1_notes.sql": "CREATE TABLE notes (id int);\n"})
			_, err := connectDevDialect(c, run.target).ExecContext(c.Context(),
				"CREATE SCHEMA atlas_schema_revisions; "+
					"CREATE TABLE atlas_schema_revisions.atlas_schema_revisions_repeatable (id int)")
			c.Assert(err, qt.IsNil)

			refused := run.compat(c, test.env, compatApply)

			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s%s", refused.Stdout, refused.Stderr))
			c.Assert(refused.Stderr, qt.Equals, "Error: sql/migrate: connected database is not clean: "+
				"found 2 tables in schema \"atlas_schema_revisions\". baseline version or allow-dirty is required\n")
			c.Assert(heldColumns(c, run.target, "SELECT count(*) FROM information_schema.tables "+
				"WHERE table_name = 'notes'"), qt.Equals, "0")
		})
	}
}
