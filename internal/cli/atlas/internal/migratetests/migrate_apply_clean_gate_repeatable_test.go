package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// The not-clean gate leaves out the record of repeatable migrations,
// atlas_schema_revisions_repeatable, only on a run that writes it: a run that
// reads R__ files as repeatable migrations. Every other run, and every run
// under the strict policy, counts a table of that name, as the pinned binary
// counts any table it did not create.

const cleanGateRepeatablesVar = "PTAH_ATLAS_REPEATABLE_MIGRATIONS"

// rolledBackRepeatableDatabase applies a directory holding a versioned and a
// repeatable migration with PTAH_ATLAS_REPEATABLE_MIGRATIONS=1, then drops
// what the files created and empties both bookkeeping tables. That is the
// state the printed rollback recovery leaves: the two empty bookkeeping tables
// and nothing else.
func rolledBackRepeatableDatabase(c *qt.C) (migrationsDir, dbPath string) {
	c.Helper()
	root := c.TempDir()
	migrationsDir = filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
	files := map[string]string{
		cleanGateVersionOne + "_first.sql": "CREATE TABLE cg_users (id INTEGER PRIMARY KEY);\n",
		"R__cg_view.sql":                   "CREATE VIEW cg_view AS SELECT id FROM cg_users;\n",
	}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(migrationsDir, name), []byte(body), 0o600), qt.IsNil)
	}
	_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	dbPath = filepath.Join(root, "gate.db")

	c.Setenv(cleanGateRepeatablesVar, "1")
	_, err = runCleanGateApply(c, migrationsDir, dbPath)
	c.Assert(err, qt.IsNil)
	execCleanGateSQL(c, dbPath,
		"DROP VIEW cg_view",
		"DROP TABLE cg_users",
		"DELETE FROM atlas_schema_revisions",
		"DELETE FROM atlas_schema_revisions_repeatable",
	)
	c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
		[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable"})
	return migrationsDir, dbPath
}

// cleanGateSQLiteObjects lists the tables and views of the fixture database by
// name, read from the catalog rather than through a reader that may leave
// Ptah's bookkeeping out.
func cleanGateSQLiteObjects(c *qt.C, dbPath string) []string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(dbPath))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(c.Context(),
		"SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' ORDER BY name")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

// runCleanGateApplyUnder applies the fixture through a command tree built with
// policy, as an embedded caller builds it.
func runCleanGateApplyUnder(c *qt.C, policy atlascompatpolicy.Policy, migrationsDir, dbPath string) error {
	c.Helper()
	cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
	cmd.SetOut(new(bytes.Buffer))
	cmd.SetErr(new(bytes.Buffer))
	cmd.SetArgs([]string{
		"migrate", "apply",
		"--url", atlasurl.SQLiteURLFromPath(dbPath),
		"--dir", "file://" + migrationsDir,
	})
	return cmd.Execute()
}

// A run that reads the repeatable migrations applies again over the two empty
// bookkeeping tables, and the repeatable migration runs again.
func TestCompatCommand_MigrateApplyCleanGateRepeatableRecord_HappyPath(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := rolledBackRepeatableDatabase(c)
	c.Setenv(cleanGateRepeatablesVar, "1")

	err := runCleanGateApplyUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

	c.Assert(err, qt.IsNil)
	c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals, []string{
		"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_users", "cg_view",
	})
}

// Every run that does not write the record counts it as a table somebody else
// created, and refuses the database before anything runs.
func TestCompatCommand_MigrateApplyCleanGateRepeatableRecord_FailurePath(t *testing.T) {
	tests := []struct {
		name        string
		repeatables string
		policy      atlascompatpolicy.Policy
	}{
		{
			name:        "repeatable migrations off",
			repeatables: "0",
			policy:      atlascompatpolicy.Full(),
		},
		{
			name:        "strict mode",
			repeatables: "0",
			policy:      atlascompatpolicy.StrictCE(),
		},
		{
			// The ptah-compat process refuses this pair before any command
			// runs; an embedded caller builds the tree with the policy and
			// never reaches that refusal.
			name:        "strict mode with repeatable migrations on",
			repeatables: "1",
			policy:      atlascompatpolicy.StrictCE(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := rolledBackRepeatableDatabase(c)
			c.Setenv(cleanGateRepeatablesVar, test.repeatables)

			err := runCleanGateApplyUnder(c, test.policy, migrationsDir, dbPath)

			c.Assert(err, qt.ErrorMatches,
				`sql/migrate: connected database is not clean: found multiple tables: 2\. `+
					`baseline version or allow-dirty is required`)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
				[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable"})
		})
	}
}

// A user table named like the record, on a run that reads no repeatable
// migrations, is a table like any other: the run neither reads it as a record
// nor leaves it out of the count. Measured on the community binary v1.4.0
// against the same SQLite state: `found multiple tables: 2`.
func TestCompatCommand_MigrateApplyCountsATableNamedLikeTheRepeatableRecord(t *testing.T) {
	tests := []struct {
		name   string
		policy atlascompatpolicy.Policy
	}{
		{name: "default policy", policy: atlascompatpolicy.Full()},
		{name: "strict mode", policy: atlascompatpolicy.StrictCE()},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := writeCleanGateFixture(c)
			execCleanGateSQL(c, dbPath, "CREATE TABLE atlas_schema_revisions_repeatable (id INTEGER PRIMARY KEY)")

			err := runCleanGateApplyUnder(c, test.policy, migrationsDir, dbPath)

			c.Assert(err, qt.ErrorMatches,
				`sql/migrate: connected database is not clean: found multiple tables: 2\. `+
					`baseline version or allow-dirty is required`)
			// The revision table is created before the gate looks, as the
			// community binary creates it; cg_users never is.
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
				[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable"})
		})
	}
}
