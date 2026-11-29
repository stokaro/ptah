package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// A table named like the record of repeatable migrations,
// atlas_schema_revisions_repeatable, is the record only when it has every
// column of it. Any other table of that name is the user's: a fresh database
// holding it is refused as not clean and an adopted one applies, as on the
// community binary v1.4.0, measured against the same SQLite states. Strict
// mode never reads the record at all.

// recordColumns are the columns of the record, their SQLite types and the
// value a row holds in each.
var recordColumns = []struct{ name, ddl, value string }{
	{"identity", "identity TEXT PRIMARY KEY", "'x'"},
	{"checksum", "checksum TEXT", "'abc'"},
	{"state", "state TEXT", "'applied'"},
	{"attempt_checksum", "attempt_checksum TEXT", "'abc'"},
	{"attempt_order", "attempt_order INTEGER", "1"},
	{"transactional", "transactional INTEGER", "1"},
	{"run_id", "run_id TEXT", "'r1'"},
	{"attempted_at", "attempted_at TEXT", "NULL"},
	{"applied_at", "applied_at TEXT", "NULL"},
	{"error", "error TEXT", "NULL"},
	{"body", "body BLOB", "NULL"},
}

// recordShapedTable creates atlas_schema_revisions_repeatable with every
// column of the record but without, and one row.
func recordShapedTable(without string) []string {
	columns := make([]string, 0, len(recordColumns))
	values := make([]string, 0, len(recordColumns))
	for _, column := range recordColumns {
		if column.name == without {
			continue
		}
		columns = append(columns, column.ddl)
		values = append(values, column.value)
	}
	return []string{
		"CREATE TABLE atlas_schema_revisions_repeatable (" + strings.Join(columns, ", ") + ")",
		"INSERT INTO atlas_schema_revisions_repeatable VALUES (" + strings.Join(values, ", ") + ")",
	}
}

// adoptedFixture applies the first migration of the clean gate fixture, then
// runs statements on the database.
func adoptedFixture(c *qt.C, statements ...string) (migrationsDir, dbPath string) {
	c.Helper()
	migrationsDir, dbPath = writeCleanGateFixture(c)
	_, err := runCleanGateApply(c, migrationsDir, dbPath, "1")
	c.Assert(err, qt.IsNil)
	execCleanGateSQL(c, dbPath, statements...)
	return migrationsDir, dbPath
}

// A table that lacks one column of the record, any one, is not read as the
// record. Leaving a column out of the check reads the table without it as the
// record, and the run fails reading the column instead.
func TestCompatCommand_MigrateApplyTableWithoutARecordColumn_FailurePath(t *testing.T) {
	for _, column := range recordColumns {
		t.Run("fresh, without "+column.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := writeCleanGateFixture(c)
			execCleanGateSQL(c, dbPath, recordShapedTable(column.name)...)

			err := runCleanGateApplyUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

			c.Assert(err, qt.ErrorMatches,
				`sql/migrate: connected database is not clean: found multiple tables: 2\. `+
					`baseline version or allow-dirty is required`)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
				[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable"})
		})
	}
}

func TestCompatCommand_MigrateApplyTableWithoutARecordColumn_HappyPath(t *testing.T) {
	for _, column := range recordColumns {
		t.Run("adopted, without "+column.name, func(t *testing.T) {
			c := qt.New(t)
			migrationsDir, dbPath := adoptedFixture(c, recordShapedTable(column.name)...)

			err := runCleanGateApplyUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

			c.Assert(err, qt.IsNil)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
				[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_orders", "cg_users"})
		})
	}
}

// The key column alone, the shape the issue measured, under each policy and
// with repeatable migrations on over a directory that holds none.
func TestCompatCommand_MigrateApplyTableHoldingTheKeyColumnAlone(t *testing.T) {
	keyAlone := []string{
		"CREATE TABLE atlas_schema_revisions_repeatable (identity TEXT)",
		"INSERT INTO atlas_schema_revisions_repeatable VALUES ('x')",
	}
	tests := []struct {
		name        string
		policy      atlascompatpolicy.Policy
		repeatables string
	}{
		{name: "default policy", policy: atlascompatpolicy.Full(), repeatables: "0"},
		{name: "repeatable migrations on", policy: atlascompatpolicy.Full(), repeatables: "1"},
		{name: "strict mode", policy: atlascompatpolicy.StrictCE(), repeatables: "0"},
	}
	for _, test := range tests {
		t.Run(test.name+", fresh", func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(cleanGateRepeatablesVar, test.repeatables)
			migrationsDir, dbPath := writeCleanGateFixture(c)
			execCleanGateSQL(c, dbPath, keyAlone...)

			err := runCleanGateApplyUnder(c, test.policy, migrationsDir, dbPath)

			c.Assert(err, qt.ErrorMatches,
				`sql/migrate: connected database is not clean: found multiple tables: 2\. `+
					`baseline version or allow-dirty is required`)
		})
		t.Run(test.name+", adopted", func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(cleanGateRepeatablesVar, test.repeatables)
			migrationsDir, dbPath := adoptedFixture(c, keyAlone...)

			err := runCleanGateApplyUnder(c, test.policy, migrationsDir, dbPath)

			c.Assert(err, qt.IsNil)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
				[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_orders", "cg_users"})
		})
	}
}

// A directory with repeatable migrations keeps their record in the table of
// that name, so a run that reads them refuses a table there that is not the
// record, before anything runs, and names the column it lacks.
func TestCompatCommand_MigrateApplyRepeatablesBesideATableThatIsNotTheRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	c.Setenv(cleanGateRepeatablesVar, "1")
	migrationsDir, dbPath := adoptedFixture(c,
		"CREATE TABLE atlas_schema_revisions_repeatable (identity TEXT)",
		"INSERT INTO atlas_schema_revisions_repeatable VALUES ('x')",
	)
	c.Assert(os.WriteFile(filepath.Join(migrationsDir, "R__cg_view.sql"),
		[]byte("CREATE VIEW cg_view AS SELECT id FROM cg_users;\n"), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)

	err = runCleanGateApplyUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

	c.Assert(err, qt.ErrorMatches, `error getting migration status: "atlas_schema_revisions_repeatable" is not a `+
		`record of repeatable migrations: it has no column checksum\. Repeatable migrations keep their record in a `+
		`table of that name, so rename the table or move it to another schema`)
	c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
		[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_users"})
}

// recordWithARow is the record's own shape holding a row, as a run that
// applied R__x.sql leaves it.
var recordWithARow = recordShapedTable("")

// Strict mode reproduces the community binary, which keeps no record of
// repeatable migrations, so it reads none: a table of the record's shape is
// the user's. The default policy reads the same table as the record, and
// refuses a run that would read R__ files as versions over it.
func TestCompatCommand_StrictModeNeverReadsTheRepeatableRecord_HappyPath(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := adoptedFixture(c, recordWithARow...)

	err := runCleanGateApplyUnder(c, atlascompatpolicy.StrictCE(), migrationsDir, dbPath)

	c.Assert(err, qt.IsNil)
	c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
		[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_orders", "cg_users"})
}

func TestCompatCommand_StrictModeNeverReadsTheRepeatableRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := adoptedFixture(c, recordWithARow...)

	err := runCleanGateApplyUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

	c.Assert(err, qt.ErrorMatches, `error getting migration status: this database records repeatable migrations x `+
		`in "atlas_schema_revisions_repeatable", which this run does not read: .*: set PTAH_ATLAS_REPEATABLE_MIGRATIONS=1`)
	c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals,
		[]string{"atlas_schema_revisions", "atlas_schema_revisions_repeatable", "cg_users"})
}

// runRecordStatusUnder runs migrate status against the fixture database
// through a tree built with policy.
func runRecordStatusUnder(c *qt.C, policy atlascompatpolicy.Policy, migrationsDir, dbPath string) error {
	c.Helper()
	cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
	cmd.SetOut(new(bytes.Buffer))
	cmd.SetErr(new(bytes.Buffer))
	cmd.SetArgs([]string{
		"migrate", "status",
		"--url", atlasurl.SQLiteURLFromPath(dbPath),
		"--dir", "file://" + migrationsDir,
	})
	return cmd.Execute()
}

// The status reads no record under strict mode either. The strict tree has no
// migrate down, which is the other verb that reads the record.
func TestCompatCommand_StrictModeStatusReadsNoRepeatableRecord_HappyPath(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := adoptedFixture(c, recordWithARow...)

	err := runRecordStatusUnder(c, atlascompatpolicy.StrictCE(), migrationsDir, dbPath)

	c.Assert(err, qt.IsNil)
}

func TestCompatCommand_StrictModeStatusReadsNoRepeatableRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	migrationsDir, dbPath := adoptedFixture(c, recordWithARow...)

	err := runRecordStatusUnder(c, atlascompatpolicy.Full(), migrationsDir, dbPath)

	c.Assert(err, qt.ErrorMatches, `error getting migration status: this database records repeatable migrations x .*`)
}
