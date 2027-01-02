package shadow_test

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

// nonNumericVersionHistory is an Atlas directory whose second migration has the
// version R, which is not a number: R__view.sql in the Atlas format.
var nonNumericVersionHistory = fstest.MapFS{
	"1_a.sql": {Data: []byte("CREATE TABLE a (id INTEGER PRIMARY KEY);\n")},
	"R__view.sql": {Data: []byte(
		"-- atlas:txtar\n\n-- migration.sql --\nCREATE VIEW v AS SELECT 1 AS one;\n\n-- down.sql --\nDROP VIEW v;\n",
	)},
}

// atlasDirectory reads a migration directory in the Atlas format.
var atlasDirectory = []migrator.FSProviderOption{migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas)}

// migratedToVersionR returns a SQLite database migrated through
// [nonNumericVersionHistory] in Atlas's revision table, and the version the
// migrator reports it at.
func migratedToVersionR(c *qt.C) (*dbschema.DatabaseConnection, int64) {
	c.Helper()
	target, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "target.db")))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(target) })
	mig, err := migrator.NewFSMigrator(target, nonNumericVersionHistory, atlasDirectory...)
	c.Assert(err, qt.IsNil)
	mig = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	status, err := mig.GetMigrationStatus(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(mig.VersionLabel(status.CurrentVersion), qt.Equals, "R")
	return target, status.CurrentVersion
}

// The verification replays the directory in the revision table layout the
// target run uses. Atlas's keeps the version R, so the rollback from R to 1
// verifies, and the target is left as it was.
func TestVerifyRollbackRevisionTableFormat_HappyPath(t *testing.T) {
	c := qt.New(t)
	target, current := migratedToVersionR(c)

	err := shadow.VerifyRollback(c.Context(), shadow.RollbackVerifyOptions{
		TargetConnection:    target,
		ShadowDatabaseURL:   atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "shadow.db")),
		MigrationsFS:        nonNumericVersionHistory,
		CurrentVersion:      current,
		TargetVersion:       1,
		ProviderOptions:     atlasDirectory,
		RevisionTableFormat: migrator.RevisionTableFormatAtlas,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteObjects(c, target), qt.DeepEquals, []string{"a", "atlas_schema_revisions", "v"})
}

// The zero value replays in Ptah's layout, which records numbers and refuses
// the version R before anything runs.
func TestVerifyRollbackRevisionTableFormat_FailurePath(t *testing.T) {
	c := qt.New(t)
	target, current := migratedToVersionR(c)

	err := shadow.VerifyRollback(c.Context(), shadow.RollbackVerifyOptions{
		TargetConnection:  target,
		ShadowDatabaseURL: atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "shadow.db")),
		MigrationsFS:      nonNumericVersionHistory,
		CurrentVersion:    current,
		TargetVersion:     1,
		ProviderOptions:   atlasDirectory,
	})

	c.Assert(err, qt.ErrorMatches, `rollback verification failed: replay migrations: .*`+
		`Atlas migration R__view\.sql has version "R", which a revision table that records numbers cannot keep.*`)
}

// The dynamic planner builds version 1 on the dev database in the layout the
// target run uses, and the plan drops the view the target holds above it.
func TestPlanDynamicRollbackRevisionTableFormat_HappyPath(t *testing.T) {
	c := qt.New(t)
	target, _ := migratedToVersionR(c)

	plan, err := shadow.PlanDynamicRollback(c.Context(), shadow.DynamicRollbackOptions{
		Runtime:             builtintest.Runtime(),
		TargetConnection:    target,
		ShadowDatabaseURL:   atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "dev.db")),
		MigrationsFS:        nonNumericVersionHistory,
		TargetVersion:       1,
		ProviderOptions:     atlasDirectory,
		RevisionTableFormat: migrator.RevisionTableFormatAtlas,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Statements, qt.DeepEquals, []string{`DROP VIEW "v"`})
}

// The zero value refuses the version R on the dev database, as the
// verification does.
func TestPlanDynamicRollbackRevisionTableFormat_FailurePath(t *testing.T) {
	c := qt.New(t)
	target, _ := migratedToVersionR(c)

	plan, err := shadow.PlanDynamicRollback(c.Context(), shadow.DynamicRollbackOptions{
		Runtime:           builtintest.Runtime(),
		TargetConnection:  target,
		ShadowDatabaseURL: atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "dev.db")),
		MigrationsFS:      nonNumericVersionHistory,
		TargetVersion:     1,
		ProviderOptions:   atlasDirectory,
	})

	c.Assert(err, qt.ErrorMatches, `dynamic rollback planning failed: replay migrations: .*`+
		`Atlas migration R__view\.sql has version "R", which a revision table that records numbers cannot keep.*`)
	c.Assert(plan.Statements, qt.IsNil)
}

// sqliteObjects lists the tables and views of a SQLite database by name.
func sqliteObjects(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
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
