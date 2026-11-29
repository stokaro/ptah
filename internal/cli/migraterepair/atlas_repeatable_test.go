package migraterepair_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// appliedAtlasRepeatableDirectory applies a directory in the Atlas layout,
// one versioned file and the repeatable migration R__widget_ids.sql, to a new
// SQLite database through a migrator that reads R__ files as repeatable and
// keeps the Atlas revision table, as ptah-compat does under
// PTAH_ATLAS_REPEATABLE_MIGRATIONS=1. It returns the directory and the
// database path.
func appliedAtlasRepeatableDirectory(c *qt.C) (dir, dbPath string) {
	c.Helper()
	dir = c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_init.sql"), []byte("CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "R__widget_ids.sql"), []byte(repairRepeatableView), 0o600), qt.IsNil)
	dbPath = filepath.Join(c.TempDir(), "app.db")
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir),
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas), migrator.WithAtlasRepeatableMigrations())
	c.Assert(err, qt.IsNil)
	c.Assert(mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).MigrateUp(c.Context()), qt.IsNil)
	return dir, dbPath
}

// atlasRecordRows counts the rows of the record beside the Atlas revision
// table at dbPath.
func atlasRecordRows(c *qt.C, dbPath string) int {
	c.Helper()
	db, err := sql.Open("sqlite", dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var count int
	c.Assert(db.QueryRow("SELECT COUNT(*) FROM atlas_schema_revisions_repeatable").Scan(&count), qt.IsNil)
	return count
}

// TestMigrateRepairRepeatable_AtlasDirectory_HappyPath removes the row of a
// repeatable migration an Atlas directory still carries. Under --dir-format
// atlas the repair reads R__ files as repeatable, as the run that wrote the
// row did, so it reports the file still in the directory rather than a row no
// file carries.
func TestMigrateRepairRepeatable_AtlasDirectory_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, dbPath := appliedAtlasRepeatableDirectory(c)

	out, err := repairStdout(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--repeatable", "widget_ids",
		"--force", "--dir-format", "atlas", "--revision-format", "atlas")

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, "Removed the record of repeatable migration widget_ids, state applied; "+
		"its file is still in the directory, and the next up run executes it as new; no migration SQL ran\n")
	c.Assert(atlasRecordRows(c, dbPath), qt.Equals, 0)
}

// TestMigrateRepairRepeatable_AtlasDirectory_FailurePath keeps the row of a
// repeatable migration an Atlas directory still carries when the repair is not
// forced, as it does over any other directory.
func TestMigrateRepairRepeatable_AtlasDirectory_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir, dbPath := appliedAtlasRepeatableDirectory(c)

	out, err := repairStdout(c, "--db-url", "sqlite://"+dbPath, "--migrations-dir", dir, "--repeatable", "widget_ids",
		"--dir-format", "atlas", "--revision-format", "atlas")

	c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableStillInDirectory)
	c.Assert(err, qt.ErrorMatches, `a file of the directory still carries this repeatable migration: `+
		`R__widget_ids.sql carries widget_ids, .*rerun with --force to remove the row anyway`)
	c.Assert(out, qt.Equals, "")
	c.Assert(atlasRecordRows(c, dbPath), qt.Equals, 1)
}
