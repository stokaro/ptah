package migrator_test

import (
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// recordShapeColumns are the columns of the record of repeatable migrations
// as SQLite declares them.
var recordShapeColumns = []struct{ name, ddl string }{
	{"identity", "identity TEXT PRIMARY KEY"},
	{"checksum", "checksum TEXT"},
	{"state", "state TEXT"},
	{"attempt_checksum", "attempt_checksum TEXT"},
	{"attempt_order", "attempt_order INTEGER"},
	{"transactional", "transactional INTEGER"},
	{"run_id", "run_id TEXT"},
	{"attempted_at", "attempted_at TEXT"},
	{"applied_at", "applied_at TEXT"},
	{"error", "error TEXT"},
	{"body", "body BLOB"},
}

// recordShapedMigrator opens a SQLite database whose atlas_schema_revisions_repeatable
// has every column of the record but without, and returns a migrator over an
// Atlas directory that reads no repeatable migration.
func recordShapedMigrator(c *qt.C, without string) *migrator.Migrator {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "app.db"))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	columns := make([]string, 0, len(recordShapeColumns))
	for _, column := range recordShapeColumns {
		if column.name != without {
			columns = append(columns, column.ddl)
		}
	}
	_, err = conn.ExecContext(c.Context(),
		"CREATE TABLE atlas_schema_revisions_repeatable ("+strings.Join(columns, ", ")+")")
	c.Assert(err, qt.IsNil)
	mig, err := migrator.NewFSMigrator(conn, atlasRepeatableFiles(nil),
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
	c.Assert(err, qt.IsNil)
	return mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
}

// A table of the record's name is the record only with every column of it.
func TestMigrator_HoldsRepeatableRecord_HappyPath(t *testing.T) {
	t.Run("every column", func(t *testing.T) {
		c := qt.New(t)
		mig := recordShapedMigrator(c, "")

		holds, err := mig.HoldsRepeatableRecord(c.Context())

		c.Assert(err, qt.IsNil)
		c.Assert(holds, qt.IsTrue)
	})
	for _, column := range recordShapeColumns {
		t.Run("without "+column.name, func(t *testing.T) {
			c := qt.New(t)
			mig := recordShapedMigrator(c, column.name)

			holds, err := mig.HoldsRepeatableRecord(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(holds, qt.IsFalse)
		})
	}
	t.Run("no table", func(t *testing.T) {
		c := qt.New(t)
		conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "app.db"))
		c.Assert(err, qt.IsNil)
		defer dbschema.CloseAndWarn(conn)
		mig, err := migrator.NewFSMigrator(conn, atlasRepeatableFiles(nil),
			migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
		c.Assert(err, qt.IsNil)

		holds, err := mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).HoldsRepeatableRecord(c.Context())

		c.Assert(err, qt.IsNil)
		c.Assert(holds, qt.IsFalse)
	})
	t.Run("a migrator that keeps no record", func(t *testing.T) {
		c := qt.New(t)
		mig := recordShapedMigrator(c, "").WithoutRepeatableRecord()

		holds, err := mig.HoldsRepeatableRecord(c.Context())

		c.Assert(err, qt.IsNil)
		c.Assert(holds, qt.IsFalse)
	})
}

// A migrator that keeps no record refuses a directory with repeatable
// migrations before anything runs, since they cannot run without one.
func TestMigrator_WithoutRepeatableRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	dbPath := filepath.Join(c.TempDir(), "app.db")
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	mig, err := migrator.NewFSMigrator(conn, atlasRepeatableFiles(map[string]string{"R__view.sql": repeatableViewUp}),
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas), migrator.WithAtlasRepeatableMigrations())
	c.Assert(err, qt.IsNil)

	err = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).WithoutRepeatableRecord().
		MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{})

	c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableMigrationsUnsupportedError))
	c.Assert(err, qt.ErrorMatches, `.*this directory holds repeatable migrations, which this run cannot execute on `+
		`sqlite: the migrator keeps no record of repeatable migrations`)
	var tables int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM sqlite_master WHERE type = 'table' "+
		"AND name NOT LIKE 'sqlite_%'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}
