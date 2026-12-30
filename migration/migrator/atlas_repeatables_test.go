package migrator_test

import (
	"errors"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/migrationtest"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// atlasRepeatableFiles is a directory in the Atlas layout: one versioned file
// and the repeatable migrations given.
func atlasRepeatableFiles(repeatables map[string]string) fstest.MapFS {
	fsys := fstest.MapFS{
		"1_users.sql": &fstest.MapFile{Data: []byte(repeatableVersionedUp)},
	}
	for name, body := range repeatables {
		fsys[name] = &fstest.MapFile{Data: []byte(body)}
	}
	return fsys
}

// runAtlasUp runs one up over the Atlas directory fsys into the Atlas
// revision table at dbPath, with the provider options given.
func runAtlasUp(c *qt.C, dbPath string, fsys fstest.MapFS, opts ...migrator.FSProviderOption) error {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	opts = append([]migrator.FSProviderOption{migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas)}, opts...)
	mig, err := migrator.NewFSMigrator(conn, fsys, opts...)
	c.Assert(err, qt.IsNil)
	return mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).
		MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{})
}

// removeAtlasRepeatableRecord removes the row of identity from the record
// beside the Atlas revision table at dbPath, leaving the table.
func removeAtlasRepeatableRecord(c *qt.C, dbPath string, fsys fstest.MapFS, identity string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	mig, err := migrator.NewFSMigrator(conn, fsys,
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas), migrator.WithAtlasRepeatableMigrations())
	c.Assert(err, qt.IsNil)
	_, err = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).RemoveRepeatableRecord(
		c.Context(), migrator.RemoveRepeatableRecordOptions{Identity: identity, Force: true})
	c.Assert(err, qt.IsNil)
}

func TestAtlasRepeatableMigrations_HappyPath(t *testing.T) {
	t.Run("the Atlas revision format keeps the record beside atlas_schema_revisions", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		_, mig := openRepeatableMigrator(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp}))

		err := mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).MigrateUpWithOptions(
			c.Context(), migrator.MigrateUpOptions{})

		c.Assert(err, qt.IsNil)
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names"})
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "atlas_schema_revisions_repeatable"), qt.IsTrue)
	})

	t.Run("an Atlas directory reads R__ as a repeatable migration that runs again when it changes", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		first := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})
		changed := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewChangedUp})

		c.Assert(runAtlasUp(c, dbPath, first, migrator.WithAtlasRepeatableMigrations()), qt.IsNil)
		c.Assert(runAtlasUp(c, dbPath, first, migrator.WithAtlasRepeatableMigrations()), qt.IsNil)
		c.Assert(runAtlasUp(c, dbPath, changed, migrator.WithAtlasRepeatableMigrations()), qt.IsNil)

		c.Assert(migrationtest.AtlasVersions(c, migrationtest.SQLite(c, dbPath)), qt.DeepEquals, []string{"1"})
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names", "user_names"})
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "atlas_schema_revisions_repeatable"), qt.IsTrue)
	})

	t.Run("an empty record does not stop the Atlas reading", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})
		c.Assert(runAtlasUp(c, dbPath, fsys, migrator.WithAtlasRepeatableMigrations()), qt.IsNil)
		removeAtlasRepeatableRecord(c, dbPath, fsys, "user_names")

		err := runAtlasUp(c, dbPath, fsys)

		c.Assert(err, qt.IsNil)
		c.Assert(migrationtest.AtlasVersions(c, migrationtest.SQLite(c, dbPath)), qt.DeepEquals, []string{"1", "R"})
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names", "user_names"})
	})

	t.Run("a table named like the record without its key column is not read as one", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		execOn(c, dbPath, "CREATE TABLE atlas_schema_revisions_repeatable (id INTEGER)")
		fsys := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})

		err := runAtlasUp(c, dbPath, fsys)

		c.Assert(err, qt.IsNil)
		c.Assert(migrationtest.AtlasVersions(c, migrationtest.SQLite(c, dbPath)), qt.DeepEquals, []string{"1", "R"})
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "atlas_schema_revisions_repeatable"), qt.IsTrue)
	})

	t.Run("without the option R__ stays the one-time version R", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		first := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})

		c.Assert(runAtlasUp(c, dbPath, first, migrator.WithRepeatableMigrations()), qt.IsNil)

		c.Assert(migrationtest.AtlasVersions(c, migrationtest.SQLite(c, dbPath)), qt.DeepEquals, []string{"1", "R"})
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names"})
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "atlas_schema_revisions_repeatable"), qt.IsFalse)
	})
}

func TestAtlasRepeatableMigrations_FailurePath(t *testing.T) {
	t.Run("a revision table that records version R is refused before anything runs", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})
		c.Assert(runAtlasUp(c, dbPath, fsys), qt.IsNil)

		err := runAtlasUp(c, dbPath, fsys, migrator.WithAtlasRepeatableMigrations())

		refusal, ok := errors.AsType[*migrator.AtlasRepeatableVersionError](err)
		c.Assert(ok, qt.IsTrue, qt.Commentf("%v", err))
		c.Assert(refusal.Identities, qt.DeepEquals, []string{"user_names"})
		c.Assert(refusal.Description, qt.Equals, "user_names")
		c.Assert(err, qt.ErrorMatches, `the revision table "atlas_schema_revisions" records version R .* delete the row with version 'R' from "atlas_schema_revisions" .*`)
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names"})
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "atlas_schema_revisions_repeatable"), qt.IsFalse)
	})

	t.Run("a record the Atlas reading does not read is refused before anything runs", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})
		c.Assert(runAtlasUp(c, dbPath, fsys, migrator.WithAtlasRepeatableMigrations()), qt.IsNil)

		err := runAtlasUp(c, dbPath, fsys)

		refusal, ok := errors.AsType[*migrator.AtlasRepeatableRecordError](err)
		c.Assert(ok, qt.IsTrue, qt.Commentf("%v", err))
		c.Assert(refusal.Identities, qt.DeepEquals, []string{"user_names"})
		c.Assert(refusal.Table, qt.Equals, `"atlas_schema_revisions_repeatable"`)
		c.Assert(err, qt.ErrorMatches, `this database records repeatable migrations user_names in "atlas_schema_revisions_repeatable", which this run does not read: .*`)
		c.Assert(migrationtest.AtlasVersions(c, migrationtest.SQLite(c, dbPath)), qt.DeepEquals, []string{"1"})
		c.Assert(repeatableAudit(c, dbPath), qt.DeepEquals, []string{"user_names"})
	})

	t.Run("a directory not read in the Atlas format is refused", func(t *testing.T) {
		c := qt.New(t)

		provider, err := migrator.NewFSMigrationProvider(
			repeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp}),
			migrator.WithAtlasRepeatableMigrations(),
		)

		c.Assert(err, qt.ErrorMatches, `repeatable migrations in the Atlas reading need a directory read in the Atlas format, not ""`)
		c.Assert(provider, qt.IsNil)
	})
}
