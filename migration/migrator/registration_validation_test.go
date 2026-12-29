package migrator_test

import (
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/migration/migrator"
)

type givenMigrations []*migrator.Migration

func (g givenMigrations) Migrations() []*migrator.Migration { return g }

func registrationDatabase(c *qt.C) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "registration.db")))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

func TestMigrateUp_ProviderVersions(t *testing.T) {
	first := migrator.CreateMigrationFromSQL(1, "a", "CREATE TABLE a(id int);", "DROP TABLE a;")
	duplicate := migrator.NewRegisteredMigrationProvider(first)
	duplicate.Register(migrator.CreateMigrationFromSQL(1, "b", "CREATE TABLE b(id int);", "DROP TABLE b;"))
	for _, test := range []struct {
		name     string
		provider migrator.MigrationProvider
		want     string
	}{
		{"duplicate", duplicate, ".*duplicate migration version 1"},
		{"negative", migrator.NewRegisteredMigrationProvider(&migrator.Migration{Version: -5}), ".*migration version -5: versions start at 1"},
		{"zero", migrator.NewRegisteredMigrationProvider(&migrator.Migration{}), ".*migration version 0: versions start at 1"},
		{"unsorted", givenMigrations{{Version: 3}, first}, ".*migration version 1 follows 3.*"},
		{"nil", migrator.NewRegisteredMigrationProvider(first, nil), ".*migration provider entry 1 is nil"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := registrationDatabase(c)
			err := migrator.NewMigrator(conn, test.provider).MigrateUp(c.Context())
			c.Assert(err, qt.ErrorMatches, test.want)
			var tables int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM sqlite_master WHERE type='table'").Scan(&tables), qt.IsNil)
			c.Assert(tables, qt.Equals, 0)
		})
	}
}

func TestMigrateUp_MissingFunction(t *testing.T) {
	c := qt.New(t)
	conn := registrationDatabase(c)
	m := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(
		migrator.CreateMigrationFromSQL(1, "a", "CREATE TABLE a(id int);", "DROP TABLE a;"),
		&migrator.Migration{Version: 2, Description: "b", UpSQL: "CREATE TABLE b(id int);"},
	))
	c.Assert(m.MigrateUp(c.Context()), qt.ErrorMatches, ".*migration 2 has no Up function.*")
	revisions, err := m.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 0)
	log, err := m.MigrationLog(c.Context(), 0)
	c.Assert(err, qt.IsNil)
	c.Assert(log, qt.HasLen, 0)
}

func TestMigrateDown_MissingFunction(t *testing.T) {
	c := qt.New(t)
	conn := registrationDatabase(c)
	m := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(
		&migrator.Migration{Version: 1, Description: "a", Up: func(context.Context, *dbschema.DatabaseConnection) error { return nil }},
		migrator.CreateMigrationFromSQL(2, "b", "CREATE TABLE b(id int);", "DROP TABLE b;"),
	))
	c.Assert(m.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(m.MigrateDownTo(c.Context(), 0), qt.ErrorMatches, ".*migration 1 has no Down function.*")
	status, err := m.GetMigrationStatus(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(status.CurrentVersion, qt.Equals, int64(2))
	c.Assert(status.DirtyRevision, qt.IsNil)
}

func TestMigrateUp_TemporaryTrigger(t *testing.T) {
	for _, modifier := range []string{"TEMP", "TEMPORARY"} {
		t.Run(modifier, func(t *testing.T) {
			c := qt.New(t)
			conn := registrationDatabase(c)
			body := "CREATE TABLE t(id int); CREATE TABLE audit(id int); CREATE " + modifier +
				" TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (NEW.id); END; INSERT INTO t VALUES (7);"
			migration := migrator.CreateMigrationFromSQL(1, "audit", body, "DROP TABLE audit; DROP TABLE t;")
			c.Assert(migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(migration)).MigrateUp(c.Context()), qt.IsNil)
			var id int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT id FROM audit").Scan(&id), qt.IsNil)
			c.Assert(id, qt.Equals, 7)
		})
	}
}
