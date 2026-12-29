//go:build integration

package migrator_test

import (
	"bytes"
	"log/slog"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

func TestMigrationSettings_HeaderWarning(t *testing.T) {
	c := qt.New(t)
	conn := openDirectiveBoundarySQLite(c)
	defer dbschema.CloseAndWarn(conn)
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{"0000000001_a.down.sql": {Data: []byte("DROP TABLE a;")}, "0000000001_a.up.sql": {Data: []byte("-- comment\n-- +ptah lock_timout=5s no-transaction=true\nCREATE TABLE t(id integer);")}})
	c.Assert(err, qt.IsNil)
	var b bytes.Buffer
	c.Assert(mig.WithLogger(slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelWarn}))).MigrateUp(t.Context()), qt.IsNil)
	c.Assert(b.String(), qt.Contains, "file=0000000001_a.up.sql")
	c.Assert(b.String(), qt.Contains, "line=2")
	c.Assert(b.String(), qt.Contains, "key=lock_timout")
	c.Assert(b.String(), qt.Contains, "key=no-transaction")
}

func TestMigrationSettings_EmbeddedRepeatables(t *testing.T) {
	c := qt.New(t)
	conn := openDirectiveBoundarySQLite(c)
	defer dbschema.CloseAndWarn(conn)
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"0000000001_a.down.sql": {Data: []byte("DROP TABLE a;")}, "0000000001_a.up.sql": {Data: []byte("CREATE TABLE a(id integer);")},
		"R__seed.sql": {Data: []byte("CREATE TABLE seeded AS SELECT * FROM a;")},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
	c.Assert(directiveBoundaryTableExists(c, conn, "seeded"), qt.IsTrue)
	status, err := mig.GetMigrationStatus(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(status.Repeatables, qt.HasLen, 1)
}

func TestMigrationSettings_RejectInvalidOptions(t *testing.T) {
	for _, test := range []struct {
		name   string
		format migrator.RevisionTableFormat
		order  migrator.ExecOrder
		want   string
	}{
		{"format", "Atlas", "", ".*invalid revision.*Atlas.*ptah.*atlas.*"},
		{"order", "", "Non-Linear", ".*invalid exec.*Non-Linear.*linear.*non-linear.*"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openDirectiveBoundarySQLite(c)
			defer dbschema.CloseAndWarn(conn)
			mig := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider()).WithRevisionTableFormat(test.format).WithExecOrder(test.order)
			c.Assert(mig.MigrateUp(t.Context()), qt.ErrorMatches, test.want)
			c.Assert(directiveBoundaryTableExists(c, conn, "schema_migrations"), qt.IsFalse)
		})
	}
}

func TestMigrationSettings_IndependentLogs(t *testing.T) {
	c := qt.New(t)
	conn := openDirectiveBoundarySQLite(c)
	defer dbschema.CloseAndWarn(conn)
	base := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(migrator.CreateMigrationFromSQL(1, "probe", "SELECT 1;", "SELECT 1;")))
	for _, name := range []string{"one", "two"} {
		c.Assert(base.WithMigrationsTable("", name).MigrateUp(t.Context()), qt.IsNil)
		var entries int
		c.Assert(conn.QueryRowContext(t.Context(), "SELECT count(*) FROM "+name+"_log").Scan(&entries), qt.IsNil)
		c.Assert(entries, qt.Equals, 2)
	}
}

func TestMigrationSettings_ExplicitTableAndFormat(t *testing.T) {
	for _, test := range []struct {
		name, explicit string
		last           migrator.RevisionTableFormat
	}{
		{"explicit", "schema_migrations", migrator.RevisionTableFormatAtlas},
		{"implicit", "", migrator.RevisionTableFormatPtah},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := openDirectiveBoundarySQLite(c)
			defer dbschema.CloseAndWarn(conn)
			mig := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(migrator.CreateMigrationFromSQL(1, "probe", "SELECT 1;", "SELECT 1;"))).WithMigrationsTable("", test.explicit).WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).WithRevisionTableFormat(test.last)
			c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
			c.Assert(directiveBoundaryTableExists(c, conn, "schema_migrations"), qt.IsTrue)
			c.Assert(directiveBoundaryTableExists(c, conn, "atlas_schema_revisions"), qt.IsFalse)
		})
	}
}

func TestMigrationSettings_DeferLaterRollbackChecks(t *testing.T) {
	c := qt.New(t)
	conn := openDirectiveBoundarySQLite(c)
	defer dbschema.CloseAndWarn(conn)
	mig := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(
		migrator.CreateMigrationFromSQL(1, "a", "CREATE TABLE a(id integer);", "-- +ptah check name=\"b_gone\" assert=\"SELECT count(*) = 0 FROM sqlite_master WHERE name = 'b'\"\nDROP TABLE a;"),
		migrator.CreateMigrationFromSQL(2, "b", "CREATE TABLE b(id integer);", "DROP TABLE b;"),
	))
	c.Assert(mig.MigrateUp(t.Context()), qt.IsNil)
	conn.SchemaWriter().SetDryRun(true)
	var b bytes.Buffer
	c.Assert(mig.WithLogger(slog.New(slog.NewTextHandler(&b, nil))).MigrateDownTo(t.Context(), 0), qt.IsNil)
	c.Assert(b.String(), qt.Contains, "Deferred pre-migration checks")
	c.Assert(b.String(), qt.Contains, "version=1")
	c.Assert(directiveBoundaryTableExists(c, conn, "b"), qt.IsTrue)
	conn.SchemaWriter().SetDryRun(false)
	c.Assert(mig.MigrateDownTo(t.Context(), 0), qt.IsNil)
	c.Assert(directiveBoundaryTableExists(c, conn, "a"), qt.IsFalse)
}
