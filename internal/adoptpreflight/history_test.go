package adoptpreflight_test

import (
	"fmt"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/adoptpreflight"
	"ptah.run/migration/migrator"
)

func history(c *qt.C) (adoptpreflight.Options, *migrator.Migrator) {
	c.Helper()
	url := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "history.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	m := migrator.NewMigrator(conn, migrator.NewRegisteredMigrationProvider(
		migrator.CreateMigrationFromSQL(1, "users", "CREATE TABLE users (id INTEGER);", "DROP TABLE missing;"),
	))
	return adoptpreflight.Options{Conn: conn, DatabaseURL: url}, m
}

func TestAnalyze_NativeHistory(t *testing.T) {
	c := qt.New(t)
	opts, m := history(c)
	c.Assert(m.MigrateUp(c.Context()), qt.IsNil)
	report, err := adoptpreflight.Analyze(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Revisions, qt.Equals, 1)
	c.Assert(fmt.Sprint(report.Findings), qt.Contains, "every recorded revision was written by Ptah")
}

func TestAnalyze_NativeBaseline(t *testing.T) {
	c := qt.New(t)
	opts, m := history(c)
	c.Assert(m.Baseline(c.Context(), 1), qt.IsNil)
	report, err := adoptpreflight.Analyze(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Revisions, qt.Equals, 1)
	c.Assert(fmt.Sprint(report.Findings), qt.Contains, "does not record whether a revision was baselined")
	c.Assert(fmt.Sprint(report.Findings), qt.Contains, "every recorded revision was written by Ptah")
}

func TestAnalyze_AtlasRollbackBesideAnotherToolsTable(t *testing.T) {
	c := qt.New(t)
	opts, m := history(c)
	m = m.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(m.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(m.MigrateDown(c.Context()), qt.IsNotNil)
	_, err := opts.Conn.ExecContext(c.Context(), "CREATE TABLE schema_migrations(version bigint PRIMARY KEY, dirty boolean NOT NULL)")
	c.Assert(err, qt.IsNil)
	report, err := adoptpreflight.Analyze(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Revisions, qt.Equals, 1)
	c.Assert(report.Refused, qt.IsTrue)
	c.Assert(report.Format, qt.Equals, "atlas")
	c.Assert(fmt.Sprint(report.Findings), qt.Contains, "every recorded revision was written by Ptah")
}

func TestAnalyze_UnrelatedNativeName(t *testing.T) {
	c := qt.New(t)
	opts, _ := history(c)
	_, err := opts.Conn.ExecContext(c.Context(), "CREATE TABLE schema_migrations(version varchar NOT NULL PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	report, err := adoptpreflight.Analyze(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Refused, qt.IsTrue)
	c.Assert(report.Findings[0].Summary, qt.Contains, "schema_migrations is not a Ptah revision table")
	c.Assert(report.Findings[0].Detail, qt.Contains, "migration.revisions_table")
}

func TestAnalyze_BothHistories(t *testing.T) {
	c := qt.New(t)
	opts, m := history(c)
	c.Assert(m.Initialize(c.Context()), qt.IsNil)
	c.Assert(m.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).Initialize(c.Context()), qt.IsNil)
	report, err := adoptpreflight.Analyze(c.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Refused, qt.IsTrue)
	c.Assert(report.Findings[0].Summary, qt.Contains, "two migration histories")
}
