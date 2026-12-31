//go:build integration

package integration_test

import (
	"os"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Oracle moves a tag with MERGE. ClickHouse appends versions to a replacing
// table. Both paths must resolve one current version and honor a deletion.
func TestOracleMigrationTagsE2E(t *testing.T) {
	c := qt.New(t)
	checkMigrationTags(c, oracleDevDatabase(c))
}

func TestClickHouseMigrationTagsE2E(t *testing.T) {
	c := qt.New(t)
	checkMigrationTags(c, clickHouseDevDatabase(c))
}

func checkMigrationTags(c *qt.C, database devDialectDatabase) {
	c.Helper()
	runner := migrator.NewMigrator(database.conn, nil)
	ctx := c.Context()

	c.Assert(runner.RecordMigrationTag(ctx, "release", 1), qt.IsNil)
	c.Assert(runner.RecordMigrationTag(ctx, "release", 2), qt.IsNil)
	version, err := runner.ResolveMigrationTag(ctx, "release")
	c.Assert(err, qt.IsNil)
	c.Assert(version, qt.Equals, int64(2))

	tags, err := runner.MigrationTags(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(tags, qt.HasLen, 1)
	c.Assert(tags[0].Tag, qt.Equals, "release")
	c.Assert(tags[0].Version, qt.Equals, int64(2))

	c.Assert(runner.DeleteMigrationTag(ctx, "release"), qt.IsNil)
	_, err = runner.ResolveMigrationTag(ctx, "release")
	c.Assert(err, qt.ErrorIs, migrator.ErrMigrationTagNotFound)
	c.Assert(runner.DeleteMigrationTag(ctx, "release"), qt.ErrorIs, migrator.ErrMigrationTagNotFound)
	c.Assert(runner.RecordMigrationTag(ctx, "release", 3), qt.IsNil)
	version, err = runner.ResolveMigrationTag(ctx, "release")
	c.Assert(err, qt.IsNil)
	c.Assert(version, qt.Equals, int64(3))
}

// `ptah migrations tag` loads no directory, so it asks the revision table
// whether a number names a migration. The table keeps v2 for v2_b.sql, and the
// command has to read that on each engine, in the type the engine gives the
// version column, and record nothing.
func TestMigrationTagRefusedOverAPositionedHistoryE2E(t *testing.T) {
	for _, engine := range []dbtarget.Engine{
		dbtarget.PostgreSQL, dbtarget.MySQL, dbtarget.MariaDB, dbtarget.CockroachDB,
		dbtarget.ClickHouse, dbtarget.SQLServer,
	} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := dbtarget.Scratch(c, engine)
			conn, err := dbschema.ConnectToDatabase(t.Context(), target)
			c.Assert(err, qt.IsNil)
			t.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
			files, err := migrator.NewFSMigrator(conn, fstest.MapFS{
				"1_a.sql":  &fstest.MapFile{Data: []byte("SELECT 1;\n")},
				"v2_b.sql": &fstest.MapFile{Data: []byte("SELECT 1;\n")},
			}, migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
			c.Assert(err, qt.IsNil)
			history := files.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
			c.Assert(history.MigrateUp(t.Context()), qt.IsNil)
			tag := func(args ...string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: t.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())},
					append([]string{"migrations", "tag", "--db-url", target, "--revision-format", "atlas"}, args...)...)
			}

			numbered := tag("rel", "--version", "2")
			current := tag("rel")
			listed := tag()

			for _, refused := range []clirun.Result{numbered, current} {
				c.Assert(refused.ExitCode, qt.Equals, 2)
				c.Assert(refused.Stderr, qt.Contains,
					`a migration tag records a version number, and this history holds the version "v2"`)
			}
			c.Assert(listed.ExitCode, qt.Equals, 0, qt.Commentf("%s", listed.Stderr))
			c.Assert(listed.Stdout, qt.Equals, "No migration tags recorded.\n")
		})
	}
}
