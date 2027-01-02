package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

func directoryHistories(c *qt.C, files map[string]string, opts ...migrator.FSProviderOption) ([]migrator.AppliedHistory, error) {
	c.Helper()
	directory := make(fstest.MapFS, len(files))
	for name, content := range files {
		directory[name] = &fstest.MapFile{Data: []byte(content)}
	}
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite:///:memory:")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	mig, err := migrator.NewFSMigrator(conn, directory, opts...)
	c.Assert(err, qt.IsNil)
	return mig.DirectoryHistories()
}

// The checkpoint starts a second history. A database that ran the files has the
// first one, which leaves the checkpoint out as an up run does.
func TestDirectoryHistories_HappyPath(t *testing.T) {
	c := qt.New(t)
	histories, err := directoryHistories(c, map[string]string{
		"0000000001_a.up.sql": "CREATE TABLE a (id INT);", "0000000001_a.down.sql": "DROP TABLE a;",
		"0000000002_old.checkpoint.up.sql": "CREATE TABLE a (id INT);", "0000000002_old.checkpoint.down.sql": "DROP TABLE a;",
		"0000000003_b.up.sql": "CREATE TABLE b (id INT);", "0000000003_b.down.sql": "DROP TABLE b;",
		"0000000004_all.checkpoint.up.sql": "CREATE TABLE a (id INT); CREATE TABLE b (id INT);", "0000000004_all.checkpoint.down.sql": "DROP TABLE b; DROP TABLE a;",
		"0000000005_c.up.sql": "CREATE TABLE c (id INT);", "0000000005_c.down.sql": "DROP TABLE c;",
		"R__view.sql": "CREATE VIEW v AS SELECT 1;",
	}, migrator.WithRepeatableMigrations())

	c.Assert(err, qt.IsNil)
	c.Assert(histories, qt.HasLen, 2)
	c.Assert(histories[0].VersionKeys(), qt.DeepEquals, []string{"1", "3", "5"})
	c.Assert(histories[1].VersionKeys(), qt.DeepEquals, []string{"4", "5"})
	for _, history := range histories {
		c.Assert(history.Repeatables, qt.HasLen, 1)
		c.Assert(history.Repeatables[0].Path, qt.Equals, "R__view.sql")
	}
}

func TestDirectoryHistories_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := directoryHistories(c, map[string]string{
		"1_a.sql": "CREATE TABLE a (id INT);", "2R_view.sql": "CREATE VIEW v AS SELECT 1;",
	}, migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
	c.Assert(err, qt.ErrorMatches, "the applied history cannot be replayed: version 2R: it is a repeatable migration, .*")
}

func TestAppliedHistoryFingerprint(t *testing.T) {
	c := qt.New(t)
	first := &migrator.Migration{Version: 1, UpSQL: "CREATE TABLE a (id INT);"}
	second := &migrator.Migration{Version: 2, UpSQL: "CREATE TABLE b (id INT);"}
	repeatable := migrator.AppliedRepeatable{Identity: "view", Checksum: "one"}
	base := must.Must(migrator.AppliedHistory{Migrations: []*migrator.Migration{first, second}}.Fingerprint())

	same := must.Must(migrator.AppliedHistory{Migrations: []*migrator.Migration{
		{Version: 1, Description: "renamed", UpSQL: first.UpSQL, DownSQL: "DROP TABLE a;"}, second,
	}}.Fingerprint())
	c.Assert(same, qt.Equals, base)

	for name, other := range map[string]migrator.AppliedHistory{
		"fewer migrations":    {Migrations: []*migrator.Migration{first}},
		"another body":        {Migrations: []*migrator.Migration{first, {Version: 2, UpSQL: "CREATE TABLE b (id BIGINT);"}}},
		"another version":     {Migrations: []*migrator.Migration{first, {Version: 3, UpSQL: second.UpSQL}}},
		"another tx mode":     {Migrations: []*migrator.Migration{first, {Version: 2, UpSQL: second.UpSQL, UpTxMode: migrationfile.FileTxModeNone}}},
		"another order":       {Migrations: []*migrator.Migration{second, first}},
		"a repeatable":        {Migrations: []*migrator.Migration{first, second}, Repeatables: []migrator.AppliedRepeatable{repeatable}},
		"nothing was applied": {},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(must.Must(other.Fingerprint()), qt.Not(qt.Equals), base)
		})
	}

	_, err := migrator.AppliedHistory{Migrations: []*migrator.Migration{{Version: 7}}}.Fingerprint()
	c.Assert(err, qt.ErrorMatches, "migration 7 has no SQL to identify it by")
}
