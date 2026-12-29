package generator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
)

func TestWriteMigrationPair_NonpositiveVersion(t *testing.T) {
	c := qt.New(t)
	for _, version := range []int64{0, -1} {
		_, _, err := generator.WriteDataMigrationFiles(t.TempDir(), version, "a", "SELECT 1;", "SELECT 2;")
		c.Assert(err, qt.ErrorMatches, ".*migration versions start at 1")
		_, _, err = generator.WriteCheckpointFilesWithOptions(t.TempDir(), version, "a", "SELECT 1;", "SELECT 2;", generator.CheckpointWriteOptions{})
		c.Assert(err, qt.ErrorMatches, ".*migration versions start at 1")
	}
}

func TestDiscover_ZeroVersion(t *testing.T) {
	c := qt.New(t)
	files := fstest.MapFS{"0000000000_init.up.sql": {}, "0000000001_next.up.sql": {}}
	_, err := migrationfile.Discover(files, migrationfile.DirFormatPtah)
	c.Assert(err, qt.ErrorMatches, "0000000000_init.up.sql: migration versions start at 1")
}
