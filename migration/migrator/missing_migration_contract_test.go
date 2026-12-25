package migrator_test

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// VerifyAppliedChecksums is the adoption verifier as well as the read-only half
// of what an apply does, and the two want different answers about a revision
// with no file. After a takeover the history is native, so the verifier reports
// it whatever format the rows are in today; the apply over an Atlas history is
// what may proceed (stokaro/ptah#3442).

func TestVerifyAppliedChecksums_AnAtlasHistoryStillReportsAMissingMigration(t *testing.T) {
	c := qt.New(t)
	dir := writeAtlasDirectory(c)
	conn := sqliteConnection(c, "atlas-missing.db")
	c.Assert(atlasMigratorOver(c, dir, conn).MigrateUp(c.Context()), qt.IsNil)
	c.Assert(os.Remove(filepath.Join(dir, "20240102000000_orders.sql")), qt.IsNil)
	mig := atlasMigratorOver(c, dir, conn)

	reconcile, err := mig.VerifyAppliedChecksums(c.Context())

	c.Assert(err, qt.ErrorMatches,
		`migration 20240102000000 is recorded as applied and this directory has no file for it.*`)
	c.Assert(reconcile, qt.IsFalse)
	c.Assert(mig.AppliesOverMissingMigration(err), qt.IsTrue)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
}

func TestVerifyAppliedChecksums_AnIntactAtlasHistoryIsSilent(t *testing.T) {
	c := qt.New(t)
	dir := writeAtlasDirectory(c)
	conn := sqliteConnection(c, "atlas-intact.db")
	c.Assert(atlasMigratorOver(c, dir, conn).MigrateUp(c.Context()), qt.IsNil)
	mig := atlasMigratorOver(c, dir, conn)

	reconcile, err := mig.VerifyAppliedChecksums(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(reconcile, qt.IsFalse)
	c.Assert(mig.AppliesOverMissingMigration(err), qt.IsFalse)
}

// An apply proceeds over a missing file and never over an edited one, and a
// history can have both. An atlas.sum hash of a file covers every file that
// sorts before it, so an edit is provable where the file sorts before the
// missing one. Without atlas.sum the hash covers the file alone.
func TestMigrateUp_AMissingMigrationDoesNotHideAnEditedOne_FailurePath(t *testing.T) {
	const (
		users  = "20240101000000_users.sql"
		orders = "20240102000000_orders.sql"
		items  = "20240103000000_items.sql"
	)
	tests := []struct {
		name            string
		hash            func(c *qt.C, dir string)
		edited, removed string
		pending         string
		wantVersion     int64
	}{
		{
			name: "atlas.sum, a migration is pending", hash: writeAtlasSum,
			edited: users, removed: orders, pending: "CREATE TABLE items (id INTEGER PRIMARY KEY);\n",
			wantVersion: 20240101000000,
		},
		{
			name: "atlas.sum, nothing is pending", hash: writeAtlasSum,
			edited: users, removed: orders, wantVersion: 20240101000000,
		},
		{
			name: "no atlas.sum, the edited file sorts first", hash: leaveUnhashed,
			edited: users, removed: orders, wantVersion: 20240101000000,
		},
		{
			name: "no atlas.sum, the edited file sorts last", hash: leaveUnhashed,
			edited: orders, removed: users, wantVersion: 20240102000000,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeAtlasDirectory(c)
			test.hash(c, dir)
			conn := sqliteConnection(c, "atlas-edited-and-missing.db")
			c.Assert(atlasMigratorOver(c, dir, conn).MigrateUp(c.Context()), qt.IsNil)
			c.Assert(os.Remove(filepath.Join(dir, test.removed)), qt.IsNil)
			writeAtlasFiles(c, dir, map[string]string{
				test.edited: "CREATE TABLE edited (id INTEGER PRIMARY KEY);\n",
				items:       test.pending,
			})
			test.hash(c, dir)
			mig := atlasMigratorOver(c, dir, conn)

			_, err := mig.VerifyAppliedChecksums(c.Context())

			var mismatch *migrator.ChecksumMismatchError
			c.Assert(err, qt.ErrorAs, &mismatch)
			c.Assert(mismatch.Version, qt.Equals, test.wantVersion)
			c.Assert(mig.AppliesOverMissingMigration(err), qt.IsFalse)
			c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `migration \d+ checksum mismatch: .*`)
			c.Assert(noTransactionTableExists(c, conn, "items"), qt.IsFalse)
		})
	}
}

// writeAtlasSum hashes dir as `migrate hash` does.
func writeAtlasSum(c *qt.C, dir string) {
	c.Helper()
	sum, err := migratesum.ComputeWithFormat(os.DirFS(dir), migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, migratesum.AtlasFileName), sum.Bytes(), 0o600), qt.IsNil)
}

// leaveUnhashed keeps dir without an atlas.sum file.
func leaveUnhashed(*qt.C, string) {}

// The hash of a file that sorts after the missing one changes when that file
// goes, whether or not it was edited, so nothing is claimed about it.
func TestMigrateUp_AMissingMigrationExplainsALaterMismatch_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := writeAtlasDirectory(c)
	writeAtlasSum(c, dir)
	conn := sqliteConnection(c, "atlas-missing-first.db")
	c.Assert(atlasMigratorOver(c, dir, conn).MigrateUp(c.Context()), qt.IsNil)
	c.Assert(os.Remove(filepath.Join(dir, "20240101000000_users.sql")), qt.IsNil)
	writeAtlasFiles(c, dir, map[string]string{
		"20240103000000_items.sql": "CREATE TABLE items (id INTEGER PRIMARY KEY);\n",
	})
	writeAtlasSum(c, dir)
	mig := atlasMigratorOver(c, dir, conn)

	_, err := mig.VerifyAppliedChecksums(c.Context())

	c.Assert(mig.AppliesOverMissingMigration(err), qt.IsTrue)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(noTransactionTableExists(c, conn, "items"), qt.IsTrue)
}

// writeAtlasDirectory writes the single-file layout an Atlas directory uses.
func writeAtlasDirectory(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	writeAtlasFiles(c, dir, map[string]string{
		"20240101000000_users.sql":  "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"20240102000000_orders.sql": "CREATE TABLE orders (id INTEGER PRIMARY KEY);\n",
	})
	return dir
}

// writeAtlasFiles writes the files that have a content.
func writeAtlasFiles(c *qt.C, dir string, files map[string]string) {
	c.Helper()
	maps.DeleteFunc(files, func(_, content string) bool { return content == "" })
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
}

// atlasMigratorOver reads the directory in the Atlas layout and records in the
// Atlas revision table, which is the pair the format rule is about.
func atlasMigratorOver(c *qt.C, dir string, conn *dbschema.DatabaseConnection) *migrator.Migrator {
	c.Helper()
	mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir),
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
	c.Assert(err, qt.IsNil)
	return mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
}
