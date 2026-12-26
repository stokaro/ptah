//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestMigrateApplyRunsADbmateFileOutsideATransactionE2E applies a dbmate
// migration that sets transaction:false, once as a dbmate directory and once
// after ptah-compat migrate import. PostgreSQL refuses CREATE INDEX CONCURRENTLY
// inside a transaction, so the index exists only where the option arrived.
func TestMigrateApplyRunsADbmateFileOutsideATransactionE2E(t *testing.T) {
	const migration = "-- migrate:up transaction:false\nCREATE INDEX CONCURRENTLY dbmate_i ON dbmate_t (id);\n" +
		"-- migrate:down transaction:false\nDROP INDEX CONCURRENTLY dbmate_i;\n"

	// prepare returns the source directory with its URL.
	prepare := func(c *qt.C) (source, sourceURL string) {
		source = filepath.Join(c.TempDir(), "source")
		c.Assert(os.MkdirAll(source, 0o750), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(source, "1_table.sql"),
			[]byte("-- migrate:up\nCREATE TABLE dbmate_t (id int);\n-- migrate:down\nDROP TABLE dbmate_t;\n"), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(source, "2_index.sql"), []byte(migration), 0o600), qt.IsNil)
		sourceURL = "file://" + filepath.ToSlash(source) + "?format=dbmate"
		hashed, err := runCompatVerb("migrate", "hash", "--dir", sourceURL)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", hashed))
		return source, sourceURL
	}
	applyAndCount := func(c *qt.C, dirURL string) (indexes int) {
		target := probeEscapeTargets[dbtarget.PostgreSQL](c)
		applied, err := runCompatVerb("migrate", "apply", "--dir", dirURL, "--url", target.url)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
		db, err := sql.Open(target.driver, target.driverURL)
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
		c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM pg_indexes WHERE indexname = 'dbmate_i'").Scan(&indexes),
			qt.IsNil)
		return indexes
	}

	t.Run("the dbmate directory", func(t *testing.T) {
		c := qt.New(t)
		_, sourceURL := prepare(c)
		c.Assert(applyAndCount(c, sourceURL), qt.Equals, 1)
	})
	t.Run("the imported directory", func(t *testing.T) {
		c := qt.New(t)
		source, sourceURL := prepare(c)
		outURL := "file://" + filepath.ToSlash(filepath.Join(filepath.Dir(source), "out"))
		imported, err := runCompatVerb("migrate", "import", "--from", sourceURL, "--to", outURL)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", imported))
		c.Assert(applyAndCount(c, outURL), qt.Equals, 1)
	})
}
