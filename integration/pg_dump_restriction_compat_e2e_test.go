//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreference"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// pgDumpAtlasDirectory writes pgDump18Schema as the one migration of an
// Atlas-format directory under a new temporary directory, and returns that
// directory. The directory is not hashed: each binary hashes it itself.
func pgDumpAtlasDirectory(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "20260101000000_dump.sql"), pgDump18Schema, 0o600), qt.IsNil)
	return dir
}

// pgDumpTargetDatabase creates a PostgreSQL database the test drops, and
// returns its URL and a connection to it.
func pgDumpTargetDatabase(c *qt.C, ctx context.Context, label string) (string, *sql.DB) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	name := fmt.Sprintf("ptah_pg_dump_%s_%d", label, time.Now().UnixNano())
	createE2EDatabase(c, ctx, admin, name)
	c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, name) })
	target := replaceDatabaseName(c, adminURL, name)
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, target))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	return target, db
}

// pgDumpTables counts the tables the dump creates that db holds.
func pgDumpTables(c *qt.C, ctx context.Context, db *sql.DB) int {
	c.Helper()
	var tables int
	c.Assert(db.QueryRowContext(ctx, `
		SELECT count(*) FROM pg_class
		WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' AND relname IN ('authors', 'books')`,
	).Scan(&tables), qt.IsNil)
	return tables
}

// `ptah-compat migrate apply` runs a directory whose one migration is a
// pg_dump 18 file, and sends neither restrict line to the server, in the
// default profile and under PTAH_ATLAS_STRICT_COMPAT=1. The lines are psql
// commands that declare nothing, so refusing them in strict mode would copy a
// failure the file does not cause: the pinned community binary sends the
// first one to the server, and PostgreSQL refuses it
// (TestPgDump18RestrictLinesOnTheCommunityBinaryE2E).
func TestPgDump18RestrictLinesCompatE2E(t *testing.T) {
	profiles := []struct {
		name string
		env  []string
	}{
		{name: "default"},
		{name: "strict", env: []string{"PTAH_ATLAS_STRICT_COMPAT=1"}},
	}
	for _, profile := range profiles {
		t.Run(profile.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
			defer cancel()
			target, db := pgDumpTargetDatabase(c, ctx, "compat")
			dir := pgDumpAtlasDirectory(c)
			options := clirun.Options{Dir: dir, Env: append(clirun.WithoutPtahVariables(os.Environ()), profile.env...)}

			hash := clirun.Run(c, clirun.Compat, options, "migrate", "hash", "--dir", "file://migrations")
			apply := clirun.Run(c, clirun.Compat, options, "migrate", "apply", "--url", target, "--dir", "file://migrations")

			c.Assert(hash.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hash.Stdout, hash.Stderr))
			c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
			c.Assert(apply.Stdout, qt.Not(qt.Contains), `\restrict`)
			c.Assert(pgDumpTables(c, ctx, db), qt.Equals, 2)
		})
	}
}

// TestPgDump18RestrictLinesOnTheCommunityBinaryE2E holds the measurement
// behind TestPgDump18RestrictLinesCompatE2E. The pinned community binary
// sends the `\restrict key` line to the server as part of the statement after
// it, PostgreSQL refuses it with SQLSTATE 42601, and the migration fails.
func TestPgDump18RestrictLinesOnTheCommunityBinaryE2E(t *testing.T) {
	reference := atlasreference.Require(t)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
	defer cancel()
	target, db := pgDumpTargetDatabase(c, ctx, "community")
	dir := pgDumpAtlasDirectory(c)

	_, hashStderr, hashErr := runCLIProcess(ctx, dir, reference, "migrate", "hash", "--dir", "file://migrations")
	applyStdout, applyStderr, applyErr := runCLIProcess(ctx, dir, reference,
		"migrate", "apply", "--url", target, "--dir", "file://migrations")

	c.Assert(exitStatusOf(c, hashErr), qt.Equals, 0, qt.Commentf("stderr:\n%s", hashStderr))
	c.Assert(exitStatusOf(c, applyErr), qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applyStdout, applyStderr))
	c.Assert(applyStderr, qt.Contains, `syntax error at or near "\"`)
	c.Assert(pgDumpTables(c, ctx, db), qt.Equals, 0)
}
