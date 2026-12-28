//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	_ "embed" // The dump is embedded, so the test needs no path to it.
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// pgDump18Schema is `pg_dump --schema-only --no-owner --no-privileges` of a
// small database, written by pg_dump 18.7 and left as it wrote it: a
// `\restrict key` line opens it and an `\unrestrict key` line ends it. Both
// are psql meta-commands.
//
//go:embed testdata/pg-dump-18/schema.sql
var pgDump18Schema []byte

// A migration holding the dump runs its statements and sends neither line to
// the server, under `migrations up`, under the dev replay of `migrations
// validate` and under the shadow replay of `migrations generate`. Sent, the
// first line fails the migration with `syntax error at or near "\"` (SQLSTATE
// 42601).
func TestPgDump18RestrictLinesE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
	defer cancel()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	suffix := time.Now().UnixNano()
	databases := make(map[string]string)
	for _, role := range []string{"target", "dev", "shadow"} {
		name := fmt.Sprintf("ptah_pg_dump_restrict_%s_%d", role, suffix)
		createE2EDatabase(c, ctx, admin, name)
		c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, name) })
		databases[role] = replaceDatabaseName(c, adminURL, name)
	}
	dir := c.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_dump.up.sql"), pgDump18Schema, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_dump.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	desired := filepath.Join(dir, "desired.sql")
	c.Assert(os.WriteFile(desired, append(slices.Clip(pgDump18Schema), "CREATE TABLE public.extra (id integer PRIMARY KEY);\n"...), 0o600), qt.IsNil)

	up := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"migrations", "up", "--db-url", databases["target"], "--migrations-dir", migrations)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	hash := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "migrations", "hash", "--migrations-dir", migrations)
	c.Assert(hash.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hash.Stdout, hash.Stderr))
	validate := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"migrations", "validate", "--dev-url", databases["dev"], "--migrations-dir", migrations)
	c.Assert(validate.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", validate.Stdout, validate.Stderr))
	c.Assert(validate.Stdout, qt.Contains, "OK: migration SQL validated on dev database")
	generate := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"migrations", "generate", "--db-url", databases["target"], "--schema-file", desired,
		"--migrations-dir", migrations, "--shadow-db", databases["shadow"], "--name", "extra")
	c.Assert(generate.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generate.Stdout, generate.Stderr))
	c.Assert(generate.Stdout, qt.Contains, "Generated migration files")

	target, err := sql.Open("pgx", postgresFamilyDriverURL(c, databases["target"]))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(target.Close(), qt.IsNil) })
	var relations, enums int
	c.Assert(target.QueryRowContext(ctx, `
		SELECT count(*) FROM pg_class
		WHERE relnamespace = 'public'::regnamespace
		  AND relname IN ('authors', 'books', 'books_id_seq', 'books_title_idx', 'book_titles')`,
	).Scan(&relations), qt.IsNil)
	c.Assert(relations, qt.Equals, 5)
	c.Assert(target.QueryRowContext(ctx,
		"SELECT count(*) FROM pg_type WHERE typnamespace = 'public'::regnamespace AND typname = 'mood' AND typtype = 'e'",
	).Scan(&enums), qt.IsNil)
	c.Assert(enums, qt.Equals, 1)
}
