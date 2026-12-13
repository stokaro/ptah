//go:build integration

package integration_test

import (
	"database/sql"
	"encoding/json"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsKeepThePostgresHistoryBesideARoleNamedSchema_HappyPath runs up
// twice over a directory whose second migration creates the schema named
// after the connecting role. The default search_path is "$user", public, so
// from then on a name without a schema resolves in the new schema. The
// history stays in public, where the first run created it: the first run
// reports version 2, and the second finds nothing to do, with one table t
// and one history in public and nothing in the new schema. Read without a
// schema, the history is a new, empty table in the role's schema, and the
// second run applies every migration again into it.
func TestMigrationsKeepThePostgresHistoryBesideARoleNamedSchema_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_history_role_schema")
	db, err := sql.Open("pgx", database)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	var role string
	c.Assert(db.QueryRowContext(c.Context(), "SELECT current_user").Scan(&role), qt.IsNil)
	dir := lintDirectory(c, "CREATE TABLE t (id int);", "CREATE SCHEMA "+strconv.Quote(role)+";")

	first := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	second := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	c.Assert(first.Stdout, qt.Contains, "Database is now at version: 2")
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	c.Assert(second.Stdout, qt.Contains, "Database is already up to date")
	var tables string
	c.Assert(db.QueryRowContext(c.Context(),
		"SELECT string_agg(table_schema || '.' || table_name, ',' ORDER BY table_schema, table_name) "+
			"FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
	).Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, "public.schema_migrations,public.schema_migrations_log,public.t")
}

// TestMigrationsLogReadsThePostgresHistoryBesideARoleNamedSchema_HappyPath
// runs up over a directory whose second migration creates the schema named
// after the connecting role, and then asks for the log in a new process. The
// session's current schema is the new one by then, and the log stays in
// public, where the run wrote it: the log reports both migrations applied.
// Read in the current schema, the log finds no table and reports "No
// migration operations recorded."
func TestMigrationsLogReadsThePostgresHistoryBesideARoleNamedSchema_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_history_role_schema_log")
	db, err := sql.Open("pgx", database)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	var role string
	c.Assert(db.QueryRowContext(c.Context(), "SELECT current_user").Scan(&role), qt.IsNil)
	dir := lintDirectory(c, "CREATE TABLE t (id int);", "CREATE SCHEMA "+strconv.Quote(role)+";")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	logged := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "log", "--db-url", database, "--json")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(logged.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", logged.Stdout, logged.Stderr))
	var records []struct {
		Version int64  `json:"version"`
		Outcome string `json:"outcome"`
	}
	c.Assert(json.Unmarshal([]byte(logged.Stdout), &records), qt.IsNil, qt.Commentf("stdout:\n%s", logged.Stdout))
	versions := make([]string, 0, len(records))
	for _, record := range records {
		versions = append(versions, strconv.FormatInt(record.Version, 10)+" "+record.Outcome)
	}
	slices.Sort(versions)
	c.Assert(versions, qt.DeepEquals, []string{"1 applied", "2 applied"})
}
