//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrator"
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

// beforeHistoryLock runs the first writer while the second runner is entering
// lock acquisition, before it can read the history under that lock.
type beforeHistoryLock struct {
	migrator.NoopObserver
	run func(context.Context)
}

func (o beforeHistoryLock) StartSpan(ctx context.Context, name string, attrs ...migrator.ObservationAttribute) (context.Context, migrator.ObservationSpan) {
	if name == "ptah.lock.acquire" {
		o.run(ctx)
	}
	return o.NoopObserver.StartSpan(ctx, name, attrs...)
}

// The first runner keeps its revision table in public. The second runner
// locates the table once it holds the lock, so it sees the revision table the
// first runner created even though its login's own schema is first on its path.
func TestPostgresHistoryIsLocatedUnderTheMigrationLock_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := withParameter(c, postgresScratchDevURL(c, "ptah_history_after_lock"), "search_path", `"$user",public`)
	session := connectDevDialect(c, database)
	var role string
	c.Assert(session.QueryRowContext(c.Context(), "SELECT current_user").Scan(&role), qt.IsNil)
	_, err := session.ExecContext(c.Context(), "CREATE SCHEMA "+sqlident.Quote(platform.Postgres, role))
	c.Assert(err, qt.IsNil)
	first := migrator.NewMigrator(session, nil).WithMigrationsTable("public", "")
	second := migrator.NewMigrator(connectDevDialect(c, database), nil).WithObserver(beforeHistoryLock{
		run: func(ctx context.Context) {
			c.Assert(first.HoldMigrationLock(ctx, "initialize history", first.Initialize), qt.IsNil)
		},
	})
	var schema string

	err = second.HoldMigrationLock(c.Context(), "read history", func(context.Context) error {
		schema = second.MigrationsSchema()
		return nil
	})

	c.Assert(err, qt.IsNil)
	c.Assert(schema, qt.Equals, "public")
}

// A PostgreSQL migration file can run in file mode without the transactional
// progress witness. The planning probe answers without opening a catalog
// read, even if the connection would fail that read.
func TestPostgresFileModeProbeNeedsNoHistoryRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_file_mode_probe")
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)

	err = migrator.FileModeRefusal(c.Context(), conn, "CREATE TABLE t (id integer);")

	c.Assert(err, qt.IsNil)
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
	logged := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "log", "--db-url", database, "--format=json")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(logged.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", logged.Stdout, logged.Stderr))
	var document struct {
		Attempts []struct {
			Version int64  `json:"version"`
			Outcome string `json:"outcome"`
		} `json:"attempts"`
	}
	c.Assert(json.Unmarshal([]byte(logged.Stdout), &document), qt.IsNil, qt.Commentf("stdout:\n%s", logged.Stdout))
	versions := make([]string, 0, len(document.Attempts))
	for _, record := range document.Attempts {
		versions = append(versions, strconv.FormatInt(record.Version, 10)+" "+record.Outcome)
	}
	slices.Sort(versions)
	c.Assert(versions, qt.DeepEquals, []string{"1 applied", "2 applied"})
}
