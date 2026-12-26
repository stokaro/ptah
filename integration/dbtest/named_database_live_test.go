//go:build integration

package dbtest_test

// A PostgreSQL URL may name its database in the dbname or database query
// parameter, which the driver lets override the path. A case with a database
// of its own must never run in the one the URL names (stokaro/ptah#8919).

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/url"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// namedDatabaseParams are the query parameters pgconn reads a database from.
var namedDatabaseParams = []string{"dbname", "database"}

func TestRunMigrationTest_ACaseNeverRunsInTheDatabaseTheURLNamesLive(t *testing.T) {
	for _, run := range isolatedRuns {
		for _, param := range namedDatabaseParams {
			t.Run(run.name+" with "+param, func(t *testing.T) {
				c := qt.New(t)
				serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)
				database := createKeptDatabase(c, serverURL)

				report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
					Runtime:       must.Must(builtin.New()),
					DBURL:         namingInQuery(c, serverURL, param+"="+database),
					MigrationsDir: "migrations",
					MigrationsFS:  leakedMigrations(),
					Profile:       run.profile,
					Cases: []dbtest.Case{
						leakedCase("first", run.parallel, run.profile != nil),
						leakedCase("second", run.parallel, run.profile != nil),
					},
				})

				c.Assert(err, qt.IsNil)
				c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
				assertKeptDatabaseUntouched(c, serverURL, database)
			})
		}
	}
}

// TestRunMigrationTest_ACaseURLThatStillNamesAnotherDatabaseIsRefusedLive
// uses a spelling the rename does not reach: pgconn reads a '#' as part of the
// query, where net/url starts a fragment. The run refuses before a case writes,
// and drops the database it created.
func TestRunMigrationTest_ACaseURLThatStillNamesAnotherDatabaseIsRefusedLive(t *testing.T) {
	c := qt.New(t)
	serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	database := createKeptDatabase(c, serverURL)
	role, roleURL := createRole(c, serverURL, "CREATEDB")

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		DBURL:   namingInQuery(c, roleURL, "application_name=x") + "#&dbname=" + database,
		Cases: []dbtest.Case{{
			Name:     "refused",
			Parallel: true,
			Steps:    []dbtest.Step{{Exec: "CREATE TABLE leaked (id int)"}},
		}},
	})

	c.Assert(err, qt.ErrorMatches,
		`provision a database for this case: address the scratch database "ptah_scratch_[0-9a-f]+": `+
			`the URL made for it connects to database "`+database+`", so a case would run there`)
	c.Assert(report, qt.IsNil)
	assertKeptDatabaseUntouched(c, serverURL, database)
	c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
}

// TestRunMigrationTest_ACaseDatabaseIsDroppedWhenTheRunIsCanceledWhileCheckingItLive
// cancels the run as the check of the new database connects to it. The run
// gives back no database to close, so it has to drop the one it created.
func TestRunMigrationTest_ACaseDatabaseIsDroppedWhenTheRunIsCanceledWhileCheckingItLive(t *testing.T) {
	c := qt.New(t)
	serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	role, roleURL := createRole(c, serverURL, "CREATEDB")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
		Runtime: must.Must(builtin.New()),
		DBURL:   cancelingOnScratchConnect(c, roleURL, cancel),
		Cases: []dbtest.Case{{
			Name:     "interrupted",
			Parallel: true,
			Steps:    []dbtest.Step{{Exec: "CREATE TABLE leaked (id int)"}},
		}},
	})

	c.Assert(err, qt.ErrorMatches,
		`provision a database for this case: address the scratch database "ptah_scratch_[0-9a-f]+": (?s).*`)
	c.Assert(ctx.Err(), qt.ErrorIs, context.Canceled)
	c.Assert(report, qt.IsNil)
	c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
}

// cancelingOnScratchConnect is serverURL reached through a local proxy that
// calls cancel, and drops the connection, when a session asks for a scratch
// database. Encryption is off so the proxy can read the startup message.
func cancelingOnScratchConnect(c *qt.C, serverURL string, cancel context.CancelFunc) string {
	c.Helper()
	parsed, err := url.Parse(serverURL)
	c.Assert(err, qt.IsNil)
	upstream := parsed.Host

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go relayUntilScratchConnect(client, upstream, cancel)
		}
	}()

	query := parsed.Query()
	query.Set("sslmode", "disable")
	parsed.RawQuery = query.Encode()
	parsed.Host = listener.Addr().String()
	return parsed.String()
}

// relayUntilScratchConnect copies between client and upstream until either
// closes, or the client's startup message names a scratch database.
func relayUntilScratchConnect(client net.Conn, upstream string, cancel context.CancelFunc) {
	defer func() { _ = client.Close() }()
	server, err := net.Dial("tcp", upstream)
	if err != nil {
		return
	}
	defer func() { _ = server.Close() }()
	go func() {
		_, _ = io.Copy(client, server)
		_ = client.Close()
	}()

	buffer := make([]byte, 64<<10)
	for {
		n, err := client.Read(buffer)
		if bytes.Contains(buffer[:n], []byte("database\x00ptah_scratch_")) {
			cancel()
			return
		}
		if _, writeErr := server.Write(buffer[:n]); err != nil || writeErr != nil {
			return
		}
	}
}

// createKeptDatabase creates a database holding one table with one row, and
// drops it when the test ends.
func createKeptDatabase(c *qt.C, serverURL string) string {
	c.Helper()
	server, err := dbschema.ConnectToDatabase(context.Background(), serverURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = server.Close() })
	database := "ptah_kept_" + randomHex(c)
	_, err = server.ExecContext(context.Background(), "CREATE DATABASE "+database)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := server.ExecContext(context.Background(), "DROP DATABASE "+database+" WITH (FORCE)")
		c.Check(err, qt.IsNil)
	})

	databaseURL, err := withDatabase(serverURL, database)
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(context.Background(), databaseURL)
	c.Assert(err, qt.IsNil)
	defer connection.Close()
	_, err = connection.ExecContext(context.Background(), "CREATE TABLE kept (id int PRIMARY KEY, note text)")
	c.Assert(err, qt.IsNil)
	_, err = connection.ExecContext(context.Background(), "INSERT INTO kept VALUES (7, 'keep me')")
	c.Assert(err, qt.IsNil)
	return database
}

// namingInQuery is serverURL with no database in its path and query added.
func namingInQuery(c *qt.C, serverURL, query string) string {
	c.Helper()
	parsed, err := url.Parse(serverURL)
	c.Assert(err, qt.IsNil)
	parsed.Path, parsed.RawPath = "", ""
	if parsed.RawQuery != "" {
		parsed.RawQuery += "&"
	}
	parsed.RawQuery += query
	return parsed.String()
}

// assertKeptDatabaseUntouched reads the database back: its one table, its one
// row, and no table a run or its profiler created.
func assertKeptDatabaseUntouched(c *qt.C, serverURL, database string) {
	c.Helper()
	databaseURL, err := withDatabase(serverURL, database)
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(context.Background(), databaseURL)
	c.Assert(err, qt.IsNil)
	defer connection.Close()

	var tables, row string
	c.Assert(connection.QueryRowContext(context.Background(), `SELECT string_agg(schemaname || '.' || tablename, ',' ORDER BY 1)
		FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema')`).Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, "public.kept")
	c.Assert(connection.QueryRowContext(context.Background(),
		`SELECT string_agg(id || ':' || note, ',') FROM kept`).Scan(&row), qt.IsNil)
	c.Assert(row, qt.Equals, "7:keep me")
}

// leakedMigrations is the directory of the issue: a table at version 1 and a
// column on it at version 2.
func leakedMigrations() fstest.MapFS {
	return fstest.MapFS{
		"0000000001_a.up.sql":   {Data: []byte("CREATE TABLE leaked (id int);\n")},
		"0000000001_a.down.sql": {Data: []byte("DROP TABLE leaked;\n")},
		"0000000002_b.up.sql":   {Data: []byte("ALTER TABLE leaked ADD COLUMN note text;\n")},
		"0000000002_b.down.sql": {Data: []byte("ALTER TABLE leaked DROP COLUMN note;\n")},
	}
}

// leakedCase inserts one row and finds only that row, so two cases sharing a
// database fail.
func leakedCase(name string, parallel, profile bool) dbtest.Case {
	return dbtest.Case{
		Name:     name,
		Parallel: parallel,
		Steps: []dbtest.Step{
			{Name: "baseline", MigrateTo: "1"},
			{Exec: "INSERT INTO leaked (id) VALUES (1)"},
			{Assert: &dbtest.Assertion{Query: "SELECT COUNT(*) FROM leaked", Scalar: new("1")}},
			{Name: "change", MigrateTo: "2", Profile: profile},
		},
	}
}
