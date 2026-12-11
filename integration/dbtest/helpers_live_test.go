//go:build integration

package dbtest_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// createRole creates a login role that is not a superuser, with attributes
// such as CREATEDB or NOCREATEDB, and returns its name and serverURL
// connecting as it.
//
// A run creates its case databases as the role it connects as, so a test that
// runs as a role of its own can count what it left behind on a server other
// tests share. The cleanup removes whatever the role still owns, so a failed
// run does not leave a database for the next one to trip over.
func createRole(c *qt.C, serverURL, attributes string) (role, roleURL string) {
	ctx := context.Background()
	server, err := dbschema.ConnectToDatabase(ctx, serverURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = server.Close() })
	role = "ptah_profiler_" + randomHex(c)
	password := randomHex(c)
	_, err = server.ExecContext(ctx, "CREATE ROLE "+role+" LOGIN NOSUPERUSER "+attributes+" PASSWORD '"+password+"'")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		for _, database := range ownedScratchDatabases(ctx, server, role) {
			_, _ = server.ExecContext(ctx, "DROP DATABASE "+database+" WITH (FORCE)")
		}
		_, _ = server.ExecContext(ctx, "DROP ROLE "+role)
	})
	parsed, err := url.Parse(serverURL)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(role, password)
	return role, parsed.String()
}

// scratchDatabasesOf lists the case databases role owns on the server.
func scratchDatabasesOf(c *qt.C, serverURL, role string) []string {
	ctx := context.Background()
	server, err := dbschema.ConnectToDatabase(ctx, serverURL)
	c.Assert(err, qt.IsNil)
	defer server.Close()
	return ownedScratchDatabases(ctx, server, role)
}

func ownedScratchDatabases(ctx context.Context, server *dbschema.DatabaseConnection, role string) []string {
	rows, err := server.QueryContext(ctx, `SELECT datname FROM pg_database
		WHERE datname LIKE 'ptah\_scratch\_%' AND datdba = (SELECT oid FROM pg_roles WHERE rolname = $1)
		ORDER BY datname`, role)
	if err != nil {
		return []string{"cannot list: " + err.Error()}
	}
	defer rows.Close()
	databases := make([]string, 0)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return append(databases, "cannot list: "+err.Error())
		}
		databases = append(databases, name)
	}
	if err := rows.Err(); err != nil {
		return append(databases, "cannot list: "+err.Error())
	}
	return databases
}

// observerSessionsOf counts the profile observer sessions role has open.
func observerSessionsOf(c *qt.C, serverURL, role string) int {
	server, err := dbschema.ConnectToDatabase(context.Background(), serverURL)
	c.Assert(err, qt.IsNil)
	defer server.Close()
	var count int
	c.Assert(server.QueryRow(`SELECT count(*) FROM pg_stat_activity
		WHERE application_name = 'ptah-profile-observer' AND usename = $1`, role).Scan(&count), qt.IsNil)
	return count
}

func randomHex(c *qt.C) string {
	raw := make([]byte, 6)
	_, err := rand.Read(raw)
	c.Assert(err, qt.IsNil)
	return hex.EncodeToString(raw)
}

// background runs work on a goroutine of its own, bounded by a deadline, and
// delivers its error once. A goroutine other than the test's must not assert,
// so the test reads the error on its own goroutine.
func background(work func(ctx context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		done <- work(ctx)
	}()
	return done
}

// pollUntil asks ready until it answers true, and fails when ctx ends first.
func pollUntil(ctx context.Context, what string, ready func() (bool, error)) error {
	for {
		done, err := ready()
		if err != nil {
			return fmt.Errorf("wait for %s: %w", what, err)
		}
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for %s: %w", what, ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// caseDatabase finds the database of the case whose running statement
// carries marker. The marker is a parameter of the search, so the search
// does not find itself.
func caseDatabase(ctx context.Context, server *dbschema.DatabaseConnection, marker string) (string, error) {
	var database string
	err := pollUntil(ctx, "a statement carrying "+marker, func() (bool, error) {
		err := server.QueryRowContext(ctx, `SELECT COALESCE((SELECT datname::text FROM pg_stat_activity
			WHERE query LIKE '%' || $1 || '%' AND pid <> pg_backend_pid() LIMIT 1), '')`, marker).Scan(&database)
		return database != "", err
	})
	return database, err
}

// withDatabase returns serverURL naming another database.
func withDatabase(serverURL, database string) (string, error) {
	parsed, err := url.Parse(serverURL)
	if err != nil {
		return "", fmt.Errorf("parse the server URL: %w", err)
	}
	parsed.Path = "/" + database
	return parsed.String(), nil
}

// waitFor is a statement that returns once condition holds in the case's
// database, and fails after a minute, naming what it waited for.
func waitFor(what, condition string) string {
	what = strings.ReplaceAll(what, "'", "''")
	return `DO $$
DECLARE started timestamptz := clock_timestamp();
BEGIN
	LOOP
		PERFORM pg_stat_clear_snapshot();
		EXIT WHEN ` + condition + `;
		IF clock_timestamp() > started + interval '60 seconds' THEN
			RAISE EXCEPTION 'waited 60 seconds for ` + what + `';
		END IF;
		PERFORM pg_sleep(0.005);
	END LOOP;
END $$`
}
