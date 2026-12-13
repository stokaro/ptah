// Package pgscratch removes a PostgreSQL database a test case ran in while
// other sessions may still be connected to it. migration/internal/scratchdb
// drops every PostgreSQL scratch database through it.
//
// PostgreSQL refuses to drop a database another session is using, and a case
// can leave one: a session the test itself opened, or the backend of a
// statement the run canceled, which the server has not ended yet. A plain DROP
// DATABASE then fails and the database stays on the server.
package pgscratch

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// Dialect is the canonical dialect this package serves.
const Dialect = platform.Postgres

// forceDropVersion is the first server_version_num whose DROP DATABASE
// accepts WITH (FORCE).
const forceDropVersion = 130000

// insufficientPrivilege is the SQLSTATE WITH (FORCE) refuses with when a
// session connected to the database is one the role may not end.
const insufficientPrivilege = "42501"

// ErrNameNotGenerated reports a database name Drop refuses: one holding
// anything other than lowercase ASCII letters, digits and underscores.
var ErrNameNotGenerated = errors.New("not a generated scratch database name")

// generatedName matches every name migration/internal/scratchdb generates.
// Drop writes the name into a quoted identifier and into a string literal
// inside a dollar-quoted block, and a name of these characters needs no
// escaping in either, so the escaping does not depend on the caller.
var generatedName = regexp.MustCompile(`^[a-z0-9_]+$`)

// Drop removes the database name on the server conn is connected to, ending
// every other session connected to it. name must consist of lowercase ASCII
// letters, digits and underscores, as a generated scratch database name does;
// any other name is refused with [ErrNameNotGenerated] before conn is used.
//
// From PostgreSQL 13 the server ends those sessions itself, in the drop. On an
// older server Drop ends the other sessions it may end first and then drops,
// and a session that connects between the two statements still makes the drop
// fail. Either way the role needs the right to end the other sessions:
// superuser, membership in their role, or pg_signal_backend.
//
// WITH (FORCE) refuses with SQLSTATE 42501 when any session connected to the
// database is one the role may not end, and an autovacuum worker is such a
// session for a role that is not a superuser: measured on PostgreSQL 16 and
// 13, with autovacuum_naptime at 1s, 3 and 1 drops in 60. A plain DROP
// DATABASE ends an autovacuum worker itself, so on that refusal Drop takes
// the path of an older server.
func Drop(ctx context.Context, conn *dbschema.DatabaseConnection, name string) error {
	if !generatedName.MatchString(name) {
		return fmt.Errorf("drop database %q: %w", name, ErrNameNotGenerated)
	}
	var version int
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return fmt.Errorf("read the server version: %w", err)
	}
	quoted := `"` + name + `"`
	if version >= forceDropVersion {
		_, err := conn.ExecContext(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)")
		var state interface{ SQLState() string }
		switch {
		case err == nil:
			return nil
		case !errors.As(err, &state) || state.SQLState() != insufficientPrivilege:
			return fmt.Errorf("drop database %s: %w", name, err)
		}
	}
	// The sessions are ended one at a time, and one the role may not end is
	// skipped: an autovacuum worker, which DROP DATABASE ends itself, or a
	// superuser's session, which then fails the drop with the server's own
	// reason. One statement over every session fails at the first of those,
	// before the drop runs. Filtering on backend_type does not work either:
	// on PostgreSQL 12 pg_stat_activity hides it for another role's session
	// from a role without pg_read_all_stats, so a member of pg_signal_backend
	// would skip sessions it may end. DROP DATABASE waits a few seconds for an
	// ended session to exit, so the drop that follows sees the sessions gone.
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(endSessions, literal(name))); err != nil {
		return fmt.Errorf("end the sessions connected to database %s: %w", name, err)
	}
	if _, err := conn.ExecContext(ctx, "DROP DATABASE "+quoted); err != nil {
		return fmt.Errorf("drop database %s: %w", name, err)
	}
	return nil
}

// endSessions ends every other session connected to the database its
// argument names, as a string literal, and skips each one the role may not
// end. The dollar-quote tag is one a generated database name does not hold.
const endSessions = `DO $ptah$
DECLARE
	backend integer;
BEGIN
	FOR backend IN SELECT pid FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid() LOOP
		BEGIN
			PERFORM pg_terminate_backend(backend);
		EXCEPTION WHEN insufficient_privilege THEN
			NULL;
		END;
	END LOOP;
END
$ptah$`

// literal quotes text as a SQL string literal.
func literal(text string) string {
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}
