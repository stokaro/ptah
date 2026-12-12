package clickhousereplay

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/chgrants"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/sqlident"
)

// refuseMissingCleanupGrants refuses a session whose user cannot drop what
// the run creates in the dev database, before the run creates anything. The
// cleanup after a run drops every table, view and dictionary of the database,
// which needs [chgrants.Cleanup] on it. Without them the cleanup fails with
// code 497 and leaves the revision table and the history's objects behind;
// measured on 26.11 and 24.10 with a user granted CREATE and INSERT on the
// database alone, and with a user whose role holds the DROP privileges but is
// not a default role.
//
// Where the server has CHECK GRANT ([capability.CheckGrantStatement]), the
// check is that statement, the one the realm cleanup checks the same
// privileges with. 24.10 has none, answering code 62, and a user there cannot
// read system.grants or system.role_grants (code 497), so the check reads the
// statements SHOW GRANTS prints for the user and for each role enabledRoles()
// names, which a user may read for its own roles ([chgrants.MissingDrops]).
// A DROP IF EXISTS of a missing object checks no grant on either line, so it
// cannot serve as a probe.
func refuseMissingCleanupGrants(ctx context.Context, session replay.Session, scope replay.Scope) error {
	var version string
	if err := session.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return fmt.Errorf("read the server version of the dev session: %w", err)
	}
	database := scope.Database
	if database == "" {
		if err := session.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&database); err != nil {
			return fmt.Errorf("read the current database of the dev session: %w", err)
		}
	}
	quoted := sqlident.Quote(platform.ClickHouse, database)
	if capability.ResolveServerVersion(platform.ClickHouse, version).Capabilities.Has(capability.CheckGrantStatement) {
		var granted uint64
		if err := session.QueryRowContext(ctx, chgrants.CheckCleanup(quoted)).Scan(&granted); err != nil {
			return fmt.Errorf("check that the dev session can drop what the run creates in database %s: %w", quoted, err)
		}
		if granted == 1 {
			return nil
		}
		return missingGrantsRefusal(ctx, session, quoted)
	}
	lines, err := readSessionGrants(ctx, session)
	if err != nil {
		return fmt.Errorf("read what the dev session may drop in database %s: %w", quoted, err)
	}
	if len(chgrants.MissingDrops(database, lines)) == 0 {
		return nil
	}
	return missingGrantsRefusal(ctx, session, quoted)
}

// missingGrantsRefusal is the refusal of a session whose user cannot drop
// what the run creates in the database quoted names. Where the user holds a
// role that is not enabled, the refusal names it: a role granted but not set
// as a default role is not current in a new session, so its privileges do not
// reach the cleanup, and SET DEFAULT ROLE is the remedy. A failure to read the
// roles leaves them unnamed rather than hiding the refusal.
func missingGrantsRefusal(ctx context.Context, session replay.Session, quoted string) error {
	reason := fmt.Sprintf("the dev connection's user cannot drop what the run creates in database %s, and the "+
		"cleanup after the run drops every table, view and dictionary there; grant %s on %s.* to that user, or to a "+
		"role of that user that is a default role (SET DEFAULT ROLE)", quoted, chgrants.Cleanup, quoted)
	if roles, user, err := idleRoles(ctx, session); err == nil && len(roles) > 0 {
		names := make([]string, 0, len(roles))
		for _, role := range roles {
			names = append(names, sqlident.Quote(platform.ClickHouse, role))
		}
		reason += fmt.Sprintf("; the user holds %s, which is not enabled: SET DEFAULT ROLE %s TO %s enables it in every "+
			"session", strings.Join(names, ", "), strings.Join(names, ", "), sqlident.Quote(platform.ClickHouse, user))
	}
	return &replay.SessionRefusal{Reason: reason}
}

// grantsSession is a session that reads every row of a statement, as the dev
// connection does. SHOW GRANTS prints one statement per row.
type grantsSession interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// errNoGrantRows is the error of a session that cannot read the rows SHOW
// GRANTS prints.
var errNoGrantRows = errors.New("the dev session does not read the rows of SHOW GRANTS")

// readSessionGrants returns the statements SHOW GRANTS prints for the
// session's user and for each role enabledRoles() names: the user's current
// roles and the roles granted to them.
func readSessionGrants(ctx context.Context, session replay.Session) ([]string, error) {
	lines, err := showGrants(ctx, session, "SHOW GRANTS")
	if err != nil {
		return nil, err
	}
	var enabled []string
	if err := session.QueryRowContext(ctx, "SELECT enabledRoles()").Scan(&enabled); err != nil {
		return nil, fmt.Errorf("read the enabled roles: %w", err)
	}
	for _, role := range enabled {
		granted, err := showGrants(ctx, session, "SHOW GRANTS FOR "+sqlident.Quote(platform.ClickHouse, role))
		if err != nil {
			return nil, err
		}
		lines = append(lines, granted...)
	}
	return lines, nil
}

// idleRoles returns the roles SHOW GRANTS says the session's user holds and
// enabledRoles() does not name, and the user's name.
func idleRoles(ctx context.Context, session replay.Session) ([]string, string, error) {
	lines, err := showGrants(ctx, session, "SHOW GRANTS")
	if err != nil {
		return nil, "", err
	}
	var enabled []string
	var user string
	if err := session.QueryRowContext(ctx, "SELECT enabledRoles(), currentUser()").Scan(&enabled, &user); err != nil {
		return nil, "", fmt.Errorf("read the enabled roles: %w", err)
	}
	return slices.DeleteFunc(chgrants.GrantedRoles(lines), func(role string) bool { return slices.Contains(enabled, role) }),
		user, nil
}

// showGrants returns the rows query, a SHOW GRANTS, prints.
func showGrants(ctx context.Context, session replay.Session, query string) ([]string, error) {
	reader, ok := session.(grantsSession)
	if !ok {
		return nil, errNoGrantRows
	}
	rows, err := reader.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", query, err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, fmt.Errorf("%s: %w", query, err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", query, err)
	}
	return lines, nil
}
