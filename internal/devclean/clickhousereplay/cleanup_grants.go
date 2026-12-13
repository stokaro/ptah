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
// names, which a user may read for its own roles, and checks each grantee on
// its own ([chgrants.MissingDrops]). SHOW GRANTS FINAL cannot stand in for
// them: measured on 24.10 and 26.11, it merges the grants of a role the user
// holds but has not enabled, so it would pass a session whose cleanup cannot
// drop. A DROP IF EXISTS of a missing object checks no grant on either line,
// so it cannot serve as a probe.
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
	grantees, err := readSessionGrants(ctx, session)
	if err != nil {
		return fmt.Errorf("read what the dev session may drop in database %s: %w", quoted, err)
	}
	if len(chgrants.MissingDrops(database, grantees)) == 0 {
		return nil
	}
	return missingGrantsRefusal(ctx, session, quoted)
}

// missingGrantsRefusal is the refusal of a session whose user cannot drop
// what the run creates in the database quoted names. Where the user holds a
// role that is not enabled, the refusal names it: a role granted but not set
// as a default role is not current in a new session, so its privileges do not
// reach the cleanup, and SET DEFAULT ROLE is the remedy. The statement replaces
// the user's default roles, so the remedy names the ones defaultRoles() lists
// first: a remedy naming the idle role alone would take away the role the run
// creates its tables with. A failure to read the roles leaves them unnamed
// rather than hiding the refusal.
func missingGrantsRefusal(ctx context.Context, session replay.Session, quoted string) error {
	reason := fmt.Sprintf("the dev connection's user cannot drop what the run creates in database %s, and the "+
		"cleanup after the run drops every table, view and dictionary there; grant %s on %s.* to that user, or to a "+
		"role of that user that is a default role (SET DEFAULT ROLE)", quoted, chgrants.Cleanup, quoted)
	if roles, err := readSessionRoles(ctx, session); err == nil && len(roles.idle) > 0 {
		reason += fmt.Sprintf("; the user holds %s, which is not enabled: SET DEFAULT ROLE %s TO %s enables it in every "+
			"session", quotedNames(roles.idle), quotedNames(append(slices.Clone(roles.defaults), roles.idle...)),
			sqlident.Quote(platform.ClickHouse, roles.user))
		if len(roles.defaults) > 0 {
			reason += " and keeps the default roles the user has"
		}
	}
	return &replay.SessionRefusal{Reason: reason}
}

// quotedNames joins names, each quoted as a ClickHouse identifier.
func quotedNames(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, sqlident.Quote(platform.ClickHouse, name))
	}
	return strings.Join(quoted, ", ")
}

// grantsSession is a session that reads every row of a statement, as the dev
// connection does. SHOW GRANTS prints one statement per row.
type grantsSession interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// errNoGrantRows is the error of a session that cannot read the rows SHOW
// GRANTS prints.
var errNoGrantRows = errors.New("the dev session does not read the rows of SHOW GRANTS")

// readSessionGrants returns, one grantee to an element, the statements SHOW
// GRANTS prints for the session's user and for each role enabledRoles()
// names: the user's current roles and the roles granted to them.
func readSessionGrants(ctx context.Context, session replay.Session) ([][]string, error) {
	lines, err := showGrants(ctx, session, "SHOW GRANTS")
	if err != nil {
		return nil, err
	}
	var enabled []string
	if err := session.QueryRowContext(ctx, "SELECT enabledRoles()").Scan(&enabled); err != nil {
		return nil, fmt.Errorf("read the enabled roles: %w", err)
	}
	grantees := [][]string{lines}
	for _, role := range enabled {
		granted, err := showGrants(ctx, session, "SHOW GRANTS FOR "+sqlident.Quote(platform.ClickHouse, role))
		if err != nil {
			return nil, err
		}
		grantees = append(grantees, granted)
	}
	return grantees, nil
}

// sessionRoles are the roles of the session's user that the refusal names:
// the roles SHOW GRANTS says it holds and enabledRoles() does not name, and
// its default roles, with the user's name.
type sessionRoles struct {
	idle     []string
	defaults []string
	user     string
}

// readSessionRoles reads the [sessionRoles] of the session's user.
func readSessionRoles(ctx context.Context, session replay.Session) (sessionRoles, error) {
	lines, err := showGrants(ctx, session, "SHOW GRANTS")
	if err != nil {
		return sessionRoles{}, err
	}
	var enabled []string
	var roles sessionRoles
	if err := session.QueryRowContext(ctx, "SELECT enabledRoles(), defaultRoles(), currentUser()").
		Scan(&enabled, &roles.defaults, &roles.user); err != nil {
		return sessionRoles{}, fmt.Errorf("read the enabled roles: %w", err)
	}
	roles.idle = slices.DeleteFunc(chgrants.GrantedRoles(lines), func(role string) bool { return slices.Contains(enabled, role) })
	return roles, nil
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
