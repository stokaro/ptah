package clickhousereplay

import (
	"context"
	"fmt"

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
// measured on 26.11 with a user granted CREATE and INSERT on the database
// alone.
//
// The check is CHECK GRANT, the statement the realm cleanup checks the same
// privileges with, so it runs where the server has the statement
// ([capability.CheckGrantStatement]). 24.10 has none, answering code 62, and
// a session there is not checked.
func refuseMissingCleanupGrants(ctx context.Context, session replay.Session, scope replay.Scope) error {
	var version string
	if err := session.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return fmt.Errorf("read the server version of the dev session: %w", err)
	}
	if !capability.ResolveServerVersion(platform.ClickHouse, version).Capabilities.Has(capability.CheckGrantStatement) {
		return nil
	}
	database := scope.Database
	if database == "" {
		if err := session.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&database); err != nil {
			return fmt.Errorf("read the current database of the dev session: %w", err)
		}
	}
	quoted := sqlident.Quote(platform.ClickHouse, database)
	var granted uint64
	if err := session.QueryRowContext(ctx, chgrants.CheckCleanup(quoted)).Scan(&granted); err != nil {
		return fmt.Errorf("check that the dev session can drop what the run creates in database %s: %w", quoted, err)
	}
	if granted != 1 {
		return &replay.SessionRefusal{Reason: fmt.Sprintf("the dev connection's user cannot drop what the run "+
			"creates in database %s, and the cleanup after the run drops every table, view and dictionary there; "+
			"grant %s on %s.* to that user", quoted, chgrants.Cleanup, quoted)}
	}
	return nil
}
