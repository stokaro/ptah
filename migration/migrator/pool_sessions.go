package migrator

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/internal/dblock"
)

// refusePoolTooSmall refuses work that would hold more of the connection pool's
// sessions at once than the pool opens. database/sql makes a caller that asks
// for a connection past the pool's limit wait until another is returned, and
// none of the sessions such a run holds is returned before it ends, so the run
// would wait until its context ends, which under context.Background() is never.
//
// Only a pool its owner limited reaches this: the pools Ptah opens set no limit,
// except for an in-memory SQLite database, whose migrations run on the pool's
// own sessions. A pool a caller hands to dbschema.ConnectWithPool keeps its
// owner's limit. Measured on PostgreSQL 18 and MySQL 8.4: an up run under the
// migration lock waited forever on a pool of two connections and finished on
// three.
func (m *Migrator) refusePoolTooSmall(holders []string) error {
	limit := m.conn.PoolLimit()
	if limit == 0 || limit >= len(holders) {
		return nil
	}
	return fmt.Errorf(
		"the pool's open-connection limit is %d, and this run holds %d connections at once: %s; "+
			"raise the limit to at least %d with SetMaxOpenConns",
		limit, len(holders), joinedHolders(holders), len(holders),
	)
}

// joinedHolders lists holders in a sentence: "a and b", "a, b and c".
func joinedHolders(holders []string) string {
	if len(holders) < 2 {
		return strings.Join(holders, "")
	}
	return strings.Join(holders[:len(holders)-1], ", ") + " and " + holders[len(holders)-1]
}

// lockSessionHolders names the sessions a run under the migration lock holds
// before it pins one for the migrations: the lock's, where the lock keeps a
// session of the pool, and the one the run reads and records its history
// through.
func (m *Migrator) lockSessionHolders() []string {
	holders := []string{"one for the revision history"}
	if dblock.HoldsPoolSession(m.conn) {
		holders = append([]string{"the migration lock's session"}, holders...)
	}
	return holders
}

// runSessionHolders names the sessions a run holds once it pins the session
// its migrations run on: that session, the one its history goes through, and
// the migration lock's, where the run holds a lock that keeps a session of this
// pool.
func (m *Migrator) runSessionHolders(ctx context.Context) []string {
	return m.withLockHolder(ctx, "the session the migrations run on", "one for the revision history")
}

// bodySessionHolders names the sessions work outside a run's session holds once
// it pins a session for one migration body, as a repair does: that session,
// the one the history goes through unless the engine keeps the history on the
// pinned session (see migratorext.Services.PinnedMetadata), and the migration
// lock's.
func (m *Migrator) bodySessionHolders(ctx context.Context) []string {
	if m.services().PinnedMetadata {
		return m.withLockHolder(ctx, "the session the migration runs on")
	}
	return m.withLockHolder(ctx, "the session the migration runs on", "one for the revision history")
}

// withLockHolder puts the migration lock's session in front of holders where
// ctx carries a lock that keeps a session of this connection's pool.
func (m *Migrator) withLockHolder(ctx context.Context, holders ...string) []string {
	holder, locked := ctx.Value(migrationLockHolderKey{}).(migrationLockHolder)
	if locked && holder.conn.SharesPool(m.conn) && dblock.HoldsPoolSession(holder.conn) {
		return append([]string{"the migration lock's session"}, holders...)
	}
	return holders
}
