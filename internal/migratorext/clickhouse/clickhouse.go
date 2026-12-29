// Package clickhouse gives migration/migrator what ClickHouse does
// differently from what its descriptor states: the catalog queries about the
// migrator's own tables, which ClickHouse answers from its system tables, what
// its own statements leave in a session, and which failed statements may have
// kept rows.
package clickhouse

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/platform"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
)

// Services returns ClickHouse's services.
func Services() migratorext.Services {
	return migratorext.Services{
		Dialects:       []string{platform.ClickHouse},
		Catalog:        catalog{},
		SessionEffects: sessionEffects{},
		PartialWrites:  partialWrites{},
	}
}

type sessionEffects struct{}

// stateless are the first words of ClickHouse's own statements that leave
// nothing in the session. ATTACH and DETACH move a table or a partition in and
// out of the server, and the shared words read them as SQLite's.
var stateless = []string{
	"RENAME", "EXCHANGE", "OPTIMIZE", "SYSTEM", "ATTACH", "DETACH", "KILL", "UNDROP", "BACKUP", "RESTORE",
	"CHECK", "SELECT", "WITH", "EXPLAIN", "DESCRIBE", "DESC", "SHOW", "EXISTS",
}

// SessionEffect reads the statements whose first word only ClickHouse has or
// reads its own way. EXECUTE AS on its own changes the user of the session, and
// before a statement the user of that statement alone.
func (sessionEffects) SessionEffect(_ string, tokens []lexer.Token) migratorext.SessionEffect {
	statement := withoutImpersonation(tokens)
	switch impersonates := len(statement) < len(tokens); {
	case len(statement) == 0:
		return migratorext.SessionEffectOnly
	case slices.ContainsFunc(stateless, statement[0].MatchIdentifierValue):
		return migratorext.SessionEffectNone
	case !impersonates:
		return migratorext.SessionEffectShared
	case slices.ContainsFunc(changes, statement[0].MatchIdentifierValue) &&
		!slices.ContainsFunc(statement, func(token lexer.Token) bool { return token.MatchIdentifierValue("TEMPORARY") }):
		return migratorext.SessionEffectNone
	default:
		return migratorext.SessionEffectMixed
	}
}

// changes are the first words of the statements that change the database and
// leave nothing in the session. The shared words read them where they start the
// text, which they do not after EXECUTE AS.
var changes = []string{"INSERT", "CREATE", "ALTER", "DROP", "TRUNCATE", "DELETE", "UPDATE", "GRANT", "REVOKE"}

type catalog struct{}

// PresenceQuery asks system.tables in the configured schema or the
// connection's database, leaving temporary tables out.
func (catalog) PresenceQuery(table migratorext.Table) (string, []any, error) {
	return `SELECT count()
FROM system.tables
WHERE database = ? AND name = ? AND is_temporary = 0`, []any{table.ConfiguredOrConnectionSchema(), table.Name}, nil
}

// ColumnExists asks system.columns in the current database.
func (catalog) ColumnExists(ctx context.Context, q migratorext.Queryer, table migratorext.Table, column string) (bool, error) {
	var count int
	if err := q.QueryRowContext(
		ctx,
		`SELECT count() FROM system.columns WHERE database = ? AND table = ? AND name = ?`,
		table.ConfiguredOrConnectionSchema(),
		table.Name,
		column,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("failed to inspect migrations metadata column %s: %w", column, err)
	}
	return count > 0, nil
}
