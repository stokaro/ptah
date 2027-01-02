// Package postgres gives migration/migrator what PostgreSQL, CockroachDB and
// YugabyteDB do differently from what their descriptors state: the catalog
// queries about the migrator's own tables, written around current_schema(),
// the widening of an older revision table's version column, the owner check
// and the spelling of a migration's timeouts. PostgreSQL alone also gives the
// reading of a body's own transactions and puts back what a rollback leaves of
// a body that a replay runs again, and CockroachDB and YugabyteDB each say what
// a rollback leaves of a body.
package postgres

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/filetx"
	"ptah.run/internal/migratorext"
	"ptah.run/migration/migrationfile"
)

// Postgres returns PostgreSQL's services: the family's, the guard against an
// index a failed concurrent build left unusable, the reading of a body's own
// transactions, whose words are PostgreSQL's, what puts back the sequence
// values and session state a rollback leaves, the schema the migrator's
// tables stay in when a migration creates the schema "$user" names, and the
// check of an add-back.
//
// The last is PostgreSQL's alone. CockroachDB never runs a refused body a
// second time, and on YugabyteDB the catalog it reads is not measured.
//
// So is the check that a constraint a migration drops and adds back came
// back to its table ([migratorext.Services.AddedBack]): it needs DDL that
// rolls back with the transaction, which CockroachDB and YugabyteDB do not
// declare.
func Postgres() migratorext.Services {
	services := Family()
	services.Dialects = []string{platform.Postgres}
	services.CommitWitness = true
	services.Indexes = postgresIndexGuard
	services.OwnTransactions = filetx.ReadUnwrapped
	services.RollbackResidue = rollbackResidue{}
	services.HistorySchema = historySchema{}
	services.AddedBack = addedBackGuard{}
	return services
}

// CockroachDB returns the family's services and what a rollback leaves there.
func CockroachDB() migratorext.Services {
	services := Family()
	services.Dialects = []string{platform.CockroachDB}
	services.RollbackSurvivors = cockroachSurvivors{}
	services.SchemaOutlivesRollback = true
	// Measured on CockroachDB 26.4: a DO block that holds a COMMIT, or calls a
	// procedure that does, is refused before it runs.
	services.DoBlockCommits = false
	services.Refusals = cockroachRefusals{}
	return services
}

// YugabyteDB returns the family's services, the guard against an index a
// failed build left unusable, and what a rollback leaves there.
func YugabyteDB() migratorext.Services {
	services := Family()
	services.Dialects = []string{platform.YugabyteDB}
	services.Indexes = yugabyteIndexGuard
	services.RollbackSurvivors = yugabyteSurvivors{}
	services.SchemaOutlivesRollback = true
	return services
}

// Family returns the services CockroachDB and YugabyteDB share with
// PostgreSQL.
//
// The whole family checks the privilege to create before the name. Measured
// with a role holding USAGE on the schema and DML on the table, CREATE TABLE
// IF NOT EXISTS of the existing table answers "permission denied for schema"
// on PostgreSQL 18 and YugabyteDB 2026.1 and "does not have CREATE privilege
// on schema" on CockroachDB 26.4, and CREATE SCHEMA IF NOT EXISTS of the
// existing schema answers the same about the database.
func Family() migratorext.Services {
	return migratorext.Services{
		CheckScript:   checkScript,
		Catalog:       catalog{},
		VersionColumn: catalog{},
		Owners:        catalog{},
		Timeouts:      timeouts{},
		// A procedure called outside a transaction may hold a COMMIT.
		ProcedureCommits:           true,
		DoBlockCommits:             true,
		Refusals:                   refusals{},
		ReadOnlyChecks:             true,
		CreateChecksPrivilegeFirst: true,
	}
}

type catalog struct{}

// PresenceQuery inspects the schema an unqualified CREATE TABLE targets,
// current_schema(), when no schema is configured, even when an older table
// with the same name exists later in search_path, so a dry run and a real
// initialization resolve the same table.
func (catalog) PresenceQuery(table migratorext.Table) (string, []any, error) {
	if table.ConfiguredSchema == "" {
		return `SELECT COUNT(*)
FROM information_schema.tables
WHERE table_schema = current_schema() AND table_name = ? AND table_type = 'BASE TABLE'`, []any{table.Name}, nil
	}
	return migratorext.InformationSchemaPresence(table.ConfiguredSchema, table.Name)
}

// ColumnExists asks information_schema in the configured schema, or in
// current_schema() when none is configured.
func (catalog) ColumnExists(ctx context.Context, q migratorext.Queryer, table migratorext.Table, column string) (bool, error) {
	query := sqlutil.Rebind(`
SELECT COUNT(*)
FROM information_schema.columns
WHERE table_schema = COALESCE(NULLIF(?, ''), current_schema())
  AND table_name = ? AND column_name = ?`, platform.Postgres)
	return migratorext.InformationSchemaColumnExists(ctx, q, query, table.ConfiguredSchema, table, column)
}

// WidenVersion widens a version column an older layout created narrower than
// BIGINT.
func (catalog) WidenVersion(ctx context.Context, q migratorext.Queryer, table migratorext.Table) error {
	var dataType string
	if err := q.QueryRowContext(ctx, sqlutil.Rebind(`
SELECT data_type
FROM information_schema.columns
WHERE table_schema = COALESCE(NULLIF(?, ''), current_schema())
  AND table_name = ? AND column_name = 'version'`, platform.Postgres),
		table.ConfiguredSchema,
		table.Name,
	).Scan(&dataType); err != nil {
		return fmt.Errorf("failed to inspect migrations version column: %w", err)
	}
	return migratorext.WidenVersion(ctx, q, dataType,
		fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE BIGINT", table.Qualified, table.Quote("version")))
}

// OwnerQuery reads the owner from pg_class and asks the server itself whether
// the current session can exercise the owner's privileges, because a name
// comparison would not follow a grant at all.
//
// The connected role itself, not a role it can act as. Membership of any kind
// says this session reaches the owner; it says nothing about who else does,
// and a table owned by a shared group role is modifiable by every other member
// -- which is the arrangement the refusal exists to catch, wearing a grant.
// A deployment that really wants a group-owned metadata table says so with the
// override.
//
// Every name is pg_catalog-qualified. search_path is attacker-influenced input
// wherever the role that squats a table can also create a schema: a function
// named pg_get_userbyid in an earlier schema would answer this guard, and the
// guard would report the squatter's table as this connection's own.
//
// No relkind filter: CREATE TABLE IF NOT EXISTS collides with any relation
// holding the name, so a partitioned table, a view or a foreign table under it
// is adopted the same way an ordinary one is. Narrowing to `r` would report a
// partitioned squat as an absent table and hand it the adoption this refusal
// exists to stop.
//
// It binds the configured schema alone, so an unconfigured run falls through
// to current_schema() inside the query. The schema recorded when the
// connection opened is not the one an unqualified CREATE TABLE resolves
// later: a `$user` schema created after that point takes precedence, and a
// lookup bound to the older name would inspect one schema while the DDL and
// the writes used another.
func (catalog) OwnerQuery(table migratorext.Table) (string, []any) {
	return `SELECT
  pg_catalog.pg_get_userbyid(c.relowner),
  current_user,
  pg_catalog.pg_get_userbyid(c.relowner) = current_user
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = COALESCE(NULLIF(?, ''), pg_catalog.current_schema())
  AND c.relname = ?`, []any{table.ConfiguredSchema, table.Name}
}

type timeouts struct{}

// Statements sets two GUCs. Inside a transaction they are transaction-local;
// outside one `SET LOCAL` is a warning and changes nothing -- measured on
// PostgreSQL 18.6 and CockroachDB v26.3.1 -- so a migration that runs outside
// a transaction takes the session spelling, and RESET returns the session to
// the value it started with.
func (timeouts) Statements(timeouts migrationfile.Timeouts, scope migratorext.Scope) (setup, restore []string, err error) {
	if scope == migratorext.ScopeSession {
		setup = make([]string, 0, 2)
		restore = make([]string, 0, 2)
		if timeouts.HasLockTimeout {
			setup = append(setup, "SET lock_timeout = '"+migratorext.MillisLiteral(timeouts.LockTimeout)+"'")
			restore = append(restore, "RESET lock_timeout")
		}
		if timeouts.HasStatementTimeout {
			setup = append(setup, "SET statement_timeout = '"+migratorext.MillisLiteral(timeouts.StatementTimeout)+"'")
			restore = append(restore, "RESET statement_timeout")
		}
		return setup, migratorext.Reversed(restore), nil
	}
	setup = make([]string, 0, 2)
	if timeouts.HasLockTimeout {
		setup = append(setup, "SET LOCAL lock_timeout = '"+migratorext.MillisLiteral(timeouts.LockTimeout)+"'")
	}
	if timeouts.HasStatementTimeout {
		setup = append(setup, "SET LOCAL statement_timeout = '"+migratorext.MillisLiteral(timeouts.StatementTimeout)+"'")
	}
	return setup, nil, nil
}

// checkScript prevents a protocol deadlock. PostgreSQL waits for copy data
// and the statement executor waits for PostgreSQL to finish the command.
func checkScript(text string) error {
	if !strings.Contains(strings.ToLower(text), "stdin") {
		return nil
	}
	for i, statement := range sqlutil.SplitStatementsWithoutCommentsForDialect(text, platform.Postgres) {
		if copiesFromStdin(statement) {
			return fmt.Errorf("statement %d uses COPY FROM STDIN, which requires a client data stream. Export the rows with pg_dump --inserts", i+1)
		}
	}
	return nil
}

func copiesFromStdin(statement string) bool {
	tokens := significantTokens(statement)
	if len(tokens) < 4 || !tokens[0].MatchIdentifierValue("COPY") {
		return false
	}
	depth := 0
	for i := 1; i < len(tokens)-1; i++ {
		switch tokens[i].Value {
		case "(":
			depth++
		case ")":
			depth--
		default:
			if depth == 0 && tokens[i].MatchIdentifierValue("FROM") && tokens[i+1].MatchIdentifierValue("STDIN") {
				return true
			}
		}
	}
	return false
}
