package migrator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
)

// valueLossGuard holds the checks of kinds [CheckKindRoundedValues] and
// [CheckKindTimeZoneLoss] a migration's body is about to run past, so they are
// evaluated again under the table lock the dialect states
// ([roundingscan.LockOf]) with nothing written between that read and the
// statement that converts their column.
//
// The precondition pass reads the rows on a session of its own, before the
// revision row and the body. A row written between that read and the
// conversion holds a value nobody read, and the server rounds it, cuts it or
// strips its zone without an error. Evaluated again where the lock keeps
// writers out until the conversion has run, the check sees every such row.
//
// The second evaluation runs on the session that runs the body, inside its
// transaction where it has one, because a lock that keeps writers out keeps
// MySQL's readers out too: a separate session would wait on the body's own
// lock. It is not a read-only transaction there, so the assertion is held to
// the same text rule as the first pass ([assertionRule]); the body it guards
// runs the file's SQL on that session anyway.
type valueLossGuard struct {
	dialect string
	lock    roundingscan.Lock
	rule    assertionRule
	version versionText
	request string
	checks  []guardedCheck
}

// guardedCheck is a check whose name reads as the column it reads, and the
// change that names that column for [roundingscan.Converts].
type guardedCheck struct {
	parents []string
	check   Check
	change  roundingscan.Change
}

type valueLossGuardKey struct{}

// valueLossGuardFrom returns the guard ctx carries, or nil.
func valueLossGuardFrom(ctx context.Context) *valueLossGuard {
	guard, _ := ctx.Value(valueLossGuardKey{}).(*valueLossGuard)
	return guard
}

// withValueLossGuard returns ctx carrying the guard of migration's body in
// direction, after its preconditions held. It carries none in a dry run,
// where no statement converts a value, when the run skips the checks, and
// for a body without such a check.
//
// It warns now, naming each table, where the run cannot hold the lock: the
// engine has none ([roundingscan.Lock.Absent]), no statement of the body
// reads as the one that converts the column a check names, or an interceptor
// would run that statement through a tool of its own.
func (m *Migrator) withValueLossGuard(ctx context.Context, migration *Migration, direction MigrationDirection) (context.Context, error) {
	if m.skipChecks || m.conn == nil || m.conn.Writer().IsDryRun() {
		return ctx, nil
	}
	dialect := m.connectionDialect()
	body := migrationSQLForDirection(migration, direction)
	checks, err := ParseChecks(body, dialect)
	if err != nil {
		return nil, fmt.Errorf("migration %d has invalid check directives: %w", m.versionText(migration.Version), err)
	}
	checks = slices.DeleteFunc(checks, func(check Check) bool {
		return !check.Kind.guardsValueLoss() || check.Phase != CheckPhaseBefore || m.valueRounding.Waives(check)
	})
	if len(checks) == 0 {
		return ctx, nil
	}
	statements := splitSQLStatementsForConnection(m.conn, body)
	claims, err := m.interceptorClaims(migration, direction)
	if err != nil {
		return nil, err
	}
	lock := roundingscan.LockOf(dialect)
	guard := &valueLossGuard{
		dialect: dialect, lock: lock, version: m.versionText(migration.Version), request: m.valueRounding.Request,
	}
	var unplaced, intercepted []string
	for _, check := range checks {
		change, named := checkedChange(check)
		switch {
		case !named:
			unplaced = append(unplaced, check.Name)
		case slices.ContainsFunc(statements, func(statement string) bool {
			return roundingscan.Converts(dialect, statement, change) && claims(statement)
		}):
			intercepted = append(intercepted, change.Table)
		case !slices.ContainsFunc(statements, func(statement string) bool { return roundingscan.Converts(dialect, statement, change) }):
			unplaced = append(unplaced, change.Table)
		default:
			guard.checks = append(guard.checks, guardedCheck{check: check, change: change})
		}
	}
	roundingscan.WarnUnlocked(ctx, unplaced, "no statement of the migration reads as the one that converts the column its check names")
	roundingscan.WarnUnlocked(ctx, intercepted, "an interceptor runs the statement that converts the column, outside the session a lock would hold")
	if len(guard.checks) == 0 {
		return ctx, nil
	}
	if !lock.Takes() {
		roundingscan.WarnUnlocked(ctx, guard.tables(guard.checks), lock.Absent())
	}
	guard.rule, err = m.checkAssertionRule(ctx, m.conn, migration, direction)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, valueLossGuardKey{}, guard), nil
}

// interceptorClaims reports, for a statement of migration's body in
// direction, whether its interceptor would run it. An interceptor that cannot
// answer is taken to claim every statement.
func (m *Migrator) interceptorClaims(migration *Migration, direction MigrationDirection) (func(string) bool, error) {
	interceptor := migration.interceptorFor(direction)
	if interceptor == nil {
		return func(string) bool { return false }, nil
	}
	claimer, answers := interceptor.(StatementClaimer)
	if !answers {
		return func(string) bool { return true }, nil
	}
	directives, err := observedFileDirectives(m.conn, migrationSQLForDirection(migration, direction), statementExecutionHooks{interceptor: interceptor})
	if err != nil {
		return nil, err
	}
	return func(statement string) bool { return claimer.ClaimsStatement(m.conn, statement, directives) }, nil
}

// checkedChange reads the column a value-loss check names, as
// roundingcheck.Name writes it: table.column, or schema.table.column.
func checkedChange(check Check) (roundingscan.Change, bool) {
	ref, parsed := tableref.ParseColumn(check.Name)
	if !parsed {
		return roundingscan.Change{}, false
	}
	return roundingscan.Change{Table: tableref.CanonicalExact(ref.Schema, ref.Table), Column: ref.Column}, true
}

// holdInTransaction takes the guard's lock on every table at the start of tx,
// before the body's first statement, and evaluates every check again on
// txConn, which queries in tx. It returns ctx without the guard, so no
// statement of the body takes the lock again. A lock that belongs to the
// session, or none, leaves ctx as it is: those are taken around the
// converting statement ([executeSQLOn]).
func holdInTransaction(ctx context.Context, tx catalog.SchemaTransaction, txConn *dbschema.DatabaseConnection) (context.Context, error) {
	guard := valueLossGuardFrom(ctx)
	if guard == nil || !guard.lock.Takes() || guard.lock.Session() {
		return ctx, nil
	}
	if err := guard.lock.Take(ctx, tx, guard.tables(guard.checks)); err != nil {
		return nil, err
	}
	if err := guard.recheck(ctx, txConn, guard.checks); err != nil {
		return nil, err
	}
	return context.WithValue(ctx, valueLossGuardKey{}, (*valueLossGuard)(nil)), nil
}

// converting returns the guarded checks whose column statement converts.
func (g *valueLossGuard) converting(statement string) []guardedCheck {
	var matched []guardedCheck
	for _, guarded := range g.checks {
		if roundingscan.Converts(g.dialect, statement, guarded.change) {
			matched = append(matched, guarded)
		}
	}
	if len(matched) > 0 && g.lock.Session() {
		matched[0].parents = referencedTables(statement, g.dialect)
	}
	return matched
}

// LOCK TABLES limits the session to its list. An ALTER adding a foreign
// key while converting a column must reach the parent on the same session.
func referencedTables(statement, dialect string) []string {
	tokens := significantSQLTokens(statement, dialect)
	var parents []string
	for i, token := range tokens {
		if !token.MatchIdentifierValue("REFERENCES") || i+1 >= len(tokens) {
			continue
		}
		name, ok := mysqlMigrationIdentifierValue(tokens[i+1])
		if !ok {
			continue
		}
		var schema string
		if i+3 < len(tokens) && tokens[i+2].Value == "." {
			schema = name
			name, ok = mysqlMigrationIdentifierValue(tokens[i+3])
			if !ok {
				continue
			}
		}
		parents = append(parents, tableref.Canonical(schema, name))
	}
	return parents
}

// run runs statement, which converts the columns of checks, on conn after
// evaluating the checks again under the guard's lock:
//
//   - a session's lock (MySQL, MariaDB) is taken on conn's own session, the
//     checks read there, the statement run, and the lock released whatever the
//     outcome;
//   - a lock that lasts until its transaction ends, on a session outside any
//     transaction, is taken in a transaction of the statement's own, which
//     commits after it;
//   - otherwise the checks are evaluated once more right before the
//     statement, without a lock, and the run warns of each table.
func (g *valueLossGuard) run(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	checks []guardedCheck,
	statement func(catalog.SchemaExecutor) error,
) error {
	if !g.lock.Takes() {
		if err := g.recheck(ctx, conn, checks); err != nil {
			return err
		}
		return statement(conn.Writer())
	}
	outside, pinned := conn.SessionOutsideTransaction(ctx)
	switch {
	case pinned && g.lock.Session():
		return g.runInSession(ctx, conn, checks, statement)
	case pinned && outside:
		return g.runInOwnTransaction(ctx, conn, checks, statement)
	case g.lock.Session():
		roundingscan.WarnUnlocked(ctx, g.tables(checks), "the statement that converts the column runs on no one session")
	default:
		roundingscan.WarnUnlocked(ctx, g.tables(checks),
			"the statement that converts the column runs inside a transaction the migration opened itself, or on no one session")
	}
	if err := g.recheck(ctx, conn, checks); err != nil {
		return err
	}
	return statement(conn.Writer())
}

// runInSession brackets statement with the session's lock on conn.
func (g *valueLossGuard) runInSession(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	checks []guardedCheck,
	statement func(catalog.SchemaExecutor) error,
) (resultErr error) {
	exec := conn.Writer()
	if err := g.lock.Take(ctx, exec, g.tables(checks)); err != nil {
		return errors.Join(err, g.lock.Release(ctx, exec))
	}
	defer func() { resultErr = errors.Join(resultErr, g.lock.Release(ctx, exec)) }()
	if err := g.recheck(ctx, conn, checks); err != nil {
		return err
	}
	return statement(exec)
}

// runInOwnTransaction runs statement in a transaction of its own on conn's
// session, which takes the lock and evaluates the checks first.
func (g *valueLossGuard) runInOwnTransaction(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	checks []guardedCheck,
	statement func(catalog.SchemaExecutor) error,
) error {
	own, err := conn.SchemaWriter().BeginTransaction(ctx)
	if err != nil {
		return fmt.Errorf("begin the transaction that locks %s against writers: %w", tableref.Phrase(checks[0].change.Table), err)
	}
	if err := g.lockedStatement(ctx, conn.WithExecutor(own), own, checks, statement); err != nil {
		return errors.Join(err, own.Rollback())
	}
	if err := own.Commit(); err != nil {
		return fmt.Errorf("commit the transaction that converts %s: %w", tableref.Phrase(checks[0].change.Table), err)
	}
	return nil
}

// lockedStatement takes the lock in own, evaluates checks on scan, which
// queries in own, and runs statement in own.
func (g *valueLossGuard) lockedStatement(
	ctx context.Context,
	scan *dbschema.DatabaseConnection,
	own catalog.SchemaTransaction,
	checks []guardedCheck,
	statement func(catalog.SchemaExecutor) error,
) error {
	if err := g.lock.Take(ctx, own, g.tables(checks)); err != nil {
		return err
	}
	if err := g.recheck(ctx, scan, checks); err != nil {
		return err
	}
	return statement(own)
}

// recheck evaluates checks on conn, as the precondition pass evaluates them,
// and says why a check that held then fails now. The failure names the check
// and the migration already, and runs inside the body, so the run records the
// migration as failed.
func (g *valueLossGuard) recheck(ctx context.Context, conn *dbschema.DatabaseConnection, checks []guardedCheck) error {
	group := checkGroup{mode: checkGroupAll, phase: CheckPhaseBefore, roundingRequest: g.request}
	for _, guarded := range checks {
		group.checks = append(group.checks, guarded.check)
	}
	if err := runCheckGroup(ctx, conn, g.rule, g.version, group); err != nil {
		if failed, ok := errors.AsType[*CheckFailedError](err); !ok || failed.Err != nil {
			return fmt.Errorf("could not repeat the check under the table lock: %w", err)
		}
		return fmt.Errorf("%w. The check held when the migration started; a row written since holds such a value", err)
	}
	return nil
}

// tables lists the tables of checks, in the order each first appears.
func (g *valueLossGuard) tables(checks []guardedCheck) []string {
	changes := make([]roundingscan.Change, len(checks))
	for i, guarded := range checks {
		changes[i] = guarded.change
	}
	tables := roundingscan.Tables(changes)
	for _, guarded := range checks {
		for _, parent := range guarded.parents {
			if !slices.Contains(tables, parent) {
				tables = append(tables, parent)
			}
		}
	}
	return tables
}
