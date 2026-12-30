package capabilityprobe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// Attempt is one statement and the server's answer to it.
//
// Both halves are kept. A row that says only "the server refused" cannot be
// argued with; a row that quotes the statement and the server's own error text
// can be re-executed by hand from the report.
type Attempt struct {
	Statement string
	Accepted  bool
	ServerErr string
}

// String renders the attempt as one line of evidence.
func (a Attempt) String() string {
	if a.Accepted {
		return "ACCEPTED  " + collapse(a.Statement)
	}
	return "REFUSED   " + collapse(a.Statement) + "  -> " + collapse(a.ServerErr)
}

func collapse(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// session is a pinned physical connection inside a throwaway namespace.
//
// It is pinned because the namespace is session state: a pooled connection
// would run half the statements in the probe schema and half in the caller's.
// It is a namespace rather than a transaction because PostgreSQL refuses
// CREATE INDEX CONCURRENTLY inside an explicit transaction block, so
// BEGIN/ROLLBACK isolation would report two true capabilities as false.
type session struct {
	conn      *dbschema.DatabaseConnection
	dialect   string
	namespace string
	// roles are cluster-scoped objects the probe created; dropping the
	// namespace does not remove them.
	roles []string
	// serverObjects are the statements that remove the same kind of leftover
	// for PostgreSQL publications and ClickHouse policies and workloads. Measured on
	// 26.7.3.19: dropping the database a policy names leaves the policy behind
	// in system.row_policies, so a run that forgot them would make the next one
	// inherit objects it did not create. A workload belongs to the server and
	// names no database at all.
	serverObjects []string
	// broken records the transport failure that ended the run, if any.
	broken error
	// inExplicitTransaction suspends the liveness check.
	//
	// One decider deliberately provokes a refusal inside an explicit
	// transaction block, and PostgreSQL then answers every statement —
	// including SELECT 1 — with "current transaction is aborted". Reading that
	// as a dead session would abort the run at exactly the statement the run
	// exists to make. The check resumes after the ROLLBACK, where a truly dead
	// session still fails.
	inExplicitTransaction bool
}

// exec runs one statement and reports what the server did.
//
// A refusal is an observation, not an error: the whole point of the probe is
// that some statements must be refused. A DROPPED CONNECTION is a different
// thing entirely, and reading it as a refusal would report every remaining
// capability as absent. So after any failure the session is asked whether it
// is still alive, and a dead session poisons the run instead of answering it.
func (s *session) exec(ctx context.Context, statement string) Attempt {
	if s.broken != nil {
		return Attempt{Statement: statement, ServerErr: "session already broken: " + s.broken.Error()}
	}
	_, err := s.conn.ExecContext(ctx, statement)
	if err == nil {
		return Attempt{Statement: statement, Accepted: true}
	}
	if s.inExplicitTransaction {
		return Attempt{Statement: statement, ServerErr: err.Error()}
	}
	if alive := s.alive(ctx); alive != nil {
		s.broken = fmt.Errorf("session died executing %q: %w (statement error: %w)", statement, alive, err)
		return Attempt{Statement: statement, ServerErr: s.broken.Error()}
	}
	return Attempt{Statement: statement, ServerErr: err.Error()}
}

// query runs a single-value query and reports the value alongside the attempt.
func (s *session) query(ctx context.Context, statement string) (int64, Attempt) {
	if s.broken != nil {
		return 0, Attempt{Statement: statement, ServerErr: "session already broken: " + s.broken.Error()}
	}
	var value int64
	err := s.conn.QueryRowContext(ctx, statement).Scan(&value)
	if err == nil {
		return value, Attempt{Statement: statement, Accepted: true}
	}
	if alive := s.alive(ctx); alive != nil {
		s.broken = fmt.Errorf("session died executing %q: %w (statement error: %w)", statement, alive, err)
		return 0, Attempt{Statement: statement, ServerErr: s.broken.Error()}
	}
	return 0, Attempt{Statement: statement, ServerErr: err.Error()}
}

// alive returns nil while the session can still answer.
func (s *session) alive(ctx context.Context) error {
	statement := livenessSQL(s.dialect)
	var one int
	if err := s.conn.QueryRowContext(ctx, statement).Scan(&one); err != nil {
		return err
	}
	if one != 1 {
		return fmt.Errorf("session answered %s with %d", statement, one)
	}
	return nil
}

// livenessSQL is the smallest query the dialect answers.
//
// `SELECT 1` needs no FROM clause only from Oracle 23: measured, 21.3 answers
// ORA-00923, FROM keyword not found where expected. That turned every ordinary
// REFUSED verdict on 21 into a dead session, because the check that asks
// whether the connection survived was itself refused -- so the run ended at its
// own nonsense control, before a single capability question.
func livenessSQL(dialect string) string {
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		return "SELECT 1 FROM dual"
	}
	return "SELECT 1"
}

// runAll executes statements in order and stops at the first refusal.
func (s *session) runAll(ctx context.Context, statements []string) ([]Attempt, bool) {
	attempts := make([]Attempt, 0, len(statements))
	for _, statement := range statements {
		attempt := s.exec(ctx, statement)
		attempts = append(attempts, attempt)
		if !attempt.Accepted {
			return attempts, false
		}
	}
	return attempts, true
}

// tryInTransaction runs one statement inside an explicit transaction block and
// always rolls back.
//
// The block is the measurement, not the isolation: a real concurrent index
// build cannot live inside a transaction and a parser that merely swallows the
// CONCURRENTLY keyword has no reason to refuse it, so the refusal is the
// evidence. Liveness checking is suspended for the duration because an aborted
// PostgreSQL transaction answers SELECT 1 with an error too, and resumes on the
// far side of the ROLLBACK.
func (s *session) tryInTransaction(ctx context.Context, statement string) ([]Attempt, bool) {
	begin := s.exec(ctx, beginSQL(s.dialect))
	if !begin.Accepted {
		return []Attempt{begin}, false
	}
	s.inExplicitTransaction = true
	inside := s.exec(ctx, statement)
	s.inExplicitTransaction = false
	rollback := s.exec(ctx, "ROLLBACK")
	return []Attempt{begin, inside, rollback}, true
}

// beginSQL opens an explicit transaction block in the dialect's own spelling.
//
// `BEGIN` alone is not a transaction on SQL Server. It opens a BEGIN/END
// statement block, and the bare word answers `Could not find stored procedure
// 'BEGIN'` -- a refusal the caller would read as a server that declines
// transactions. ROLLBACK needs no arm: T-SQL takes it as written.
func beginSQL(dialect string) string {
	if platform.NormalizeDialect(dialect) == platform.SQLServer {
		return "BEGIN TRANSACTION"
	}
	return "BEGIN"
}

// nonsenseControl is the statement the server MUST refuse.
//
// Every "the server accepted it" row is only worth reading if the server is
// capable of saying no on this session. A connection that answers OK to
// everything — a proxy that swallows DDL, a dry-run wrapper, a driver that
// defers errors — would otherwise fill the matrix with agreements nobody
// earned. The capability presets already use this exact control in their own
// doc comments; here it gates the whole run.
const nonsenseControl = "CREATE NONSENSE ptah_capability_probe_control"

// namespaceSQL returns the statements that create and enter the throwaway
// namespace, and the statement that removes it.
func namespaceSQL(dialect, namespace string) (enter []string, leave string) {
	if platform.IsPostgresFamily(dialect) {
		return []string{
				"CREATE SCHEMA " + namespace,
				"SET search_path TO " + namespace,
			},
			"DROP SCHEMA " + namespace + " CASCADE"
	}
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		// In Oracle a schema IS a user, so the throwaway namespace is an
		// account. CREATE DATABASE below is an instance-level statement there
		// and answers ORA-01501 against a mounted database, which is what a
		// probe run reported before this arm existed.
		//
		// It needs a privileged connection -- an ordinary account answers
		// ORA-01031, insufficient privileges -- which is the same requirement
		// the CREATE DATABASE arm carries for MySQL.
		//
		// Measured on 23.26 that the isolation is real rather than merely
		// accepted: after ALTER SESSION SET CURRENT_SCHEMA, an unqualified
		// CREATE TABLE lands with the throwaway account as its owner, which is
		// exactly what confirmNamespace goes on to check. The Spanner failure
		// that check exists for -- a namespace accepted and then ignored --
		// does not happen here.
		return []string{
				"CREATE USER " + namespace + " IDENTIFIED BY ptah_capability_probe QUOTA UNLIMITED ON users",
				// The privileges an ordinary schema owner has, and no more.
				//
				// They are granted because without them the probe measures the
				// ACCOUNT rather than the engine: measured, a namespace with
				// only a quota answers ORA-01031, insufficient privileges, to
				// CREATE MATERIALIZED VIEW -- and the run recorded that as the
				// server not supporting materialized views. The same refusal
				// silently agreed with the preset on role_management, which is
				// the worse half: a privilege the account lacked read as a
				// capability the engine lacks.
				"GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE MATERIALIZED VIEW, " +
					"CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE, CREATE TYPE, " +
					"CREATE SYNONYM, CREATE ROLE TO " + namespace,
				"ALTER SESSION SET CURRENT_SCHEMA = " + namespace,
			},
			"DROP USER " + namespace + " CASCADE"
	}
	if platform.NormalizeDialect(dialect) == platform.SQLServer {
		// The leave statement changes database before it drops one, because
		// SQL Server refuses to drop the database the session is sitting in:
		// measured, `DROP DATABASE ptah_capprobe_...` from inside it answers
		// `Cannot drop database "..." because it is currently in use.` Both
		// halves travel in one batch because the caller has one string to
		// spend, and T-SQL applies USE to the statements that follow it in the
		// same batch.
		return []string{
				"CREATE DATABASE " + namespace,
				"USE " + namespace,
			},
			"USE master; DROP DATABASE " + namespace
	}
	if platform.NormalizeDialect(dialect) == platform.SQLite {
		// SQLite has no namespace inside a database to create and enter: there
		// is no CREATE DATABASE, and no statement that switches schema. The
		// throwaway namespace is the database the probe was pointed at, which
		// is why the matrix addresses this line with its own in-memory
		// database rather than a file something else might hold.
		//
		// An empty leave says there is nothing to drop, and measure skips it.
		// A statement here would have to be one that does nothing, and a
		// cleanup row reporting a no-op reads as a cleanup that ran.
		return nil, ""
	}
	// The drop ends as every drop of the engine's cleanup does
	// (descriptor.Cleanup.DropTail): on ClickHouse with the settings that
	// lift a limit the server's configuration sets on the size of a dropped
	// table, which the rows a plan writes exceed. Measured on 24.10 and 26.11
	// with both limits at 1, DROP DATABASE of a database holding a row fails
	// with code 359 and leaves it, and with the settings removes it.
	described, _ := platform.Lookup(dialect)
	return []string{
			"CREATE DATABASE " + namespace,
			"USE " + namespace,
		},
		"DROP DATABASE " + namespace + described.Cleanup.DropTail()
}

// namespaceIsolatesTheRun reports whether entering the throwaway namespace
// separates what this run creates from whatever else the target holds.
//
// It is false for exactly one dialect, and the consequence is the point.
// SQLite's namespace is the database itself, so every object the run creates
// lands beside whatever that database already holds -- which is the state
// namespaceProblem refuses. The run is therefore allowed on an empty database
// and on no other, and the occupancy count it already takes is what decides.
func namespaceIsolatesTheRun(dialect string) bool {
	return platform.NormalizeDialect(dialect) != platform.SQLite
}

// sentinelKeyType names a 64-bit integer in the dialect's own spelling.
//
// `bigint` is not universal, and the sentinel is the one statement that must
// succeed for a run to start: Oracle answers ORA-00902, invalid datatype, so a
// probe there failed before it asked a single capability question.
func sentinelKeyType(dialect string) string {
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		return "NUMBER(19)"
	}
	return "bigint"
}

// sentinelTable is the object confirmNamespace creates to find out where
// unqualified DDL actually lands.
const sentinelTable = "ptah_capprobe_sentinel"

// confirmNamespace proves the throwaway namespace took effect, and refuses the
// run when it did not.
//
// Entering it is not evidence that it applies. Measured on the Cloud Spanner
// emulator through PGAdapter: CREATE SCHEMA is accepted, SET search_path is
// accepted, and an unqualified CREATE TABLE lands in `public` regardless. Every
// object a run creates then outlives it, the DROP at the end removes an empty
// schema, and the next run against the same server reads the previous run's
// leftovers as its own findings -- which is the exact failure newNamespace
// exists to prevent, arriving through a different door.
//
// It is not hypothetical and it is not loud. Two runs against one server
// answered differently, both exiting non-zero for unrelated-looking reasons:
// nine capability disagreements on the fresh server, three on the second run,
// with thirteen `Duplicate name in schema` refusals in between
// (stokaro/ptah#942).
//
// The check is one sentinel table and one catalog count, so it costs nothing
// and it holds for every dialect: a namespace that stops applying anywhere is
// caught the first time it happens rather than the first time somebody notices
// two runs disagreeing.
func (s *session) confirmNamespace(ctx context.Context) ([]Attempt, error) {
	attempts := s.createSentinel(ctx)
	created := attempts[len(attempts)-1]
	if !created.Accepted {
		return attempts, fmt.Errorf(
			"the throwaway namespace %s could not be confirmed: creating the sentinel table was refused (%s)",
			s.namespace, created.ServerErr)
	}

	// A dialect with no namespace to enter has nothing to ask the catalog:
	// the sentinel landed in the database the probe connected to, and zero
	// here is the true answer to "did it land in the throwaway namespace".
	// What follows then decides on occupancy alone, which is the rule that
	// belongs to such a target.
	var count int64
	asked := Attempt{Statement: "no namespace to locate the sentinel in", Accepted: true}
	if namespaceIsolatesTheRun(s.dialect) {
		count, asked = s.query(ctx, sentinelLocationSQL(s.dialect, s.namespace))
		attempts = append(attempts, asked)
	}
	described, _ := platform.Lookup(s.dialect)
	dropped := s.exec(ctx, "DROP TABLE "+sentinelTable+described.Cleanup.DropTail())
	attempts = append(attempts, dropped)

	if !asked.Accepted {
		return attempts, fmt.Errorf(
			"the throwaway namespace %s could not be confirmed: the catalog would not say where the sentinel table landed (%s)",
			s.namespace, asked.ServerErr)
	}
	// The occupancy count is taken on every run rather than only when the
	// namespace failed, so the decision below is a pure function of two
	// numbers and can be measured without a server.
	occupants, counted := s.query(ctx, occupancySQLFor(s.dialect))
	attempts = append(attempts, counted)
	if !counted.Accepted {
		return attempts, fmt.Errorf(
			"the throwaway namespace %s could not be confirmed: the catalog would not say what else is on this server (%s)",
			s.namespace, counted.ServerErr)
	}
	return attempts, namespaceProblem(s.namespace, count, occupants)
}

// createSentinel creates the sentinel table, which is the first schema change
// of the run, and returns the attempt.
func (s *session) createSentinel(ctx context.Context) []Attempt {
	return []Attempt{s.exec(ctx, sentinelTableSQL(s.dialect))}
}

// occupancySQL counts the tables on the server that are not the catalog's own.
// The sentinel is dropped before this runs, so a server the probe has to itself
// counts zero.
const occupancySQL = "SELECT COUNT(*) FROM information_schema.tables " +
	"WHERE table_schema NOT IN ('information_schema', 'pg_catalog', " +
	"'mysql', 'performance_schema', 'sys')"

// oracleOccupancySQL is occupancySQL for a catalog that has no
// information_schema.
//
// The exclusion is a fact the server records rather than a list of names:
// ALL_USERS.ORACLE_MAINTAINED is 'Y' for every account Oracle created for
// itself, and a list would go stale the first time a release added one.
// Measured on 23.26 and 21.3, the count moves 0 -> 1 -> 0 as one user table
// appears and is dropped, so it is a count rather than a constant.
const oracleOccupancySQL = "SELECT COUNT(*) FROM all_tables t " +
	"JOIN all_users u ON u.username = t.owner WHERE u.oracle_maintained = 'N'"

// sqliteOccupancySQL is occupancySQL for a catalog that is one relation.
//
// SQLite has no information_schema and no namespace column to exclude: every
// object in the database is in sqlite_master, and the ones the engine made for
// itself carry the reserved sqlite_ prefix. The count is what decides whether
// a run may proceed at all here, because the database IS the namespace.
const sqliteOccupancySQL = "SELECT COUNT(*) FROM sqlite_master " +
	"WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'"

// occupancySQLFor returns the statement that counts what else is on the server.
func occupancySQLFor(dialect string) string {
	switch platform.NormalizeDialect(dialect) {
	case platform.Oracle:
		return oracleOccupancySQL
	case platform.SQLite:
		return sqliteOccupancySQL
	default:
		return occupancySQL
	}
}

// sentinelTableSQL creates the sentinel in the dialect's own spelling.
func sentinelTableSQL(dialect string) string {
	return "CREATE TABLE " + sentinelTable + " (n " + sentinelKeyType(dialect) + " PRIMARY KEY)"
}

// sentinelLocationSQL asks the catalog where the sentinel table landed.
//
// Oracle's answer comes from ALL_TABLES keyed by OWNER, and both halves are
// upper-cased because an unquoted identifier is folded there: the namespace is
// created as `ptah_capprobe_...` and stored as PTAH_CAPPROBE_....
func sentinelLocationSQL(dialect, namespace string) string {
	if platform.NormalizeDialect(dialect) == platform.Oracle {
		return fmt.Sprintf(
			"SELECT COUNT(*) FROM all_tables WHERE table_name = UPPER('%s') AND owner = UPPER('%s')",
			sentinelTable, namespace)
	}
	if platform.NormalizeDialect(dialect) == platform.SQLServer {
		// A SQL Server namespace is a database, and its information_schema
		// names one in TABLE_CATALOG. TABLE_SCHEMA holds `dbo` for every table
		// the probe creates, so the shared projection below counts zero and the
		// run reads as a namespace that was entered and then ignored.
		return fmt.Sprintf(
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '%s' AND table_catalog = '%s'",
			sentinelTable, namespace)
	}
	return fmt.Sprintf(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '%s' AND table_schema = '%s'",
		sentinelTable, namespace)
}

// namespaceProblem decides whether a run may proceed, from where the sentinel
// landed and what else is on the server.
//
// A namespace that applies is the whole answer and the server's contents are
// none of the probe's business. A namespace that does not apply is survivable
// on a server this run has to itself and on no other: the objects will land
// beside whatever is already there, outlive the run, and be read by the next
// run as findings.
//
// It is deliberately one run per server rather than a cleanup pass. The run's
// own leftovers make the NEXT run refuse, which is the same protection arriving
// one step later -- where a cleanup pass that missed an object would instead
// hand it over silently.
func namespaceProblem(namespace string, sentinelInNamespace, occupants int64) error {
	if sentinelInNamespace == 1 {
		return nil
	}
	if occupants > 0 {
		return fmt.Errorf(
			"the throwaway namespace %s was entered but does not apply, and this server already holds %d table(s): "+
				"objects this run creates would land beside them and be read as findings by the next run. "+
				"Point the probe at a server of its own",
			namespace, occupants)
	}
	return nil
}

// newNamespace returns a fresh identifier no other run will collide with. The
// machine this is developed on routinely has forty containers and several
// agents pointed at the same server, and a fixed name turns another run's
// leftovers into this run's capability findings.
func newNamespace() (string, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate probe namespace: %w", err)
	}
	return "ptah_capprobe_" + hex.EncodeToString(raw), nil
}

// dropRole removes one role with [dropRoleStatements].
func (s *session) dropRole(ctx context.Context, role string) []Attempt {
	statements := dropRoleStatements(s.dialect, role)
	attempts := make([]Attempt, 0, len(statements))
	for _, statement := range statements {
		attempts = append(attempts, s.exec(ctx, statement))
	}
	return attempts
}

// dropRoleStatements returns the statements that remove role on dialect, in
// the order they run: DROP OWNED BY where the engine has it, so a role that
// still holds a grant on an object of the namespace can go, then DROP ROLE,
// with IF EXISTS where the engine takes it (descriptor.Roles). A statement
// the engine does not have would sit in the report's cleanup as a refusal
// the run did not earn: ClickHouse, MySQL, MariaDB and SQL Server refuse
// DROP OWNED BY as a syntax error, and Oracle refuses IF EXISTS too.
func dropRoleStatements(dialect, role string) []string {
	described, _ := platform.Lookup(dialect)
	statements := make([]string, 0, 2)
	if described.Roles.DropOwned {
		statements = append(statements, "DROP OWNED BY "+role)
	}
	if described.Roles.DropIfExists {
		return append(statements, "DROP ROLE IF EXISTS "+role)
	}
	return append(statements, "DROP ROLE "+role)
}

// dropRoles removes the cluster-scoped roles the probe created, and the
// publications, policies and workloads in serverObjects. Both outlive the schema, so a run that
// forgot them would leave the server dirtier every time it ran.
func (s *session) dropRoles(ctx context.Context) []Attempt {
	attempts := make([]Attempt, 0, 2*len(s.roles)+len(s.serverObjects))
	for _, statement := range s.serverObjects {
		attempts = append(attempts, s.exec(ctx, statement))
	}
	for _, role := range s.roles {
		attempts = append(attempts, s.dropRole(ctx, role)...)
	}
	return attempts
}

// leave removes the throwaway namespace: the statement namespaceSQL returned.
//
// A dialect whose namespace is the database the probe connected to has nothing
// to leave, and an empty statement is skipped rather than executed: a refusal
// the run did not earn would sit in the one place a reader looks to see that
// the server was left as it was found.
func (s *session) leave(ctx context.Context, statement string) []Attempt {
	if statement == "" {
		return nil
	}
	return []Attempt{s.exec(ctx, statement)}
}

// enterNamespace owns cleanup until measure can install its defer. Only
// a successful first statement proves that we own the namespace.
func (s *session) enterNamespace(ctx context.Context, enter []string, leave string) error {
	attempts, ok := s.runAll(ctx, enter)
	if ok {
		return nil
	}
	failure := attempts[len(attempts)-1].ServerErr
	if attempts[0].Accepted {
		for _, drop := range s.leave(ctx, leave) {
			if !drop.Accepted {
				return fmt.Errorf("create the throwaway probe namespace %s: %s (cleanup failed: %s)", s.namespace, failure, drop)
			}
		}
	}
	return fmt.Errorf("create the throwaway probe namespace %s: %s", s.namespace, failure)
}
