package migrator

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/txcontrol"
)

type noTransactionPrefixAction uint8

type postgresSearchPathKnowledge uint8

const (
	noTransactionPrefixDurable noTransactionPrefixAction = iota
	noTransactionPrefixReplay
	noTransactionPrefixReject
)

const (
	postgresSearchPathUnknown postgresSearchPathKnowledge = iota
	postgresSearchPathKnown
)

func (m *Migrator) withNoTransactionSession(
	ctx context.Context,
	use func(*Migrator) error,
) (resultErr error) {
	if m.conn.Writer().IsDryRun() || m.noTransactionSession != nil {
		return use(m)
	}
	if implicitCommitDialect(m.connectionDialect()) {
		return m.conn.WithSession(ctx, func(metadataConn *dbschema.DatabaseConnection) error {
			metadataScoped := *m
			metadataScoped.conn = metadataConn
			if metadataScoped.migrationsSchema == "" {
				metadataScoped.migrationsSchema = metadataScoped.connectionMetadataSchema()
			}
			if err := metadataScoped.refuseMySQLTemporaryMetadataShadow(ctx); err != nil {
				return err
			}
			return m.withBodySession(ctx, func(bodyConn *dbschema.DatabaseConnection) error {
				scoped := metadataScoped
				scoped.noTransactionSession = bodyConn
				scoped.postgresIndexObservation = nil
				return use(&scoped)
			})
		})
	}
	return m.withBodySession(ctx, func(conn *dbschema.DatabaseConnection) error {
		scoped := *m
		scoped.noTransactionSession = conn
		scoped.postgresIndexObservation = nil
		// The session of an in-memory SQLite database is the database's one
		// connection, and the next file runs on it.
		defer func() { resultErr = errors.Join(resultErr, resetSessionSettings(ctx, conn.Writer())) }()
		if scoped.services().PinnedMetadata {
			// A database with one physical connection, such as in-memory
			// SQLite, would deadlock if checkpoints used the pool while that
			// connection is pinned. Keep metadata on the session and qualify it
			// against the connection's schema so temporary objects cannot
			// shadow the revision table.
			scoped.conn = conn
			if scoped.migrationsSchema == "" {
				scoped.migrationsSchema = scoped.connectionMetadataSchema()
			}
		}
		return use(&scoped)
	})
}

func (m *Migrator) noTransactionConnection() *dbschema.DatabaseConnection {
	if m.noTransactionSession != nil {
		return m.noTransactionSession
	}
	return m.conn
}

func (m *Migrator) restoreNoTransactionSessionPrefix(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
	resumeFrom int,
) error {
	return m.restoreSessionPrefix(ctx, migration, direction, resumeFrom, ownTransactionRun{})
}

// restoreSessionPrefix replays, on a fresh session, the session state the
// committed prefix of a resumed migration left, and refuses a prefix whose
// session state it cannot restore.
//
// run describes a body that opens and closes its own transactions. A resumed
// attempt starts after a committed point, so every transaction of the prefix
// committed. The body's BEGIN and COMMIT change no session state, and neither
// do SET LOCAL, SET TRANSACTION, SET CONSTRAINTS and LOCK inside a
// transaction, which ended with it; replaying LOCK outside a transaction is
// refused by the server. A plain SET or RESET inside one outlives the
// transaction, and is replayed as it is outside one.
func (m *Migrator) restoreSessionPrefix(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
	resumeFrom int,
	run ownTransactionRun,
) error {
	m.startPostgresIndexObservation()
	// A unit of a native migration format sets no session state the host
	// could replay; its provider keeps what a unit needs in the unit.
	if resumeFrom <= 1 || migration.nativeFormat != "" {
		return nil
	}
	executionConn := m.noTransactionConnection()
	statements := splitSQLStatementsForConnection(executionConn, migrationSQLForDirection(migration, direction))
	searchPathKnowledge := postgresSearchPathUnknown
	for i, statement := range statements[:resumeFrom-1] {
		if err := m.observePostgresIndexStatementForReplay(
			ctx,
			executionConn,
			statement,
			searchPathKnowledge,
		); err != nil {
			return fmt.Errorf(
				"migration %d cannot resolve the PostgreSQL index target recorded by statement %d: %w",
				m.versionText(migration.Version),
				i+1,
				err,
			)
		}
		switch ownTransactionResumeAction(i, statement, m.grammar(), run) {
		case noTransactionPrefixDurable:
			continue
		case noTransactionPrefixReplay:
			if err := executeSQLOn(ctx, executionConn, statement); err != nil {
				return fmt.Errorf(
					"migration %d cannot restore session state from committed statement %d before resume: %w",
					m.versionText(migration.Version),
					i+1,
					err,
				)
			}
			if changed, known := searchPathChange(m.services().Indexes, statement); changed {
				searchPathKnowledge = postgresSearchPathUnknown
				if known {
					searchPathKnowledge = postgresSearchPathKnown
				}
			}
		case noTransactionPrefixReject:
			return fmt.Errorf(
				"migration %d cannot reconstruct session state after committed statement %d because %q may depend "+
					"on session-local state that cannot be restored safely; inspect the database and choose an explicit "+
					"metadata repair instead of replaying migration SQL",
				m.versionText(migration.Version),
				i+1,
				statement,
			)
		}
	}
	return nil
}

// searchPathChange reports whether a replayed statement changes how an
// unqualified name resolves, and whether the value it leaves is known. Only
// the index guard reads the answer, so an engine without one has none.
func searchPathChange(guard migratorext.IndexGuard, statement string) (changed, known bool) {
	if guard == nil {
		return false, false
	}
	return guard.SearchPath(statement)
}

// ownTransactionResumeAction is [noTransactionResumeAction] for the statement
// at index of a committed prefix of a body run describes; see
// [Migrator.restoreSessionPrefix].
//
// The body's own transaction control is durable: a BEGIN, a COMMIT and a
// savepoint statement change no session state that outlives the transaction,
// and a COMMIT outside every transaction does nothing. Inside a committed
// transaction, a DO, SELECT, WITH or CALL is durable too, unless its text
// names something that sets session state that outlives a transaction; see
// [setsSessionState]. A function or procedure such a statement calls is not
// read, so one that sets such state itself is not restored.
func ownTransactionResumeAction(index int, statement string, grammar bodyGrammar, run ownTransactionRun) noTransactionPrefixAction {
	if run.blocks.Control(index) {
		return noTransactionPrefixDurable
	}
	if _, inside := run.transactions.Opening(index); !inside {
		return noTransactionResumeAction(statement, grammar)
	}
	tokens := significantSQLTokens(statement, grammar.dialect)
	if len(tokens) > 0 && tokens[0].MatchIdentifierValue("LOCK") {
		return noTransactionPrefixDurable
	}
	if len(tokens) > 1 && tokens[0].MatchIdentifierValue("SET") &&
		matchesAnyKeyword(tokens[1], "LOCAL", "TRANSACTION", "CONSTRAINTS") {
		return noTransactionPrefixDurable
	}
	if len(tokens) > 0 && matchesAnyKeyword(tokens[0], "DO", "SELECT", "WITH", "CALL") && !setsSessionState(statement) {
		return noTransactionPrefixDurable
	}
	return noTransactionResumeAction(statement, grammar)
}

// sessionStateWord matches, anywhere in a statement's text, a word that can
// set PostgreSQL session state a transaction's end does not take back: SET and
// RESET, set_config, a prepared statement, a notification channel, DISCARD, a
// temporary object, a session-level advisory lock and LOAD. A false match
// refuses a resume that would have been safe, which is the direction to err
// in.
var sessionStateWord = regexp.MustCompile(`(?i)\b(SET|RESET|SET_CONFIG|PREPARE|DEALLOCATE|LISTEN|UNLISTEN|DISCARD|` +
	`TEMP|TEMPORARY|PG_ADVISORY_LOCK|PG_ADVISORY_LOCK_SHARED|PG_TRY_ADVISORY_LOCK|PG_TRY_ADVISORY_LOCK_SHARED|LOAD)\b`)

// setsSessionState reports a statement whose text, a DO body's included, can
// set session state that outlives the transaction it ran in.
func setsSessionState(statement string) bool {
	return sessionStateWord.MatchString(statement)
}

// noTransactionResumeAction is what a resumed run does with one statement of
// the committed prefix of a body no transaction wraps: nothing, when the
// statement left no session state; replay it, when the state it set is the
// statement's whole effect; refuse the resume otherwise. A statement is read
// by its words, except where [transactSQLResumeAction] reads it.
func noTransactionResumeAction(statement string, grammar bodyGrammar) noTransactionPrefixAction {
	if grammar.hasUnits() {
		// A query unit carries every definition and setting it needs, and
		// the engine keeps no session state between units, so a committed
		// one leaves nothing a resumed session has to replay.
		return noTransactionPrefixDurable
	}
	if action, ok := transactSQLResumeAction(statement, grammar); ok {
		return action
	}
	if action, ok := engineResumeAction(statement, grammar); ok {
		return action
	}
	return wordsResumeAction(statement, grammar)
}

// engineResumeAction reads a statement by what its engine says it leaves in
// the session ([migratorext.SessionEffects]). ok is false where the engine
// leaves it to the shared words. A block that runs SQL Ptah cannot read may
// have set session state as well as changed the database, whatever else it
// says.
func engineResumeAction(statement string, grammar bodyGrammar) (action noTransactionPrefixAction, ok bool) {
	if txcontrol.UnreadDynamicSQL(statement, grammar.dialect) != "" {
		return noTransactionPrefixReject, true
	}
	effects := builtin.Lookup(grammar.dialect).SessionEffects
	tokens := significantSQLTokens(statement, grammar.dialect)
	if effects == nil || len(tokens) == 0 {
		return noTransactionPrefixDurable, false
	}
	switch effects.SessionEffect(statement, tokens) {
	case migratorext.SessionEffectNone:
		return noTransactionPrefixDurable, true
	case migratorext.SessionEffectOnly:
		return noTransactionPrefixReplay, true
	case migratorext.SessionEffectMixed:
		return noTransactionPrefixReject, true
	default:
		return noTransactionPrefixDurable, false
	}
}

// transactSQLResumeAction reads a T-SQL statement that runs others: a BEGIN
// ... END block, a TRY block with its CATCH block, an IF or a WHILE, an EXEC
// of a string literal, or statements written with no semicolon between them.
// Its first word says nothing about them, so it is durable when every
// statement the server runs from it is (sqlserverbatch.Leaves), and refused
// otherwise: replaying it to restore a SET would run its other statements a
// second time, and an IF may take another branch on a second run. A variable
// lives only in its batch and a PRINT sets nothing, so DECLARE, SET of a
// variable and PRINT leave no state (sqlserverbatch.ChangesNothing), on their
// own as inside a block. ok is false for any other statement that runs no
// other and for text whose statement boundaries the reader cannot find, which
// are read by their words.
func transactSQLResumeAction(statement string, grammar bodyGrammar) (action noTransactionPrefixAction, ok bool) {
	if !sqlserverbatch.Reads(grammar.dialect) {
		return noTransactionPrefixDurable, false
	}
	read, err := sqlserverbatch.Read(statement)
	if err != nil || len(read) == 0 {
		return noTransactionPrefixDurable, false
	}
	if len(read) == 1 && !runsOthers(read[0]) {
		return noTransactionPrefixDurable, sqlserverbatch.ChangesNothing(statement)
	}
	for _, leaf := range sqlserverbatch.Leaves(read) {
		if !sqlserverbatch.ChangesNothing(leaf) && wordsResumeAction(leaf, grammar) != noTransactionPrefixDurable {
			return noTransactionPrefixReject, true
		}
	}
	return noTransactionPrefixDurable, true
}

// runsOthers reports a T-SQL statement whose first words are not the
// statement the server runs.
func runsOthers(statement sqlserverbatch.Statement) bool {
	switch statement.Kind {
	case sqlserverbatch.Block, sqlserverbatch.If, sqlserverbatch.While:
		return true
	case sqlserverbatch.Simple:
		_, reads := sqlserverbatch.ExecText(statement.SQL)
		return reads
	default:
		return false
	}
}

// failedStatementRunsSeveral reports whether statement, the 1-based statement
// of body that a run with no transaction around it failed in, can have
// committed part of its work first: on T-SQL a statement may run several
// (sqlserverbatch.RunsSeveral), and the server commits each before the next
// runs. Running such a statement again repeats what committed, as resuming
// after it skips what did not, so neither is chosen for the operator. Text the
// reader cannot read counts as such a statement, since what it runs is not
// established. On every other dialect a statement is one, and runs whole or
// not at all.
func (m *Migrator) failedStatementRunsSeveral(body string, statement int) bool {
	if !sqlserverbatch.Reads(m.connectionDialect()) {
		return false
	}
	return statementRunsSeveral(splitSQLStatementsForConnection(m.noTransactionConnection(), body), statement)
}

// statementRunsSeveral is [Migrator.failedStatementRunsSeveral] for the
// T-SQL statements of a body as the migrator sends them.
func statementRunsSeveral(statements []string, statement int) bool {
	if statement < 1 || statement > len(statements) {
		return false
	}
	read, err := sqlserverbatch.Read(statements[statement-1])
	return err != nil || sqlserverbatch.RunsSeveral(read)
}

// RevisionFailedStatementRunsSeveral reports whether the dirty revision
// stopped in a statement that may have committed part of its work: the
// statement after the ones it records applied, in a body no transaction
// wraps, runs several statements on SQL Server, such as a BEGIN ... END block
// or two statements with no semicolon between them. Some of them may have
// committed before the one that failed, so `ptah migrations up --allow-dirty`
// refuses to run the statement again, and a resume from it can repeat what
// committed. It is false for a clean revision, for one whose statement
// outcome is unknown ([MigrationRevision.StatementOutcomeUnknown]), for one
// whose file is missing or now holds another statement count, and on every
// dialect but SQL Server.
func (m *Migrator) RevisionFailedStatementRunsSeveral(revision MigrationRevision) bool {
	if !revision.Dirty || revision.Error == "" || revision.StatementOutcomeUnknown() || revision.Applied >= revision.Total {
		return false
	}
	migration := m.migrationByVersion(revision.Version)
	if migration == nil {
		return false
	}
	direction := repairMigrationDirection(&revision)
	mode, err := m.resolveRepairMigrationTxMode(migration, direction)
	if err != nil || mode != MigrationTxModeNone {
		return false
	}
	body := migration.body(direction)
	if body.Format != "" || m.migrationStatementCount(body) != revision.Total {
		return false
	}
	return m.failedStatementRunsSeveral(body.Text, revision.Applied+1)
}

// refusePartlyCommittedRerun refuses a retry that would run again the
// statement a run with no transaction around it failed in, where that
// statement may have committed part of its work
// ([Migrator.failedStatementRunsSeveral]). It reads only the file and the
// plan, and runs before the pre-migration checks and before the revision row
// is touched, so a refusal leaves what the failed run recorded as it found it.
// A body that opens its own transactions resumes after the transactions that
// committed, and is not read here.
func (m *Migrator) refusePartlyCommittedRerun(
	ctx context.Context,
	migration *Migration,
	txMode MigrationTxMode,
	own ownTransactionRun,
	plan upRetryPlan,
) error {
	if txMode != MigrationTxModeNone || !own.blocks.Empty() || !plan.reuseRevision || !plan.readError ||
		!m.failedStatementRunsSeveral(migration.UpSQL, plan.resumeFrom) {
		return nil
	}
	return &partlyCommittedResumeError{
		version:   m.VersionLabel(migration.Version),
		statement: plan.resumeFrom,
		total:     m.migrationStatementCount(migration.body(MigrationDirectionUp)),
		selection: m.recoverySelection(),
		surface:   clisurface.From(ctx),
	}
}

// partlyCommittedResumeError refuses to run again, on a retry, the statement a
// run with no transaction around it failed in when that statement may have
// committed part of its work ([Migrator.failedStatementRunsSeveral]).
type partlyCommittedResumeError struct {
	// version is the migration's version as the revision names it.
	version string
	// statement is the 1-based statement that failed, of total.
	statement, total int
	// selection makes the repair it names read this directory and table.
	selection repaircommand.Selection
	// surface is the binary the caller ran, which says who runs the repair.
	surface clisurface.Surface
}

func (e *partlyCommittedResumeError) Error() string {
	next := repaircommand.Reconciled(e.version, repaircommand.DefaultRunner, e.selection)
	if e.statement < e.total {
		next = repaircommand.Repair(
			e.version, fmt.Sprintf(" --resume-from %d", e.statement+1), repaircommand.DefaultRunner, e.selection,
		) + " to run the rest, or " + next + " once you have run them yourself"
	}
	return fmt.Sprintf(
		"migration %s cannot resume automatically: statement %d runs several statements outside a transaction, "+
			"and some of them may have committed before it failed, so running it again could repeat them; "+
			"inspect the database and finish what statement %d left undone, then use %s%s",
		e.version, e.statement, e.statement, next, e.surface.RepairNote(),
	)
}

// wordsResumeAction is [noTransactionResumeAction] for a statement read by
// the words it starts with.
func wordsResumeAction(statement string, grammar bodyGrammar) noTransactionPrefixAction {
	dialect := grammar.dialect
	services := builtin.Lookup(dialect)
	tokens := significantSQLTokens(statement, dialect)
	if len(tokens) == 0 {
		return noTransactionPrefixDurable
	}
	if createsTemporaryObject(tokens, services) {
		return noTransactionPrefixReject
	}
	if matchesAnyKeyword(tokens[0],
		"SET", "RESET", "USE", "PRAGMA", "DISCARD", "LISTEN", "UNLISTEN",
		"PREPARE", "DEALLOCATE", "ATTACH", "DETACH", "LOCK", "UNLOCK",
	) {
		return noTransactionPrefixReplay
	}
	if matchesAnyKeyword(tokens[0],
		"CREATE", "ALTER", "DROP", "INSERT", "UPDATE", "DELETE", "MERGE",
		"TRUNCATE", "GRANT", "REVOKE", "COMMENT", "ANALYZE", "VACUUM",
		"REINDEX", "CLUSTER", "REFRESH", "COPY",
	) {
		return noTransactionPrefixDurable
	}
	return noTransactionPrefixReject
}

func (m *Migrator) validateNoTransactionSQL(migration *Migration, direction MigrationDirection) error {
	return noTransactionRefusal(m.conn, migration, direction, m.versionText(migration.Version))
}

// noTransactionRefusal refuses the body of direction a run on conn sends
// without a transaction when a statement of it controls the transaction
// state; version names the migration in the refusal.
func noTransactionRefusal(
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	direction MigrationDirection,
	version versionText,
) error {
	if grammarFor(conn).hasUnits() {
		// A unit carries the definitions of the statements before it, and the
		// split refuses transaction control itself, before a run or a resume
		// touches anything (see [bodyGrammar.refuse]).
		return nil
	}
	sqlText := migrationSQLForDirection(migration, direction)
	statements := splitSQLStatementsForConnection(conn, sqlText)
	for i, statement := range statements {
		statement = strings.TrimSpace(statement)
		if statement == "" || !txcontrol.Controls(statement, databaseConnectionDialect(conn)) {
			continue
		}
		return fmt.Errorf(
			"migration %d cannot run %s statement %d without a transaction because %q controls transaction state; "+
				"remove the transaction control and let Ptah checkpoint each statement independently",
			version,
			direction,
			i+1,
			statement,
		)
	}
	return nil
}

func createsTemporaryObject(tokens []lexer.Token, services migratorext.Services) bool {
	if services.HashTemporaryNames && slices.ContainsFunc(tokens, isHashTemporaryIdentifier) {
		return true
	}
	if !tokens[0].MatchIdentifierValue("CREATE") {
		return false
	}
	for _, token := range tokens[1:min(len(tokens), 5)] {
		if token.MatchIdentifierValue("TEMP") || token.MatchIdentifierValue("TEMPORARY") {
			return true
		}
	}
	return false
}

// isHashTemporaryIdentifier reports whether a token names a temporary object
// by a leading #, bracket-quoted or not.
func isHashTemporaryIdentifier(token lexer.Token) bool {
	if token.Type != lexer.TokenIdentifier {
		return false
	}
	identifier := token.Value
	if strings.HasPrefix(identifier, "[") && strings.HasSuffix(identifier, "]") {
		identifier = strings.ReplaceAll(identifier[1:len(identifier)-1], "]]", "]")
	}
	return strings.HasPrefix(identifier, "#")
}

func matchesAnyKeyword(token lexer.Token, keywords ...string) bool {
	return slices.ContainsFunc(keywords, token.MatchIdentifierValue)
}
