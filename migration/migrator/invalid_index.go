package migrator

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
)

// The guard against an index a failed build left unusable is an engine
// service (see internal/migratorext.IndexGuard): the engine reads what a
// migration's creates name and what its catalog holds, and words the refusal.
// This file runs it at the points a revision row could record a migration over
// such an index: before an up run, when the body completes, before a repair,
// and before a rollback completes.

type postgresIndexObservation struct {
	identities []migratorext.IndexState
}

func (m *Migrator) startPostgresIndexObservation() {
	if m.services().Indexes == nil || m.postgresIndexObservation != nil {
		return
	}
	m.postgresIndexObservation = &postgresIndexObservation{}
}

func (m *Migrator) withPostgresIndexObservation(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
) context.Context {
	m.startPostgresIndexObservation()
	if m.postgresIndexObservation == nil {
		return ctx
	}
	return withInternalStatementObserver(ctx, func(ctx context.Context, event StatementEvent) error {
		return m.observePostgresIndexStatement(ctx, conn, event.Statement)
	})
}

func (m *Migrator) observePostgresIndexStatement(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
) error {
	if m.postgresIndexObservation == nil {
		return nil
	}
	guard := m.services().Indexes
	for _, ref := range guard.ConditionalCreates(statement) {
		state, err := guard.State(ctx, indexQueryer(conn), ref)
		if err != nil {
			return err
		}
		identity := postgresIndexIdentityState(state, ref)
		if guard.Usable(state) {
			identity.RelationID = state.RelationID
		}
		m.appendPostgresIndexIdentity(identity)
	}
	return m.observePostgresIndexConstraintAttachments(ctx, conn, statement, postgresSearchPathKnown)
}

func (m *Migrator) observePostgresIndexStatementForReplay(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
	searchPathKnowledge postgresSearchPathKnowledge,
) error {
	if m.postgresIndexObservation == nil {
		return nil
	}
	guard := m.services().Indexes
	for _, ref := range guard.ConditionalCreates(statement) {
		if ref.Schema != "" || searchPathKnowledge == postgresSearchPathKnown {
			state, err := guard.State(ctx, indexQueryer(conn), ref)
			if err != nil {
				return err
			}
			m.appendPostgresIndexIdentity(postgresIndexIdentityState(state, ref))
			continue
		}
		identities, err := guard.TargetsAcrossSchemas(ctx, indexQueryer(conn), ref)
		if err != nil {
			return err
		}
		if len(identities) == 0 {
			m.appendPostgresIndexIdentity(postgresIndexIdentityState(migratorext.IndexState{}, ref))
			continue
		}
		for _, identity := range identities {
			m.appendPostgresIndexIdentity(identity)
		}
	}
	return m.observePostgresIndexConstraintAttachments(ctx, conn, statement, searchPathKnowledge)
}

func (m *Migrator) appendPostgresIndexIdentity(identity migratorext.IndexState) {
	if slices.ContainsFunc(m.postgresIndexObservation.identities, func(existing migratorext.IndexState) bool {
		return samePostgresIndexIdentity(existing, identity)
	}) {
		return
	}
	m.postgresIndexObservation.identities = append(m.postgresIndexObservation.identities, identity)
}

func postgresIndexIdentityState(state migratorext.IndexState, ref migratorext.IndexRef) migratorext.IndexState {
	if !state.TargetFound {
		return migratorext.IndexState{
			TargetSchema: ref.Schema,
			TargetTable:  ref.Table,
			Name:         ref.Name,
		}
	}
	return migratorext.IndexState{
		TargetFound:  true,
		TargetSchema: state.TargetSchema,
		TargetTable:  state.TargetTable,
		TargetKind:   state.TargetKind,
		Name:         ref.Name,
	}
}

func samePostgresIndexIdentity(left, right migratorext.IndexState) bool {
	// A rename frees the name for another conditional create. Each
	// observed relation must survive, even when both started with that name.
	if left.RelationID != "" && right.RelationID != "" {
		return left.RelationID == right.RelationID
	}
	return left.TargetFound == right.TargetFound &&
		left.TargetSchema == right.TargetSchema &&
		left.TargetTable == right.TargetTable &&
		left.Name == right.Name
}

// refuseRepairOverUnsafeIndex refuses to record a migration applied while
// PostgreSQL cannot prove that every CREATE INDEX ... IF NOT EXISTS left an
// acceptable index on its intended target table, or reports that a concurrent
// build without the guard left an unusable one.
//
// A concurrent unique index build that fails partway leaves an invalid index
// behind. Because it occupies the name, re-issuing CREATE UNIQUE INDEX
// CONCURRENTLY IF NOT EXISTS is skipped with a notice instead of retried, so
// nothing errors and the revision row would be written as applied over a
// constraint the database is not enforcing. The generated build carries no
// guard, so running it again stops at the server's error, and `repair --force`
// is what records it without running it. Refusing leaves the operator with a
// dirty state they can still see.
//
// The probe is PostgreSQL-only by nature -- see
// [Migrator.postgresIndexStatesCreatedBySQLOn]. This deliberately ignores
// opts.Force.
// --force is documented as metadata-only repair: it relaxes a precondition
// about the revision row, not a fact about
// the database. The escape hatch is REINDEX INDEX CONCURRENTLY, which fixes the
// database rather than the bookkeeping about it. No flag on any surface relaxes
// either refusal, for the same reason: a flag can only change what Ptah records
// about the database, and the problem is the database.
//
// [Migrator.refuseUpOverUnsafeIndex] is the same refusal on the up path.
func (m *Migrator) refuseRepairOverUnsafeIndex(ctx context.Context, migration *Migration) error {
	check := func(scoped *Migrator) error {
		return scoped.refuseRepairOverUnsafeIndexSQL(
			ctx,
			scoped.noTransactionConnection(),
			migration,
			migration.UpSQL,
			migratorext.IndexRefusal{
				UnusableOutcome: "recording the migration applied would report a constraint that is not enforced",
				RetryAction:     "rerun the migration",
				UnsafeOutcome:   "recording the migration applied would report an index state the database does not provide",
			},
		)
	}
	if m.postgresIndexObservation != nil || !m.needsPostgresIndexPostcheck(migration, MigrationDirectionUp) {
		return check(m)
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		statementCount := migrationStatementCountForDialect(migration.UpSQL, scoped.connectionDialect())
		if err := scoped.restoreNoTransactionSessionPrefix(
			ctx,
			migration,
			MigrationDirectionUp,
			statementCount+1,
		); err != nil {
			return err
		}
		return check(scoped)
	})
}

func (m *Migrator) needsPostgresIndexPostcheck(migration *Migration, direction MigrationDirection) bool {
	guard := m.services().Indexes
	if guard == nil {
		return false
	}
	sqlText := migrationSQLForDirection(migration, direction)
	return len(guard.ConditionalCreates(sqlText)) > 0 || len(guard.UnconditionalBuilds(sqlText)) > 0
}

func (m *Migrator) refuseRollbackCompletionOverUnsafeIndex(ctx context.Context, migration *Migration) error {
	return m.refuseRollbackCompletionOverUnsafeIndexOn(ctx, m.noTransactionConnection(), migration)
}

func (m *Migrator) refuseRollbackCompletionOverUnsafeIndexOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
) error {
	return m.refuseRepairOverUnsafeIndexSQL(
		ctx,
		conn,
		migration,
		migration.DownSQL,
		migratorext.IndexRefusal{
			UnusableOutcome: "completing the rollback would hide an unusable index behind a deleted revision",
			RetryAction:     "resume the rollback",
			UnsafeOutcome:   "completing the rollback would hide an index state the database does not provide behind a deleted revision",
		},
	)
}

func (m *Migrator) refuseRepairOverUnsafeIndexSQL(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	sqlText string,
	refusal migratorext.IndexRefusal,
) error {
	states, err := m.postgresIndexStatesCreatedBySQLOn(ctx, conn, sqlText)
	if err != nil {
		return err
	}
	unsafe := postgresUnsafeCompletionStates(m.services().Indexes, states)
	leftBehind, err := m.postgresIndexesLeftByFailedBuildsOn(ctx, conn, sqlText)
	if err != nil {
		return err
	}
	unsafe = append(unsafe, leftBehind...)
	if len(unsafe) == 0 {
		return nil
	}
	return m.services().Indexes.RepairError(migration.Version, unsafe, refusal)
}

// postgresIndexesLeftByFailedBuildsOn returns the unusable indexes that hold a
// name an unconditional concurrent build of sqlText creates. A name nothing
// holds is no finding here, unlike for a conditional create: an ordinary create
// may be renamed or removed by a later statement of the same migration.
func (m *Migrator) postgresIndexesLeftByFailedBuildsOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	sqlText string,
) ([]migratorext.IndexState, error) {
	if conn == nil {
		return nil, nil
	}
	guard := builtin.Lookup(conn.Info().Dialect).Indexes
	if guard == nil {
		return nil, nil
	}
	states, err := m.postgresIndexStatesOn(ctx, conn, guard.UnconditionalBuilds(sqlText))
	if err != nil {
		return nil, err
	}
	var leftBehind []migratorext.IndexState
	for _, state := range states {
		if guard.Unusable(state) {
			leftBehind = append(leftBehind, state)
		}
	}
	return leftBehind, nil
}

// explainFailedIndexBuild adds what the engine's index guard reads about the
// failure of statement on conn: the unusable index that holds the name a build
// without IF NOT EXISTS stopped at. The read happens after the server's answer
// and on the session that got it, so it asks about the name as the statement
// resolved it, and a file that frees the name earlier never reaches it.
func explainFailedIndexBuild(ctx context.Context, conn *dbschema.DatabaseConnection, statement string, failure error) error {
	guard := builtin.Lookup(conn.Info().Dialect).Indexes
	if guard == nil {
		return failure
	}
	return guard.ExplainBuildFailure(ctx, indexQueryer(conn), statement, failure)
}

// refuseUpOverUnsafeIndex refuses to run a migration while PostgreSQL already
// reports a relation that prevents the migration from creating its intended
// usable index.
//
// This is the automatic half of the defect refuseRepairOverUnsafeIndex covers.
// An operator does not have to reach for repair at all: `migrations up
// --allow-dirty` (and `ptah-compat migrate apply --allow-dirty`, which reaches
// the same code) re-runs the body over the dirty row a failed concurrent build
// left, and meets the leftover on exactly the same terms -- the generated
// statement is CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS, the invalid index
// still occupies the name, PostgreSQL skips it with a notice, nothing errors,
// and the run clears the dirty state over an index that enforces nothing.
//
// It is not restricted to that retry. Measured on PostgreSQL 17.10 with the
// refusal scoped to a dirty retry: an invalid index left behind by any other
// route -- a hand-run build, a restored dump, a migration whose revision row was
// cleaned up out of band -- is skipped by the same IF NOT EXISTS on a FIRST
// attempt, the migration is recorded applied, and a duplicate write is accepted.
// The question worth asking is whether the object the migration creates is
// usable, and a revision row cannot answer it.
//
// A dry run is exempt because it records nothing to be wrong about. A
// partitioned parent index created with CREATE INDEX ... ON ONLY is accepted
// when PostgreSQL reports the expected partitioned-index catalog shape
// (relkind='I', indisready=true); it is intentionally incomplete until every
// partition index is attached and is not failed concurrent-build residue.
//
// Nothing is written when it refuses. The probe runs before any revision
// bookkeeping, so a dirty row still holds the failed attempt's own error and its
// applied/total counters: `migrations status` reports the same state it did
// before, and a later retry resumes from the same statement. Recording a second
// failure over it would reset those counters from something that is not a
// statement failure, and the next retry would re-run SQL that already committed.
//
// A body with nothing to inspect opens no session (see [planUpIndexPreflight]).
// The session the probe opens is discarded when it ends, and the backend behind
// it exits after the run has asked for the next connection, so on a server at
// its connection limit the revision row the run writes next is refused
// (SQLSTATE 53300).
func (m *Migrator) refuseUpOverUnsafeIndex(
	ctx context.Context,
	migration *Migration,
	resumeFrom int,
	txMode MigrationTxMode,
	run ownTransactionRun,
) error {
	if m.conn == nil || m.conn.Writer().IsDryRun() {
		return nil
	}
	guard := m.services().Indexes
	if guard == nil {
		return nil
	}
	statements := splitSQLStatementsForDialect(migration.UpSQL, m.connectionDialect())
	plan := planUpIndexPreflight(guard, grammarFor(m.conn), statements, resumeFrom, run)
	if !plan.inspects() {
		return nil
	}
	// The preflight replays the migration's session statements before the
	// migration runs, and PostgreSQL keeps a PREPARE or a DEALLOCATE through a
	// rollback and refuses DISCARD ALL inside a transaction. On the session
	// the run's bodies share, the replay would change the state the
	// migration's own first statements start from, so it gets a session of
	// its own, which starts from the connection's search_path. The check
	// after the body runs on the body's session.
	detached := *m
	detached.runSession = nil
	return detached.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		executionConn := scoped.noTransactionConnection()
		if txMode == MigrationTxModeNone {
			return scoped.refuseUpOverUnsafeIndexOn(ctx, executionConn, migration, plan)
		}
		tx, err := executionConn.SchemaWriter().BeginTransaction(ctx)
		if err != nil {
			return fmt.Errorf("failed to open PostgreSQL index recovery preflight: %w", err)
		}
		defer func() { _ = tx.Rollback() }()
		return scoped.refuseUpOverUnsafeIndexOn(ctx, executionConn.WithExecutor(tx), migration, plan)
	})
}

func (m *Migrator) refuseUpOverUnsafeIndexOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	plan upIndexPreflightPlan,
) error {
	unsafe, err := m.postgresIndexStatesBlockingAttempt(ctx, conn, plan)
	if err != nil || len(unsafe) == 0 {
		return err
	}
	return m.services().Indexes.ApplyError(migration.Version, unsafe)
}

// refuseUpCompletionOverUnsafeIndex is the post-execution half of the up guard.
// The preflight permits a migration to remove residue before it recreates the
// index; this probe positively proves that every conditional CREATE INDEX left
// an acceptable index on its intended table before the revision is marked clean.
func (m *Migrator) refuseUpCompletionOverUnsafeIndex(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
) error {
	if conn == nil || conn.Writer().IsDryRun() {
		return nil
	}
	states, err := m.postgresIndexStatesCreatedBySQLOn(ctx, conn, migration.UpSQL)
	if err != nil {
		return err
	}
	unsafe := postgresUnsafeCompletionStates(m.services().Indexes, states)
	if len(unsafe) == 0 {
		return nil
	}
	return m.services().Indexes.ApplyError(migration.Version, unsafe)
}

func completedMigrationIndexObservationError(
	migration *Migration,
	dialect string,
	direction MigrationDirection,
	err error,
) error {
	statements := splitSQLStatementsForDialect(migrationSQLForDirection(migration, direction), dialect)
	last := len(statements) - 1
	sourcePath := migration.upSourcePath
	if direction == MigrationDirectionDown {
		sourcePath = migration.downSourcePath
	}
	return &StatementObservationError{
		Err: err,
		Event: StatementEvent{
			Statement:  strings.TrimSpace(statements[last]),
			Index:      len(statements),
			Total:      len(statements),
			SourcePath: sourcePath,
		},
	}
}

func (m *Migrator) postgresIndexStatesCreatedBySQLOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	sqlText string,
) ([]migratorext.IndexState, error) {
	if conn == nil {
		return nil, nil
	}
	guard := builtin.Lookup(conn.Info().Dialect).Indexes
	if guard == nil {
		return nil, nil
	}
	if m.postgresIndexObservation != nil {
		if len(guard.ConditionalCreates(sqlText)) > 0 && len(m.postgresIndexObservation.identities) == 0 {
			return nil, fmt.Errorf(
				"cannot verify conditional PostgreSQL index creates because their statement-local target identities were not observed",
			)
		}
		return m.refreshPostgresIndexObservations(ctx, conn)
	}
	return m.postgresIndexStatesOn(ctx, conn, guard.ConditionalCreates(sqlText))
}

func (m *Migrator) refreshPostgresIndexObservations(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
) ([]migratorext.IndexState, error) {
	states := make([]migratorext.IndexState, 0, len(m.postgresIndexObservation.identities))
	for _, identity := range m.postgresIndexObservation.identities {
		if !identity.TargetFound {
			states = append(states, identity)
			continue
		}
		state, err := m.services().Indexes.Refresh(ctx, indexQueryer(conn), identity)
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	return states, nil
}

func postgresUnsafeCompletionStates(guard migratorext.IndexGuard, states []migratorext.IndexState) []migratorext.IndexState {
	unsafe := make([]migratorext.IndexState, 0, len(states))
	for _, state := range states {
		if !guard.Usable(state) {
			unsafe = append(unsafe, state)
		}
	}
	return unsafe
}

func (m *Migrator) postgresIndexStatesOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	refs []migratorext.IndexRef,
) ([]migratorext.IndexState, error) {
	guard := builtin.Lookup(conn.Info().Dialect).Indexes
	if len(refs) == 0 || guard == nil {
		return nil, nil
	}
	states := make([]migratorext.IndexState, 0, len(refs))
	for _, ref := range refs {
		state, err := guard.State(ctx, indexQueryer(conn), ref)
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	return states, nil
}

// indexQueryer is what an index guard reads the catalog through: the
// connection's writer when it can query, so a read inside the migration's
// transaction sees what the transaction did, and the connection otherwise.
func indexQueryer(conn *dbschema.DatabaseConnection) migratorext.RowsQueryer {
	if queryer, ok := conn.Writer().(migratorext.RowsQueryer); ok {
		return queryer
	}
	return conn
}

// upIndexPreflightStep is what the up preflight does with one statement of a
// migration body.
type upIndexPreflightStep uint8

const (
	// upIndexPreflightSkip passes over the statement.
	upIndexPreflightSkip upIndexPreflightStep = iota
	// upIndexPreflightReplay runs the statement for the session state it
	// sets, which a name a later statement creates may resolve through.
	upIndexPreflightReplay
	// upIndexPreflightInspect reads the catalog for the indexes the statement
	// creates with IF NOT EXISTS, or drops.
	upIndexPreflightInspect
)

// upIndexPreflightStatement is one statement of a migration body and what the
// up preflight does with it.
type upIndexPreflightStatement struct {
	text string
	step upIndexPreflightStep
}

// upIndexPreflightPlan is what the up preflight does with each statement of a
// migration body, in order.
type upIndexPreflightPlan []upIndexPreflightStatement

// inspects reports whether the plan reads the catalog for a statement, which
// is when the preflight opens a session.
func (p upIndexPreflightPlan) inspects() bool {
	return slices.ContainsFunc(p, func(s upIndexPreflightStatement) bool { return s.step == upIndexPreflightInspect })
}

// planUpIndexPreflight returns what the up preflight does with each of
// statements, the body of a migration resumed from resumeFrom: it inspects a
// statement that creates an index with IF NOT EXISTS or drops one, from
// resumeFrom on, and replays the session state the statements before it set.
// Statements before resumeFrom were committed by an earlier attempt and are not
// inspected. run describes a body that opens and closes its own transactions:
// the session state that ends with one of them, such as LOCK, is not replayed.
//
// The plan is computed once, before the preflight opens a session, and both
// halves read it: [Migrator.refuseUpOverUnsafeIndex] opens a session only when
// the plan inspects a statement, and [Migrator.postgresIndexStatesBlockingAttempt]
// reads the catalog only for a statement the plan inspects. One plan cannot
// become two lists. A pre-scan that passed over a statement the loop inspects
// would skip the preflight, and record the migration over an unusable index.
func planUpIndexPreflight(
	guard migratorext.IndexGuard,
	grammar bodyGrammar,
	statements []string,
	resumeFrom int,
	run ownTransactionRun,
) upIndexPreflightPlan {
	plan := make(upIndexPreflightPlan, len(statements))
	// A table change or rename only matters if a subsequent conditional
	// create could reuse the name. Keep a plain DROP INDEX observable.
	laterCreate := false
	for i := len(statements) - 1; i >= 0; i-- {
		statement := statements[i]
		plan[i] = upIndexPreflightStatement{text: statement}
		switch {
		// A lock changes no name a statement resolves, and outside a
		// transaction PostgreSQL refuses it: replaying it here would refuse
		// the migration for a reason that is not the preflight's, before
		// any revision row exists. The statement meets the server's own
		// answer when it runs.
		case ownTransactionResumeAction(i, statement, grammar, run) == noTransactionPrefixReplay &&
			!locksTables(statement, grammar.dialect):
			plan[i].step = upIndexPreflightReplay
		case i+1 < resumeFrom:
			continue
		case len(guard.ConditionalCreates(statement)) > 0:
			laterCreate = true
			plan[i].step = upIndexPreflightInspect
		default:
			for _, ref := range guard.Drops(statement) {
				if laterCreate || (ref.Table == "" && !ref.Renamed) {
					plan[i].step = upIndexPreflightInspect
					break
				}
			}
		}
	}
	return plan
}

// postgresIndexStatesBlockingAttempt returns existing relations that would keep
// an attempted CREATE INDEX from leaving a usable index on its target, for the
// statements plan inspects. A DROP suppresses a conflict only after
// PostgreSQL's catalog and search path resolve it to the same schema-level
// relation name.
func (m *Migrator) postgresIndexStatesBlockingAttempt(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	plan upIndexPreflightPlan,
) ([]migratorext.IndexState, error) {
	dropped := make(map[migratorext.IndexName]struct{})
	seen := make(map[migratorext.IndexName]struct{})
	var unsafe []migratorext.IndexState
	for _, statement := range plan {
		switch statement.step {
		case upIndexPreflightReplay:
			if err := executeSQLOn(ctx, conn, statement.text); err != nil {
				return nil, fmt.Errorf("failed to replay PostgreSQL session state for index recovery preflight: %w", err)
			}
		case upIndexPreflightInspect:
			if err := m.collectPostgresDroppedIndexNames(ctx, conn, statement.text, dropped); err != nil {
				return nil, err
			}
			states, err := m.postgresUnsafeCreateStates(ctx, conn, statement.text, dropped, seen)
			if err != nil {
				return nil, err
			}
			unsafe = append(unsafe, states...)
		case upIndexPreflightSkip:
		}
	}
	return unsafe, nil
}

// locksTables reports a LOCK statement.
func locksTables(statement, dialect string) bool {
	tokens := significantSQLTokens(statement, dialect)
	return len(tokens) > 0 && tokens[0].MatchIdentifierValue("LOCK")
}

func (m *Migrator) collectPostgresDroppedIndexNames(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
	dropped map[migratorext.IndexName]struct{},
) error {
	guard := m.services().Indexes
	for _, ref := range guard.Drops(statement) {
		names, err := guard.ResolveDropped(ctx, indexQueryer(conn), ref)
		if err != nil {
			return err
		}
		for _, name := range names {
			dropped[name] = struct{}{}
		}
	}
	return nil
}

func (m *Migrator) postgresUnsafeCreateStates(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
	dropped,
	seen map[migratorext.IndexName]struct{},
) ([]migratorext.IndexState, error) {
	guard := m.services().Indexes
	var unsafe []migratorext.IndexState
	for _, ref := range guard.ConditionalCreates(statement) {
		state, err := guard.State(ctx, indexQueryer(conn), ref)
		if err != nil {
			return nil, err
		}
		if !state.TargetFound && !state.RelationExists {
			continue
		}
		name := state.IndexName()
		if _, cleaned := dropped[name]; cleaned {
			continue
		}
		if !state.RelationExists {
			continue
		}
		if guard.Usable(state) {
			same, err := guard.SameDefinition(ctx, indexQueryer(conn), statement, state)
			if err != nil {
				return nil, err
			}
			if same {
				continue
			}
		}
		if _, duplicate := seen[name]; duplicate {
			continue
		}
		seen[name] = struct{}{}
		unsafe = append(unsafe, state)
	}
	return unsafe, nil
}

// significantSQLTokens tokenizes sqlText for dialect and drops whitespace and
// comments, leaving the token stream a grammar scan can walk by position.
func significantSQLTokens(sqlText, dialect string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(sqlText, checkLexerOptions(dialect))
	var tokens []lexer.Token
	for {
		token := lexr.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		default:
			tokens = append(tokens, token)
		}
	}
}

// PostgreSQL renames an index to the explicit constraint name when attaching
// it with ADD CONSTRAINT ... USING INDEX. Both execution and committed-prefix
// reconstruction must follow that name before checking the catalog.
func (m *Migrator) observePostgresIndexConstraintAttachments(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
	searchPathKnowledge postgresSearchPathKnowledge,
) error {
	guard := m.services().Indexes
	for _, attachment := range guard.Attachments(statement) {
		if attachment.Index.Schema == "" && searchPathKnowledge == postgresSearchPathKnown {
			target, err := guard.ResolveTarget(ctx, indexQueryer(conn), attachment.Index)
			if err != nil {
				return err
			}
			if !target.TargetFound {
				continue
			}
			attachment.Index.Schema = target.TargetSchema
		}
		m.postgresIndexObservation.attachConstraint(attachment)
	}
	return nil
}

func (o *postgresIndexObservation) attachConstraint(attachment migratorext.IndexAttachment) {
	for i := range o.identities {
		identity := &o.identities[i]
		if identity.TargetTable == attachment.Index.Table && identity.Name == attachment.Index.Name &&
			(attachment.Index.Schema == "" || identity.TargetSchema == attachment.Index.Schema) {
			identity.Name = attachment.Name
		}
	}
}
