package migrator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/deferral"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migrationsplit"
	"ptah.run/internal/sensitivesql"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/internal/txrequire"
	"ptah.run/migration/internal/stmttrace"
	"ptah.run/migration/migrationfile"
)

// MigrationFunc represents a migration function that operates on a database connection
type MigrationFunc func(context.Context, *dbschema.DatabaseConnection) error

// splitSQLStatementsForConnection splits sql into individual statements using
// the connection's dialect, so string-literal boundaries are scanned correctly
// for that engine (a backslash is a C-style escape only for MySQL/MariaDB/
// ClickHouse) and a semicolon inside a backslash-escaped literal cannot leak
// out into a separately-executed statement. A nil connection falls back to the
// dialect-blind split.
//
// The units are the connection's (see [grammarFor]): the units a provider
// that splits migration bodies divides the body into, the queries of a
// built-in engine with query units, or statements.
func splitSQLStatementsForConnection(conn *dbschema.DatabaseConnection, sql string) []string {
	if conn == nil {
		return statementsAsWritten(sql, "")
	}
	return grammarFor(conn).statements(migrationsplit.SQL(sql))
}

// splitSQLStatementsForDialect splits a migration body into the units the
// migrator runs, counts and records progress over on a database/sql
// connection to dialect: statements, or the queries the engine runs the body
// as where it has query units.
func splitSQLStatementsForDialect(sql, dialect string) []string {
	return grammarForDialect(dialect).statements(migrationsplit.SQL(sql))
}

// statementsAsWritten splits sql into the statements the migrator runs. A
// comment before a statement's first token is the file's note to its reader
// and stays out, as does a statement that is only comments. A comment inside
// a statement is part of what the author wrote and is sent with it, as the
// community binary sends it: MySQL and SQL Server keep a trigger's or a
// routine's body as it arrives, so with the comment taken out the stored body
// lacks it, and a comparison that reads the body back finds it changed on
// every run.
func statementsAsWritten(sql, dialect string) []string {
	statements := sqlutil.SplitSQLStatementsForDialect(sql, dialect)
	kept := statements[:0]
	for _, statement := range statements {
		if statement = withoutLeadingComments(statement, dialect); statement != "" {
			kept = append(kept, statement)
		}
	}
	return kept
}

// withoutLeadingComments returns statement from its first token on, scanned
// with the dialect's lexer, or "" when it holds only comments and whitespace.
func withoutLeadingComments(statement, dialect string) string {
	options := lexer.Options{}
	if dialect = platform.NormalizeDialect(dialect); dialect != "" {
		options = dialectlexer.Options(dialect)
	}
	scanner := lexer.NewLexerWithOptions(statement, options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenComment && token.Type != lexer.TokenWhitespace {
			return strings.TrimSpace(statement[token.Start:])
		}
	}
	return ""
}

func splitSQLStatementsPreservingCommentsForDialect(sql, dialect string) []string {
	statements := sqlutil.SplitSQLStatementsForDialect(sql, dialect)
	filtered := statements[:0]
	for _, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		withoutComments := strings.TrimSpace(sqlutil.StripCommentsForDialect(stmt, dialect))
		if stmt != "" && withoutComments != "" {
			filtered = append(filtered, stmt)
		}
	}
	return filtered
}

// StatementInterceptor lets an external executor take over individual
// migration statements — for example, routing ALTER TABLE statements through
// an online-DDL tool (gh-ost, pt-online-schema-change) instead of executing
// them on the migration connection.
//
// ValidateDirectives is called for every migration a run selected before the
// run's first statement, so a bad directive fails the run with nothing applied
// instead of surfacing only when the first affected statement is reached. It
// is called again before the migration's own first statement, so it must
// answer from the directives alone.
//
// ExecuteStatement receives one statement (comments stripped) together with
// the file-level directives of the migration it came from (see
// migrationfile.ParseDirectives). It returns handled=true when it fully executed the
// statement itself; on handled=false the migrator executes the statement
// normally. A non-nil error aborts the migration.
//
// On an engine with query units the unit offered is a unit rather than a
// statement, and only a unit that runs outside a transaction is offered: a
// unit that changes data only commits in one transaction together with the
// record of its progress, which no other executor could join.
type StatementInterceptor interface {
	ValidateDirectives(directives map[string]string) error
	ExecuteStatement(ctx context.Context, conn *dbschema.DatabaseConnection, stmt string, directives map[string]string) (handled bool, err error)
}

// StatementClaimer is the optional half of [StatementInterceptor]: an
// interceptor that can say, without executing anything, whether it would take
// over a given statement.
//
// It exists so a caller can refuse the migrations an interceptor would touch
// instead of every migration one was installed for. `ptah migrations up`
// installs an online-DDL interceptor on every run, and without this the
// MySQL-family transaction guard refused bodies with no ALTER in them at all
// (stokaro/ptah#3359).
//
// An interceptor that does not implement it is treated as claiming every
// statement, because a caller cannot know what it would do.
//
// On a MySQL-family database in tx-mode file a run asks ClaimsStatement of
// every migration it selected before the run's first statement, and again
// before the migration's own first statement, so it must answer from its
// arguments alone.
type StatementClaimer interface {
	ClaimsStatement(conn *dbschema.DatabaseConnection, statement string, directives map[string]string) bool
}

// StatementValidator rejects unsafe or unsupported migration statements
// without taking over their execution. A run validates every statement of
// every file it selected before the run's first statement, and each file again
// before its own first statement, so ValidateStatement must answer from the
// statement alone.
type StatementValidator interface {
	ValidateStatement(stmt string) error
}

// StatementRewriter is a [StatementValidator] whose acceptance of a statement
// holds only for the statement it rewrites, which a run sends in place of the
// one it validated.
//
// It exists for the replay of a history on a disposable database, where a
// statement runs confined to that database only with something added to it:
// on ClickHouse, a table of a Replicated MergeTree engine on an Atomic
// database gets a fresh UUID, which its replica path is derived from. A run
// that installed such a validator, with [Migrator.WithStatementValidator] or
// the [WithStatementValidator] provider option, asks RewriteStatement for
// every SQL statement it executes, the revision table's included, and sends
// the answer. The text a run records and reports, and every checksum, stay the
// migration's own.
type StatementRewriter interface {
	StatementValidator
	// RewriteStatement returns the statement to send for stmt, or stmt itself.
	// A statement it returns rewritten is one it leaves as it is when asked
	// again.
	RewriteStatement(stmt string) string
}

// MetadataTableConfiner is a [StatementValidator] that changes the engine of
// the migrator's own tables where the engine [Migrator.WithMigrationsEngine]
// named reaches past the database the run replays on.
//
// The named engine is chosen for the target database. On ClickHouse a
// Replicated MergeTree engine with a fixed Keeper path is how the revision
// table on every node of the target joins one replica set, and a replay that
// created its revision table with the same path on a disposable database
// would join it too. A run with such a validator asks ConfineMetadataTable for
// the statement that creates the revision table, the migration log or the
// repeatable migration record, then validates the answer as it validates a
// migration's statement, so an engine the validator cannot confine is still
// refused. A run without one creates the tables with the engine as named.
type MetadataTableConfiner interface {
	StatementValidator
	// ConfineMetadataTable returns statement, which creates one of the
	// migrator's tables with the named engine, as the run creates it, or
	// statement itself.
	ConfineMetadataTable(statement string) string
}

type statementRewriterKey struct{}

// withStatementRewriter returns ctx carrying validator, when validator is a
// [StatementRewriter], for [executeSQLOn] to ask; ctx otherwise, with the
// rewriter it already carries, if any.
func withStatementRewriter(ctx context.Context, validator StatementValidator) context.Context {
	rewriter, ok := validator.(StatementRewriter)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, statementRewriterKey{}, rewriter)
}

// rewrittenStatement is the statement a run sends for sql: the rewrite of the
// [StatementRewriter] ctx carries, or sql itself.
func rewrittenStatement(ctx context.Context, sql string) string {
	rewriter, ok := ctx.Value(statementRewriterKey{}).(StatementRewriter)
	if !ok {
		return sql
	}
	return rewriter.RewriteStatement(sql)
}

// TransactionBoundaryValidator is a [StatementValidator] that can also read a
// whole migration file for the transaction the file opens and closes itself.
//
// It exists for the replay of an existing history, where a file written for a
// runner that sends it as it is begins with BEGIN and ends with COMMIT. The
// statements it names are accepted as the file's own boundaries; every other
// statement is validated as usual. Nothing in it is reached by a validator
// that does not implement it, so a caller that installs a plain
// [StatementValidator] keeps refusing the same statements it always did.
type TransactionBoundaryValidator interface {
	StatementValidator
	// TransactionBoundaries returns the indexes, in statements, of the
	// statements that are the file's own transaction boundaries. A non-nil
	// error refuses the whole file.
	TransactionBoundaries(statements []string) ([]int, error)
}

// RoleStatementValidator is a [StatementRewriter] that can also read a whole
// migration file for the statements with which the file acts as another role
// and takes that back, such as SET ROLE and RESET ROLE.
//
// It exists for the replay of a history on a disposable database. A file that
// gives a view to its owner can need the owner's rights for a statement after
// that, and the replay runs the whole file as one role. The statements the
// validator names are accepted as a pair, where one of them alone is refused,
// and [StatementRewriter.RewriteStatement] says what the run sends in their
// place. Every other statement is validated as usual.
type RoleStatementValidator interface {
	StatementRewriter
	// RoleStatements returns the indexes, in statements, of the role changes
	// it accounts for.
	RoleStatements(statements []string) []int
}

// StatementEvent describes one successfully executed migration statement.
// Directives is an event-local copy; observers may modify it without affecting
// migration execution or later events.
type StatementEvent struct {
	SourcePath string
	// Statement is the statement's SQL, or, for a migration written in a
	// native migration format, the source text of the unit the provider
	// split from the file.
	Statement  string
	Index      int
	Total      int
	Directives map[string]string
}

// StatementObserver receives successfully executed migration statements. It is
// called after either an interceptor or the normal migrator path executes the
// statement. When a Migrator executes SQL in no-transaction mode, the observer
// runs after Ptah durably checkpoints that statement's progress. A body that
// runs its own transactions ([WithOwnTransactions]) is observed statement by
// statement too, a statement inside a transaction that has not committed yet
// included: a later failure can take such a statement back, and only the
// statement that commits the transaction is checkpointed. Returning an error
// aborts the migration.
type StatementObserver interface {
	ObserveStatement(ctx context.Context, event StatementEvent) error
}

// StatementObserverFunc adapts a function to StatementObserver.
type StatementObserverFunc func(context.Context, StatementEvent) error

// ObserveStatement calls f with the successfully executed statement.
func (f StatementObserverFunc) ObserveStatement(
	ctx context.Context,
	event StatementEvent,
) error {
	return f(ctx, event)
}

type statementExecutionHooks struct {
	interceptor StatementInterceptor
	validator   StatementValidator
	observer    StatementObserver
	// ownTransactions marks the files of a directory written for a runner
	// that opens no transaction around a file; see [WithOwnTransactions].
	ownTransactions bool
}

// refusalRemedy words the way out of a transaction preflight refusal for the
// directory, or returns nil for the finding's own.
func (h statementExecutionHooks) refusalRemedy() func(txrequire.Reason) string {
	if h.ownTransactions {
		return unwrappedRemedy
	}
	return nil
}

type statementProgressRecorder func(context.Context, StatementEvent) error

type statementProgressHooks struct {
	before statementProgressRecorder
	after  statementProgressRecorder
	// settle, when set, writes the progress that after put off; see
	// [statementLedger].
	settle func(ctx context.Context) error
	// commit, when set, runs a statement it claims and records its progress
	// in one transaction, in place of before, the execution and after; see
	// [Migrator.withRecordedStatementProgress].
	commit statementCommitter
}

// statementCommitter runs a statement together with the record of its
// progress. claims reports whether it takes the statement at all.
type statementCommitter struct {
	claims func(event StatementEvent) bool
	run    func(ctx context.Context, event StatementEvent) error
}

// withStatementCommitter installs committer beside the progress recorders
// already in ctx.
func withStatementCommitter(ctx context.Context, committer statementCommitter) context.Context {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	hooks.commit = committer
	return context.WithValue(ctx, statementProgressRecorderContextKey{}, hooks)
}

// commitStatement runs event's statement through the committer in ctx when one
// is installed and claims it, and reports whether it did. A statement it
// claims is not run or recorded by anything else.
func commitStatement(ctx context.Context, event StatementEvent) (bool, error) {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	if hooks.commit.run == nil || !hooks.commit.claims(event) {
		return false, nil
	}
	if err := settleStatementProgress(ctx); err != nil {
		return true, err
	}
	return true, hooks.commit.run(ctx, event)
}

// settleStatementProgress makes the record count every statement that ran,
// before something that relies on it.
func settleStatementProgress(ctx context.Context) error {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	if hooks.settle == nil {
		return nil
	}
	return hooks.settle(ctx)
}

type statementProgressRecorderContextKey struct{}

type internalStatementObserver func(context.Context, StatementEvent) error

type internalStatementObserverContextKey struct{}

type migrationResumeContextKey struct{}

// withMigrationResume declares that statements before resumeFrom (1-based) were
// already committed by an earlier attempt at the same migration, so this attempt
// must skip them rather than execute them a second time.
//
// The floor travels in the context rather than as an execution-path parameter
// because the two statement loops that need it, [executeSQLStatements] and
// [executeMigrationFileSQL], are reached through the caller-supplied
// sqlMigrationFunc indirection, which has no room for a new argument.
//
// resumeFrom <= 1 means "run everything", which is the value every first attempt
// installs, so an absent key and a fresh run behave identically.
func withMigrationResume(ctx context.Context, resumeFrom int) context.Context {
	if resumeFrom <= 1 {
		return ctx
	}
	return context.WithValue(ctx, migrationResumeContextKey{}, resumeFrom)
}

// migrationStatementAlreadyApplied reports whether the 1-based statement index
// was committed by an earlier attempt and must not run again.
func migrationStatementAlreadyApplied(ctx context.Context, index int) bool {
	resumeFrom, _ := ctx.Value(migrationResumeContextKey{}).(int)
	return index < resumeFrom
}

func migrationAppliedFloor(ctx context.Context) int {
	return migrationResumeFrom(ctx) - 1
}

func migrationResumeFrom(ctx context.Context) int {
	resumeFrom, _ := ctx.Value(migrationResumeContextKey{}).(int)
	return max(resumeFrom, 1)
}

type statementProgressError struct {
	err     error
	event   StatementEvent
	applied int
	phase   string
}

func (e *statementProgressError) Error() string {
	return fmt.Sprintf("failed to checkpoint migration progress %s statement %d: %v", e.phase, e.event.Index, e.err)
}

func (e *statementProgressError) Unwrap() error {
	return e.err
}

func withStatementProgressRecorder(
	ctx context.Context,
	before,
	after statementProgressRecorder,
) context.Context {
	return context.WithValue(ctx, statementProgressRecorderContextKey{}, statementProgressHooks{
		before: before,
		after:  after,
	})
}

func recordStatementProgressBefore(ctx context.Context, event StatementEvent) error {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	if hooks.before == nil {
		return nil
	}
	if err := hooks.before(ctx, event); err != nil {
		return &statementProgressError{
			err:     err,
			event:   event,
			applied: event.Index - 1,
			phase:   "before",
		}
	}
	return nil
}

// markedStatementFailure wraps the failure of a statement that ran after
// recordStatementProgressBefore, when that recorded a mark: only a marked
// statement has an outcome a failure can leave unknown. A canceled run is
// judged by preservesUnknownStatementOutcome from the context.
func markedStatementFailure(ctx context.Context, conn *dbschema.DatabaseConnection, statement string, err error) error {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	if hooks.before == nil {
		return err
	}
	return markedResumeFailure(ctx, conn, statement, err)
}

// markedResumeFailure wraps the failure of a statement a resume marked in
// flight before it ran it, as markedStatementFailure wraps one a run marked. A
// failure that leaves the statement's outcome unknown keeps the mark, so no
// later run reads the statement as one that failed and runs it again.
func markedResumeFailure(ctx context.Context, conn *dbschema.DatabaseConnection, statement string, err error) error {
	if ctx.Err() != nil {
		return err
	}
	return answeredFailure(ctx, conn, servicesFor(conn), databaseConnectionDialect(conn), statement, err)
}

func recordStatementProgressAfter(ctx context.Context, event StatementEvent) error {
	hooks, _ := ctx.Value(statementProgressRecorderContextKey{}).(statementProgressHooks)
	if hooks.after == nil {
		return nil
	}
	if err := hooks.after(ctx, event); err != nil {
		return &statementProgressError{
			err:     err,
			event:   event,
			applied: event.Index,
			phase:   "after",
		}
	}
	return nil
}

func withInternalStatementObserver(ctx context.Context, observer internalStatementObserver) context.Context {
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, internalStatementObserverContextKey{}, observer)
}

func observeExecutedStatement(ctx context.Context, event StatementEvent) error {
	observer, _ := ctx.Value(internalStatementObserverContextKey{}).(internalStatementObserver)
	if observer == nil {
		return nil
	}
	if err := observer(ctx, event); err != nil {
		return &StatementObservationError{Err: err, Event: event}
	}
	return nil
}

func recordAndObserveExecutedStatement(ctx context.Context, event StatementEvent) error {
	if err := recordStatementProgressAfter(ctx, event); err != nil {
		return err
	}
	watchTransaction(ctx, event)
	return observeExecutedStatement(ctx, event)
}

type migrationExecutionMode int

const (
	migrationExecutionTransactional migrationExecutionMode = iota
	migrationExecutionNoTransaction
)

type sqlMigrationFunc func(context.Context, *dbschema.DatabaseConnection, migrationExecutionMode) error

type sqlMigrationFile struct {
	fn           sqlMigrationFunc
	sql          string
	sourcePath   string
	timeouts     migrationfile.Timeouts
	txMode       migrationfile.FileTxMode
	txModeSource migrationfile.FileTxModeSource
	txModeErr    error
	// interceptor is the one installed for this migration, kept rather than
	// reduced to a flag: whether it would take over a statement of this body
	// is a question only it can answer, and the answer differs per statement.
	interceptor StatementInterceptor
	// ownsTransactions reports whether the file opens and closes its own
	// transaction, as the validator installed for it reads the file. It is nil
	// when no validator that reads boundaries was installed.
	ownsTransactions func(conn *dbschema.DatabaseConnection) (bool, error)
	// refuseInsideTransaction is the check [executeMigrationFileSQL] makes
	// before the file's first statement when it runs the file inside a
	// transaction, so a run can ask it before it marks anything; see
	// [Migrator.refuseWhatATransactionRefuses].
	refuseInsideTransaction func(conn *dbschema.DatabaseConnection) error
	// refuseByHooks is what [executeMigrationFileSQL] refuses, in every mode,
	// before the file's first statement on behalf of the hooks installed for
	// the file; see [refuseWhatTheHooksRefuse]. A run asks it before it marks
	// anything; see [Migrator.refuseWhatAFileRefuses].
	refuseByHooks func(conn *dbschema.DatabaseConnection) error
	// checkFiles are the raw Atlas txtar checks.sql and checks/*.sql sections.
	// They remain unsplit until execution, when the target dialect is known.
	checkFiles []migrationfile.AtlasTxtarCheckFile
	// strayDown names an .up.sql or .down.sql file that holds a down.sql
	// section, and is empty for any other; see [StrayDownSectionError].
	strayDown string
}

// StrayDownSectionError reports an Atlas txtar archive in an .up.sql or
// .down.sql file that holds a down.sql section. The rollback of such a migration
// is its .down.sql file, so nothing runs the section, and a rollback without it
// would report success. A run refuses the file before anything changes. A file
// that is applied already is not refused, because its text can no longer change.
type StrayDownSectionError struct {
	// Path is the file that holds the section.
	Path string
}

func (e *StrayDownSectionError) Error() string {
	return fmt.Sprintf(
		"invalid Atlas txtar migration %s: a migration written as .up.sql and .down.sql files takes its rollback "+
			"from the %s section of the .down.sql file, so nothing runs this %s section; move its statements there",
		e.Path, migrationfile.AtlasTxtarMigrationSection, migrationfile.AtlasTxtarDownSection,
	)
}

// EmptyRollbackError reports a migration whose down file holds no statements and
// does not say so on purpose. Rolling it back would run nothing and move the
// version anyway, so the objects the up file made stay, and the next apply of
// that up file fails on them. The rollback is refused before anything changes.
//
// For a down file of a native format it reports an empty file, or one of white
// space alone. Such a file says nothing, where a file the provider splits into
// no units states that the migration has no rollback.
type EmptyRollbackError struct {
	// Version is the migration's version.
	Version int64
	// Description is the migration's description.
	Description string
	// Path names the down file. It is empty for a migration built in code with
	// [CreateMigrationFromSQL] that has no description.
	Path string
	// versionLabel names Version as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
	// format is the native migration format the down file is written in,
	// and empty for SQL.
	format string
}

func (e *EmptyRollbackError) Error() string {
	if e.format != "" {
		return fmt.Sprintf(
			"migration %d has an empty down file (%s), so a rollback would change nothing and still move the version; "+
				"write the rollback, or state that it has none with a file of migration format %q that holds no units",
			versionText{number: e.Version, label: e.versionLabel}, cmp.Or(e.Path, e.Description), e.format,
		)
	}
	return fmt.Sprintf(
		"migration %d has a down file with no statements (%s), so a rollback would change nothing and still move the version; "+
			"write the rollback, or state that it has none with `-- +ptah %s` at the top of the down file",
		versionText{number: e.Version, label: e.versionLabel}, cmp.Or(e.Path, e.Description), migrationfile.DirectiveEmptyRollback,
	)
}

// EmptyRollbackConflictError reports a down file that states it has no rollback
// and holds statements. Either half of that could be the mistake, so the rollback
// runs neither.
type EmptyRollbackConflictError struct {
	// Version is the migration's version.
	Version int64
	// Path names the down file.
	Path string
	// Statements counts the statements the down file holds.
	Statements int
	// versionLabel names Version as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
}

func (e *EmptyRollbackConflictError) Error() string {
	return fmt.Sprintf(
		"migration %d: %s states `-- +ptah %s` and holds %d statement(s); remove the directive or the statements",
		versionText{number: e.Version, label: e.versionLabel}, e.Path, migrationfile.DirectiveEmptyRollback, e.Statements,
	)
}

type atlasSQLMigrationFile struct {
	up      sqlMigrationFile
	down    sqlMigrationFile
	hasDown bool
}

// AtlasDownNotImplementedError reports an Atlas migration that lacks an
// embedded down.sql section. Ptah does not yet synthesize Atlas dynamic down
// plans from the current database state and a dev database.
type AtlasDownNotImplementedError struct {
	Version int64
	// revisionVersion is the version the message names, and empty where the
	// message names the number. The refusal before a rollback runs sets it
	// only for an Atlas file whose version is not a number.
	revisionVersion string
	Description     string
}

func (e *AtlasDownNotImplementedError) Error() string {
	version := e.revisionVersion
	if version == "" {
		version = strconv.FormatInt(e.Version, 10)
	}
	return fmt.Sprintf(
		"migration %s has no Atlas down migration; dynamic Atlas-style down migrations are not implemented yet; add an atlas txtar down.sql section or migrate down manually",
		version,
	)
}

// CheckpointRollbackError reports a rollback that targets a version below an
// applied checkpoint. The checkpoint squashed the intermediate history into a
// single snapshot, so that state cannot be reconstructed by rolling back.
type CheckpointRollbackError struct {
	TargetVersion     int64
	CheckpointVersion int64
	// versionLabel names TargetVersion as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
	// checkpointLabel names CheckpointVersion as versionLabel names
	// TargetVersion.
	checkpointLabel string
}

func (e *CheckpointRollbackError) Error() string {
	checkpoint := versionText{number: e.CheckpointVersion, label: e.checkpointLabel}
	return fmt.Sprintf(
		"cannot roll back to version %d: it is below checkpoint %d, whose squashed history cannot be reconstructed; roll back to version %d (the checkpoint) or to 0 (drop everything) instead",
		versionText{number: e.TargetVersion, label: e.versionLabel}, checkpoint, checkpoint,
	)
}

func migrationFuncFromSQLFilenameWithMetadata(
	filename string,
	fsys fs.FS,
	hooks statementExecutionHooks,
	atlasTemplateData any,
) (sqlMigrationFile, error) {
	sql, err := readSQLMigrationFile(fsys, filename, atlasTemplateData)
	if err != nil {
		return sqlMigrationFile{}, err
	}
	return migrationFuncFromSQLContentWithMetadata(filename, sql, hooks)
}

// migrationFuncFromSQLContentWithMetadata builds one half of a migration from
// the already-read (and template-rendered) content of a file whose name gives
// its direction, .up.sql or .down.sql: a txtar archive contributes its
// migration.sql section and its check files, any other content is executed
// as-is. A down.sql section is marked in both; see [StrayDownSectionError].
func migrationFuncFromSQLContentWithMetadata(
	filename, sql string,
	hooks statementExecutionHooks,
) (sqlMigrationFile, error) {
	atlasMigrationFile, ok, err := atlasSQLMigrationFileFromSQL(filename, sql, hooks)
	if err != nil {
		return sqlMigrationFile{}, err
	}
	if ok {
		file := atlasMigrationFile.up
		if atlasMigrationFile.hasDown {
			file.strayDown = filename
		}
		return file, nil
	}

	return migrationFuncFromSQLStringWithMetadata(filename, sql, hooks)
}

// atlasSQLMigrationFileFromSQLContentWithMetadata builds both halves of an
// Atlas migration from already-read (and template-rendered) file content: a
// txtar archive contributes its migration.sql and optional down.sql sections,
// any other content becomes an up-only migration.
func atlasSQLMigrationFileFromSQLContentWithMetadata(
	filename, sql string,
	hooks statementExecutionHooks,
) (atlasSQLMigrationFile, error) {
	atlasMigrationFile, ok, err := atlasSQLMigrationFileFromSQL(filename, sql, hooks)
	if err != nil {
		return atlasSQLMigrationFile{}, err
	}
	if ok {
		return atlasMigrationFile, nil
	}

	up, err := migrationFuncFromSQLStringWithMetadata(filename, sql, hooks)
	if err != nil {
		return atlasSQLMigrationFile{}, err
	}
	return atlasSQLMigrationFile{up: up}, nil
}

func readSQLMigrationFile(fsys fs.FS, filename string, atlasTemplateData any) (string, error) {
	sql, _, err := migrationfile.RenderAtlasTemplateSQL(fsys, filename, atlasTemplateData)
	return sql, err
}

func atlasSQLMigrationFileFromSQL(filename, sql string, hooks statementExecutionHooks) (atlasSQLMigrationFile, bool, error) {
	parsed, ok, err := migrationfile.ParseAtlasTxtar(filename, sql)
	if err != nil || !ok {
		return atlasSQLMigrationFile{}, ok, err
	}

	up, err := migrationFuncFromSQLStringWithMetadata(filename+"#"+migrationfile.AtlasTxtarMigrationSection, parsed.MigrationSQL, hooks)
	if err != nil {
		return atlasSQLMigrationFile{}, true, err
	}
	up.checkFiles = parsed.CheckFiles
	atlasMigrationFile := atlasSQLMigrationFile{up: up}
	if parsed.HasDown {
		down, err := migrationFuncFromSQLStringWithMetadata(filename+"#"+migrationfile.AtlasTxtarDownSection, parsed.DownSQL, hooks)
		if err != nil {
			return atlasSQLMigrationFile{}, true, err
		}
		atlasMigrationFile.down = down
		atlasMigrationFile.hasDown = true
	}
	return atlasMigrationFile, true, nil
}

func migrationFuncFromSQLStringWithMetadata(filename, sql string, hooks statementExecutionHooks) (sqlMigrationFile, error) {
	timeouts, err := migrationfile.ParseTimeouts(sql)
	if err != nil {
		return sqlMigrationFile{}, err
	}

	txMode := migrationfile.ParseFileTxMode(filename, sql)
	if txMode.Err != nil && txMode.Source == migrationfile.FileTxModeSourcePtah {
		return sqlMigrationFile{}, fmt.Errorf("invalid migration directives in %s: %w", filename, txMode.Err)
	}
	return sqlMigrationFile{
		fn: func(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrationExecutionMode) error {
			return executeMigrationFileSQL(ctx, conn, filename, sql, hooks, mode)
		},
		sql:          sql,
		sourcePath:   filename,
		timeouts:     timeouts,
		txMode:       txMode.Mode,
		txModeSource: txMode.Source,
		txModeErr:    txMode.Err,
		interceptor:  hooks.interceptor,
		ownsTransactions: func(conn *dbschema.DatabaseConnection) (bool, error) {
			return fileOwnsTransactions(conn, filename, sql, hooks.validator)
		},
		refuseInsideTransaction: func(conn *dbschema.DatabaseConnection) error {
			statements := splitSQLStatementsForConnection(conn, sql)
			refusal := preflightTransactionRequirements(
				conn, filename, sql, statements, migrationExecutionTransactional, hooks.refusalRemedy(),
			)
			return hideSensitive(refusal, sensitivesql.Of(sql, databaseConnectionDialect(conn)))
		},
		refuseByHooks: func(conn *dbschema.DatabaseConnection) error {
			return refuseWhatTheHooksRefuse(conn, filename, sql, hooks)
		},
	}, nil
}

// parseAtlasTxtarChecks maps one txtar check file onto Ptah's pre-migration
// check machinery. Each statement is named file#N by position so a failure
// identifies both the embedded file and assertion.
//
// N counts only non-empty statements, so comment-only spans and stray
// separators (`;;`) do not consume a number: the third assertion a reader can
// see is always file#3, even when blank statements sit between them.
func parseAtlasTxtarChecks(filename, checksSQL, dialect string) []Check {
	statements := splitSQLStatementsPreservingCommentsForDialect(checksSQL, dialect)
	checks := make([]Check, 0, len(statements))
	for _, stmt := range statements {
		// Match parseCheckArgs: drop trailing terminators and whitespace so
		// drivers that reject a trailing ';' on a prepared query accept the
		// predicate.
		stmt = strings.TrimRight(strings.TrimSpace(stmt), "; \t")
		if stmt == "" {
			continue
		}
		checks = append(checks, Check{
			Name:   fmt.Sprintf("%s#%d", filename, len(checks)+1),
			Assert: stmt,
			OnFail: OnFailAbort,
		})
	}
	return checks
}

// NoopMigrationFunc is a no-op migration function
func NoopMigrationFunc(_ctx context.Context, _conn *dbschema.DatabaseConnection) error {
	return nil
}

// Migration represents a database migration
type Migration struct {
	Version     int64
	Description string
	Checksum    string
	// sourceRevisionHash is the h1 the SOURCE directory's atlas.sum recorded
	// for the file this migration was converted from, accepted as a valid
	// stored revision checksum so a history the Atlas community binary wrote
	// can be continued (stokaro/ptah#1209).
	//
	// It is deliberately NOT [Migration.Checksum]. That field decides what Ptah
	// WRITES, and an atlas.sum h1 chains over every preceding file, so writing
	// it would make a Ptah history stop verifying whenever an unrelated
	// migration was inserted ahead of it.
	sourceRevisionHash string
	// sourceUpSQL is the up SQL as the file this migration was converted from
	// writes it, where the converted SQL differs; nil otherwise. See
	// [WithAtlasRevisionSources].
	sourceUpSQL                *string
	atlasRevisionVersion       string
	hasAtlasRevisionVersion    bool
	atlasRevisionVersionMapped bool
	atlasRevisionType          AtlasRevisionType
	atlasRepeatable            bool
	// atlasNumberless marks an Atlas file whose version carries no number,
	// such as v1_x.sql or R__view.sql: Version is an order key the provider
	// gave it, which no file name spells.
	atlasNumberless        bool
	atlasOrderKey          string
	atlasSumContributions  []atlasSumContribution
	revisionDescription    string
	hasRevisionDescription bool
	Up                     MigrationFunc
	Down                   MigrationFunc
	// UpSQL and DownSQL are the SQL of a migration written in SQL. A
	// migration written in a native format holds no SQL, and leaves both
	// empty; its bodies are in nativeUp and nativeDown.
	UpSQL   string
	DownSQL string
	// nativeFormat is the native migration format both files of the
	// migration are written in, and empty for SQL.
	nativeFormat        string
	nativeUp            string
	nativeDown          string
	UpTimeouts          migrationfile.Timeouts
	DownTimeouts        migrationfile.Timeouts
	upParsedTimeouts    migrationfile.Timeouts
	downParsedTimeouts  migrationfile.Timeouts
	upTimeoutsFromSQL   bool
	downTimeoutsFromSQL bool
	downUnavailable     bool
	// UpTxMode is the up file's explicit transaction mode. The zero value uses
	// the migrator's global mode. File and none override global file or none;
	// any explicit file mode conflicts with global all.
	UpTxMode migrationfile.FileTxMode
	// DownTxMode is the down-direction counterpart to UpTxMode. Rollback has no
	// global transaction-mode flag, so the zero value behaves like file.
	DownTxMode        migrationfile.FileTxMode
	upParsedTxMode    migrationfile.FileTxMode
	downParsedTxMode  migrationfile.FileTxMode
	upTxModeFromSQL   bool
	downTxModeFromSQL bool
	upTxModeSource    migrationfile.FileTxModeSource
	downTxModeSource  migrationfile.FileTxModeSource
	upTxModeErr       error
	downTxModeErr     error
	upSourcePath      string
	downSourcePath    string
	checkpointComment checkpointComment
	upSQLFunc         sqlMigrationFunc
	downSQLFunc       sqlMigrationFunc
	upInterceptor     StatementInterceptor
	downInterceptor   StatementInterceptor
	// upOwnsTransactions reads the up body for a transaction it opens and
	// closes itself; see [TransactionBoundaryValidator]. It is nil for a
	// migration loaded without such a validator.
	upOwnsTransactions func(conn *dbschema.DatabaseConnection) (bool, error)
	// upRefuseInsideTransaction and downRefuseInsideTransaction refuse the
	// file of their direction when a statement of it cannot run inside the
	// transaction the run opens around the file; see
	// [Migration.refuseInsideTransaction]. Each is nil for a migration built in
	// code, whose body is not checked before it runs either.
	upRefuseInsideTransaction   func(conn *dbschema.DatabaseConnection) error
	downRefuseInsideTransaction func(conn *dbschema.DatabaseConnection) error
	// upRefuseByHooks and downRefuseByHooks refuse the file of their direction
	// for what the hooks installed for it reject in its text; see
	// [Migration.refuseByHooks]. Each is nil for a migration built in code,
	// which no hook reads.
	upRefuseByHooks   func(conn *dbschema.DatabaseConnection) error
	downRefuseByHooks func(conn *dbschema.DatabaseConnection) error
	// ownTransactions marks a migration of a directory written for a runner
	// that opens no transaction around a file; see [WithOwnTransactions].
	ownTransactions bool
	// atlasCheckFiles are raw Atlas txtar checks.sql and checks/*.sql sections
	// of the up file. They are parsed with the live connection dialect before
	// `-- +ptah check` directives in UpSQL, preventing dialect-blind boundary
	// decisions.
	atlasCheckFiles []migrationfile.AtlasTxtarCheckFile
	// downCheckFiles are the sections atlasCheckFiles holds, of a .down.sql
	// file that is an archive of its own. Only the rollback reads them.
	downCheckFiles []migrationfile.AtlasTxtarCheckFile
	// upStrayDown and downStrayDown name the file of that direction where it
	// holds a section that nothing runs; see [StrayDownSectionError].
	upStrayDown, downStrayDown string
	// IsCheckpoint marks a checkpoint migration whose up body is the full
	// cumulative schema at its version. On a fresh database the migrator
	// bootstraps from the newest checkpoint and records all lower versions as
	// applied instead of replaying them; an already-migrated database ignores
	// the checkpoint and applies history normally. Ptah-format directories
	// mark checkpoints with the `.checkpoint.` file-name pair; Atlas-format
	// directories mark them with a first-line `-- atlas:checkpoint` file
	// directive.
	IsCheckpoint bool
}

// body returns what the migration runs in direction: its SQL, or its body in
// the native format it is written in.
func (m *Migration) body(direction MigrationDirection) migrationsplit.Body {
	if m.nativeFormat != "" {
		if direction == MigrationDirectionDown {
			return migrationsplit.Body{Text: m.nativeDown, Format: m.nativeFormat}
		}
		return migrationsplit.Body{Text: m.nativeUp, Format: m.nativeFormat}
	}
	return migrationsplit.SQL(migrationSQLForDirection(m, direction))
}

// MigrationFormat returns the native migration format the migration's files
// are written in, such as "docfix.json", and "" for a migration written in
// SQL or in code.
func (m *Migration) MigrationFormat() string { return m.nativeFormat }

// atlasSumContribution retains the exact source bytes that fed atlas.sum.
// One logical migration can own more than one contribution when it uses
// directional .up.sql/.down.sql files.
type atlasSumContribution struct {
	name          string
	data          []byte
	includeData   bool
	revisionEntry bool
}

// AtlasCheckFiles returns the Atlas txtar check sections of this migration's
// up file, in archive order, as a copy the caller may keep.
//
// The Atlas-shaped apply report needs them: it models Atlas's per-file check
// result and could fill in nothing, because the sections live on the migration
// and the report only ever saw the migration (stokaro/ptah#3118). Checks written
// as `-- +ptah check` directives are reachable already, through the exported
// [ParseChecks] over the up body.
func (m *Migration) AtlasCheckFiles() []migrationfile.AtlasTxtarCheckFile {
	if len(m.atlasCheckFiles) == 0 {
		return nil
	}
	return slices.Clone(m.atlasCheckFiles)
}

// RevisionVersion returns the version token this migration records in revision
// metadata. Native Ptah migrations and ordinary Atlas migrations use their
// numeric version. Atlas repeatable migrations use Atlas's opaque token, such
// as "R" or "2R".
func (m *Migration) RevisionVersion() string {
	if m.hasAtlasRevisionVersion {
		return m.atlasRevisionVersion
	}
	return strconv.FormatInt(m.Version, 10)
}

func (m *Migration) revisionType() AtlasRevisionType {
	if m.atlasRevisionType != AtlasRevisionTypeUnknown {
		return m.atlasRevisionType
	}
	return AtlasRevisionTypeApplied
}

func (m *Migration) manuallySetRevisionType() AtlasRevisionType {
	if m.atlasRevisionType == AtlasRevisionTypeBaseline|AtlasRevisionTypeApplied {
		return m.atlasRevisionType | AtlasRevisionTypeManuallySet
	}
	return AtlasRevisionTypeApplied | AtlasRevisionTypeManuallySet
}

func (m *Migration) isAtlasRepeatable() bool {
	return m.atlasRepeatable
}

// atlasFilenameDescription preserves Atlas's raw filename description in
// revision metadata while allowing Ptah to retain a human-readable description.
func (m *Migration) atlasFilenameDescription() string {
	if m.hasRevisionDescription {
		return m.revisionDescription
	}
	return m.Description
}

func (m *Migration) upExecutionMode() migrationExecutionMode {
	if m.UpTxMode == migrationfile.FileTxModeNone {
		return migrationExecutionNoTransaction
	}
	return migrationExecutionTransactional
}

func (m *Migration) downExecutionMode() migrationExecutionMode {
	if m.DownTxMode == migrationfile.FileTxModeNone {
		return migrationExecutionNoTransaction
	}
	return migrationExecutionTransactional
}

func migrationExecutionModeForFileTxMode(mode migrationfile.FileTxMode) migrationExecutionMode {
	if mode == migrationfile.FileTxModeNone {
		return migrationExecutionNoTransaction
	}
	return migrationExecutionTransactional
}

func (m *Migration) parsedUpTxModeForDialect(dialect string) migrationfile.ParsedFileTxMode {
	if m.upTxModeFromSQL && m.UpTxMode == m.upParsedTxMode {
		return migrationfile.ParseFileTxModeForDialect(m.upSourcePath, m.UpSQL, dialect)
	}
	return migrationfile.ParsedFileTxMode{
		Mode:   m.UpTxMode,
		Source: m.upTxModeSource,
		Err:    m.upTxModeErr,
	}
}

func (m *Migration) parsedDownTxModeForDialect(dialect string) migrationfile.ParsedFileTxMode {
	if m.downTxModeFromSQL && m.DownTxMode == m.downParsedTxMode {
		return migrationfile.ParseFileTxModeForDialect(m.downSourcePath, m.DownSQL, dialect)
	}
	return migrationfile.ParsedFileTxMode{
		Mode:   m.DownTxMode,
		Source: m.downTxModeSource,
		Err:    m.downTxModeErr,
	}
}

// parsedTxModeForDialect is the transaction mode the body of direction names
// for dialect.
func (m *Migration) parsedTxModeForDialect(direction MigrationDirection, dialect string) migrationfile.ParsedFileTxMode {
	if direction == MigrationDirectionDown {
		return m.parsedDownTxModeForDialect(dialect)
	}
	return m.parsedUpTxModeForDialect(dialect)
}

func (m *Migration) upTimeoutsForDialect(dialect string) (migrationfile.Timeouts, error) {
	if m.upTimeoutsFromSQL && m.UpTimeouts == m.upParsedTimeouts {
		return migrationfile.ParseTimeoutsForDialect(m.UpSQL, dialect)
	}
	return m.UpTimeouts, nil
}

func (m *Migration) downTimeoutsForDialect(dialect string) (migrationfile.Timeouts, error) {
	if m.downTimeoutsFromSQL && m.DownTimeouts == m.downParsedTimeouts {
		return migrationfile.ParseTimeoutsForDialect(m.DownSQL, dialect)
	}
	return m.DownTimeouts, nil
}

// UpForReplay executes the up direction against a THROWAWAY dev database,
// ignoring an unreadable transaction-mode directive.
//
// Replay exists to reconstruct a schema so something else can be computed from
// it -- a lint analysis, a diff. So it runs the migration the way a replay of
// applied history does ([Migrator.WithAppliedHistoryReplay]): a migration that
// runs in a transaction runs in one transaction on conn, committed before this
// returns, and a migration that opts out runs statement by statement. A
// statement whose meaning depends on the transaction then means the same
// thing in both: a SET LOCAL is in effect for the rest of the migration and
// gone before the next one. A failed migration is rolled back, so it leaves
// nothing behind for the next caller to read.
//
// A file whose directive names no mode, and that a transaction refuses,
// replays without one, as `--tx-mode none` applies it and as the community
// binary replays every file. A transaction refuses it when the check a run makes before the file's first statement
// finds a statement the engine cannot run in one, such as CREATE INDEX
// CONCURRENTLY beside another statement on PostgreSQL, or when the server
// refuses a statement for running in one, such as an enum value used in the
// transaction that added it. After the server's refusal the transaction rolls
// back, and the file runs once more without one on conn, after the sequence
// values and the session state the rollback left are put back, as the replay
// of applied history puts them back. A file a run without a transaction
// refuses too keeps its transaction and its refusal.
//
// [ReplayUpRun] replays a directory as a run of `migrations up` in a given
// transaction mode applies it instead.
//
// A directive we cannot read is not a reason to refuse the whole operation,
// and it runs as the default, in a transaction. The apply path keeps refusing,
// and that matches: measured on the pinned community binary, `migrate apply`
// over a directory carrying `-- atlas:txmode unknown` exits 1 with the same
// complaint, while `migrate lint` over the same directory exits 0 and analyzes
// it.
//
// A migration with no SQL function falls back to [Migration.Up], in the
// transaction its [Migration.UpTxMode] selects, and still refuses. That path
// is for programmatic migrations, which carry no file directive to be
// unreadable in the first place.
//
// The inputs a statement reads, such as a secret's value named by an
// environment variable, are approved before the first statement runs, as a
// migrate up approves them; each value is read when its statement is
// dispatched. Without the approval a provider refuses every such statement,
// because the references it discovers at dispatch differ from the none the
// statement was approved with.
func (m *Migration) UpForReplay(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	if m.upSQLFunc == nil {
		return m.replayInExecutionMode(ctx, conn, m.upExecutionMode(), m.Up)
	}
	if conn != nil {
		approved, _, err := prepareInputs(ctx, conn, []*Migration{m}, MigrationDirectionUp)
		if err != nil {
			return err
		}
		ctx = approved
	}
	txMode := m.parsedUpTxModeForDialect(databaseConnectionDialect(conn))
	mode := migrationExecutionModeForFileTxMode(txMode.Mode)
	if m.upOwnsTransactions != nil {
		owns, err := m.upOwnsTransactions(conn)
		if err != nil {
			return err
		}
		if owns {
			return m.replayOwnTransactions(ctx, conn, txMode)
		}
	}
	// The same file a migrate apply of its directory runs without a
	// transaction; see [WithOwnTransactions].
	if mode == migrationExecutionTransactional && m.runsAloneOutsideATransaction(conn, MigrationDirectionUp) {
		mode = migrationExecutionNoTransaction
	}
	if mode == migrationExecutionTransactional && m.replaysOutsideATransaction(conn) {
		if !m.transactionRefusesUp(conn) {
			return m.replayRefusedOutsideATransaction(ctx, conn)
		}
		mode = migrationExecutionNoTransaction
	}
	return m.replayUpInExecutionMode(ctx, conn, mode)
}

// replayUpInExecutionMode runs the up body on conn in mode; see
// [Migration.replayInExecutionMode].
func (m *Migration) replayUpInExecutionMode(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrationExecutionMode) error {
	return m.replayInExecutionMode(ctx, conn, mode, func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
		return m.upSQLFunc(ctx, conn, mode)
	})
}

// replayRefusedOutsideATransaction runs the up body on conn in a transaction,
// and when the server refuses a statement of it for running in one, runs it
// again without one, after it puts back what the rollback left; see
// [Migration.UpForReplay].
func (m *Migration) replayRefusedOutsideATransaction(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	restore, err := captureRollbackResidue(ctx, conn)
	if err != nil {
		return err
	}
	err = m.replayUpInExecutionMode(ctx, conn, migrationExecutionTransactional)
	if err == nil || !refusedForATransaction(conn, err) {
		return err
	}
	if restoreErr := restore(ctx); restoreErr != nil {
		return errors.Join(err, fmt.Errorf(
			"put back what the refused run of migration %d left before running it again: %w", m.versionText(), restoreErr))
	}
	return m.replayUpInExecutionMode(ctx, conn, migrationExecutionNoTransaction)
}

// replayOwnTransactions replays a body that opens and closes its own
// transaction. It runs on conn as it is, outside any transaction of the
// replay's: a BEGIN inside one is a warning, and the COMMIT after it would end
// the replay's transaction instead of the body's. A body of a directory that
// runs such bodies the way golang-migrate does ([WithOwnTransactions]) runs in
// the transactions a migrate apply of it runs it in: those of the body sent as
// one query, unless the body asks for no transaction ([ownTransactionSession]).
//
// A body that fails is rolled back on the same session before the error is
// returned, because the session is the one the replay then cleans the dev
// database on, and a transaction left aborted refuses every statement of the
// cleanup. A body that asks for an enclosing transaction by name is refused:
// it cannot have both.
func (m *Migration) replayOwnTransactions(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	txMode migrationfile.ParsedFileTxMode,
) error {
	if txMode.Err != nil {
		return txMode.Err
	}
	if txMode.Source != 0 && txMode.Mode == migrationfile.FileTxModeFile {
		return fmt.Errorf("migration %d asks for a transaction around the file and opens its own", m.versionText())
	}
	blocks, statements, err := m.bodyOwnTransactions(conn, MigrationDirectionUp)
	if err != nil {
		return err
	}
	own := ownTransactionRun{blocks: blocks, statements: statements, transactions: blocks}
	if txMode.Mode != migrationfile.FileTxModeNone {
		own.transactions = blocks.AsOneQuery(len(statements))
		own.oneQuery = true
	}
	return m.replayOwnTransactionRun(ctx, conn, own)
}

// replayOwnTransactionRun runs the up body on conn as own says, outside any
// transaction of the replay's, committing in the transactions own names; see
// [Migration.replayOwnTransactions].
func (m *Migration) replayOwnTransactionRun(ctx context.Context, conn *dbschema.DatabaseConnection, own ownTransactionRun) error {
	var session *ownTransactionSession
	if !own.blocks.Empty() {
		session = &ownTransactionSession{conn: conn, transactions: own.transactions, oneQuery: own.oneQuery}
		ctx = session.withSessionHooks(ctx)
	}
	err := m.upSQLFunc(ctx, conn, migrationExecutionNoTransaction)
	if err == nil {
		err = session.finish(ctx)
	}
	if err == nil {
		return nil
	}
	rollbackCtx, release := context.WithTimeout(context.WithoutCancel(ctx), ownTransactionRollbackTimeout)
	defer release()
	if rollbackErr := executeSQLOn(rollbackCtx, conn, "ROLLBACK"); rollbackErr != nil {
		return errors.Join(err, fmt.Errorf("failed to roll back migration %d: %w", m.versionText(), rollbackErr))
	}
	return err
}

// ownTransactionRollbackTimeout bounds the ROLLBACK that ends a failed body's
// transaction. It runs on a context the failure did not cancel, so a cancelled
// replay still leaves the session usable for the cleanup.
const ownTransactionRollbackTimeout = 10 * time.Second

// fileOwnsTransactions reports whether validator reads sql as a file that opens
// and closes its own transaction.
func fileOwnsTransactions(
	conn *dbschema.DatabaseConnection,
	filename, sql string,
	validator StatementValidator,
) (bool, error) {
	reader, ok := validator.(TransactionBoundaryValidator)
	if !ok {
		return false, nil
	}
	statements := splitSQLStatementsForConnection(conn, sql)
	boundaries, err := fileTransactionBoundaries(filename, statements, reader)
	if err != nil {
		return false, err
	}
	return len(boundaries) > 0, nil
}

// replayInExecutionMode runs up on conn inside one transaction when mode is
// transactional, as the executor does, and straight on conn otherwise. The
// transaction is opened the way the executor opens it, so a target that takes
// no DDL inside a transaction and a SQLite table rebuild get the same answer
// here as there.
func (m *Migration) replayInExecutionMode(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mode migrationExecutionMode,
	up MigrationFunc,
) error {
	if mode != migrationExecutionTransactional {
		return up(ctx, conn)
	}
	tx, err := sqliterebuild.BeginTransactionForSQL(ctx, conn, m.UpSQL)
	if err != nil {
		return fmt.Errorf("failed to begin transaction for migration %d: %w", m.versionText(), err)
	}
	if err := up(ctx, conn.WithExecutor(tx)); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return errors.Join(err, fmt.Errorf("failed to roll back migration %d: %w", m.versionText(), rollbackErr))
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit migration %d: %w", m.versionText(), err)
	}
	return nil
}

// executeUp runs the up body as one run of statements: a statement whose
// outcome a later statement of the file settles is judged after the last one,
// before the caller records the revision (see internal/deferral).
func (m *Migration) executeUp(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrationExecutionMode) error {
	if m.upTxModeErr != nil {
		return m.upTxModeErr
	}
	return deferral.Within(ctx, func(ctx context.Context) error {
		if m.upSQLFunc != nil {
			return onlineAlterRefusal(m.versionText(), m.upSQLFunc(ctx, conn, mode))
		}
		return onlineAlterRefusal(m.versionText(), m.Up(ctx, conn))
	})
}

// executeDown runs the down body as one run of statements, as [Migration.executeUp]
// runs the up body.
func (m *Migration) executeDown(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrationExecutionMode) error {
	if m.downTxModeErr != nil {
		return m.downTxModeErr
	}
	return deferral.Within(ctx, func(ctx context.Context) error {
		if m.downSQLFunc != nil {
			return onlineAlterRefusal(m.versionText(), m.downSQLFunc(ctx, conn, mode))
		}
		return onlineAlterRefusal(m.versionText(), m.Down(ctx, conn))
	})
}

// refuseInsideTransaction is the check that refuses the file of direction
// when a statement of it cannot run inside a transaction, or nil when the
// migration carries none.
func (m *Migration) refuseInsideTransaction(direction MigrationDirection) func(conn *dbschema.DatabaseConnection) error {
	if direction == MigrationDirectionDown {
		return m.downRefuseInsideTransaction
	}
	return m.upRefuseInsideTransaction
}

// refuseByHooks is the check that refuses the file of direction for what the
// hooks installed for it reject in its text, or nil when the migration
// carries none.
func (m *Migration) refuseByHooks(direction MigrationDirection) func(conn *dbschema.DatabaseConnection) error {
	if direction == MigrationDirectionDown {
		return m.downRefuseByHooks
	}
	return m.upRefuseByHooks
}

// CreateMigrationFromSQL creates a programmatic migration from up and down SQL
// strings. Transaction-mode directives in the SQL are honored exactly as they
// are in a file: a `-- +ptah no_transaction` or `-- atlas:txmode` header is
// reflected in the returned [Migration.UpTxMode] and [Migration.DownTxMode],
// and a malformed directive is not reported here — it surfaces as an error
// when the migration runs. Multi-statement bodies are split with the executing
// connection's dialect rules and executed one statement at a time.
func CreateMigrationFromSQL(version int64, description, upSQL, downSQL string) *Migration {
	upTxMode := migrationfile.ParseFileTxMode(description, upSQL)
	downTxMode := migrationfile.ParseFileTxMode(description, downSQL)

	migration := &Migration{
		Version:           version,
		Description:       description,
		UpSQL:             upSQL,
		DownSQL:           downSQL,
		UpTxMode:          upTxMode.Mode,
		DownTxMode:        downTxMode.Mode,
		upParsedTxMode:    upTxMode.Mode,
		downParsedTxMode:  downTxMode.Mode,
		upTxModeFromSQL:   true,
		downTxModeFromSQL: true,
		upTxModeSource:    upTxMode.Source,
		downTxModeSource:  downTxMode.Source,
		upTxModeErr:       upTxMode.Err,
		downTxModeErr:     downTxMode.Err,
		upSourcePath:      description,
		downSourcePath:    description,
	}

	migration.upSQLFunc = func(ctx context.Context, conn *dbschema.DatabaseConnection, _ migrationExecutionMode) error {
		return executeSQLStatements(ctx, conn, upSQL)
	}
	migration.downSQLFunc = func(ctx context.Context, conn *dbschema.DatabaseConnection, _ migrationExecutionMode) error {
		return executeSQLStatements(ctx, conn, downSQL)
	}

	migration.Up = func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
		txMode := migration.parsedUpTxModeForDialect(databaseConnectionDialect(conn))
		if txMode.Err != nil {
			return fmt.Errorf("invalid up migration directives: %w", txMode.Err)
		}
		return migration.upSQLFunc(ctx, conn, migrationExecutionModeForFileTxMode(txMode.Mode))
	}
	migration.Down = func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
		txMode := migration.parsedDownTxModeForDialect(databaseConnectionDialect(conn))
		if txMode.Err != nil {
			return fmt.Errorf("invalid down migration directives: %w", txMode.Err)
		}
		return migration.downSQLFunc(ctx, conn, migrationExecutionModeForFileTxMode(txMode.Mode))
	}
	return migration
}

// refuseSQL returns why conn must not start sql, before its first statement. A
// run asks the same of every pending migration before it starts
// ([Migrator.refuseUnsplittableMigrations]); a replay on a dev database has
// only this check.
func refuseSQL(conn *dbschema.DatabaseConnection, sql string) error {
	grammar, body := grammarFor(conn), migrationsplit.SQL(sql)
	if err := grammar.refuse(body); err != nil {
		return err
	}
	return grammar.refuseAmbiguousRoutine(body)
}

// executeSQLStatements splits SQL into individual statements and executes them
func executeSQLStatements(ctx context.Context, conn *dbschema.DatabaseConnection, sql string) error {
	return hidingSensitive(ctx, databaseConnectionDialect(conn), sql, func(ctx context.Context, _ sensitivesql.Marks) error {
		return executeEachSQLStatement(ctx, conn, sql)
	})
}

func executeEachSQLStatement(ctx context.Context, conn *dbschema.DatabaseConnection, sql string) error {
	if err := refuseSQL(conn, sql); err != nil {
		return err
	}
	statements := splitSQLStatementsForConnection(conn, sql)

	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue // Skip empty statements and comments
		}

		event := StatementEvent{
			Statement: stmt,
			Index:     i + 1,
			Total:     len(statements),
		}
		if migrationStatementAlreadyApplied(ctx, event.Index) {
			continue
		}
		if err := migrationLockLost(ctx); err != nil {
			return err
		}
		committed, err := commitStatement(ctx, event)
		if err != nil {
			return sentStatementError(fmt.Errorf("failed to execute SQL statement: %w", err), stmt, i+1, len(statements))
		}
		if committed {
			if err := observeExecutedStatement(ctx, event); err != nil {
				return err
			}
			continue
		}
		if err := recordStatementProgressBefore(ctx, event); err != nil {
			return err
		}
		if err := executeSQLOn(ctx, conn, stmt); err != nil {
			return sentStatementError(
				fmt.Errorf("failed to execute SQL statement: %w", markedStatementFailure(ctx, conn, stmt, explainFailedIndexBuild(ctx, conn, stmt, err))),
				stmt,
				i+1,
				len(statements),
			)
		}
		if err := recordAndObserveExecutedStatement(ctx, event); err != nil {
			return err
		}
	}

	return nil
}

// observedFileDirectives reads the migration's `-- +ptah` directives for the
// hooks that consume them, in the region where directives are significant.
//
// Nothing reads them when no hook is installed, so the parse is skipped
// entirely rather than computed and thrown away.
func observedFileDirectives(
	conn *dbschema.DatabaseConnection,
	sql string,
	hooks statementExecutionHooks,
) (map[string]string, error) {
	if hooks.interceptor == nil && hooks.observer == nil {
		return nil, nil
	}
	return migrationfile.ParseDirectivesForDialect(sql, databaseConnectionDialect(conn)), nil
}

func executeMigrationFileSQL(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	filename,
	sql string,
	hooks statementExecutionHooks,
	mode migrationExecutionMode,
) error {
	return hidingSensitive(ctx, databaseConnectionDialect(conn), sql, func(ctx context.Context, marks sensitivesql.Marks) error {
		return executeMigrationFileStatements(ctx, conn, filename, sql, marks, hooks, mode)
	})
}

func executeMigrationFileStatements(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	filename,
	sql string,
	marks sensitivesql.Marks,
	hooks statementExecutionHooks,
	mode migrationExecutionMode,
) error {
	// Directives live in comments, so they must be read from the raw file
	// before comment stripping, and validated before any statement runs so an
	// invalid directive leaves nothing half-applied.
	fileDirectives, err := observedFileDirectives(conn, sql, hooks)
	if err != nil {
		return err
	}
	interceptorDirectives := maps.Clone(fileDirectives)
	if err := validateInterceptorDirectives(filename, interceptorDirectives, hooks.interceptor); err != nil {
		return err
	}

	if err := refuseSQL(conn, sql); err != nil {
		return fmt.Errorf("%s: %w", filename, err)
	}
	statements := splitSQLStatementsForConnection(conn, sql)
	if err := validateMigrationStatements(filename, statements, hooks.validator); err != nil {
		return err
	}
	if err := preflightTransactionRequirements(conn, filename, sql, statements, mode, hooks.refusalRemedy()); err != nil {
		return err
	}
	ctx = withStatementRewriter(ctx, hooks.validator)
	for i, stmt := range statements {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}

		event := StatementEvent{
			SourcePath: filename,
			Statement:  stmt,
			Index:      i + 1,
			Total:      len(statements),
			Directives: maps.Clone(fileDirectives),
		}
		if migrationStatementAlreadyApplied(ctx, event.Index) {
			continue
		}
		if err := stmttrace.Run(ctx, tracedStatement(event, marks), func() error {
			return runMigrationFileStatement(ctx, conn, event, hooks, interceptorDirectives)
		}); err != nil {
			return err
		}
	}
	return nil
}

// validateInterceptorDirectives refuses a file whose directives interceptor
// does not accept. A file loaded without an interceptor is not refused.
func validateInterceptorDirectives(filename string, directives map[string]string, interceptor StatementInterceptor) error {
	if interceptor == nil {
		return nil
	}
	if err := interceptor.ValidateDirectives(directives); err != nil {
		return fmt.Errorf("invalid migration directives in %s: %w", filename, err)
	}
	return nil
}

// refuseWhatTheHooksRefuse refuses a file for what the hooks installed for it
// reject in its text, in the order [executeMigrationFileSQL] asks them before
// the file's first statement: a directive the interceptor does not accept, and
// a statement the validator refuses. Neither question executes anything or
// depends on the mode the file runs in, so a run asks it of every file before
// the first of them runs.
func refuseWhatTheHooksRefuse(
	conn *dbschema.DatabaseConnection,
	filename, sql string,
	hooks statementExecutionHooks,
) error {
	directives, err := observedFileDirectives(conn, sql, hooks)
	if err != nil {
		return err
	}
	if err := validateInterceptorDirectives(filename, directives, hooks.interceptor); err != nil {
		return err
	}
	if hooks.validator == nil {
		return nil
	}
	refusal := validateMigrationStatements(filename, splitSQLStatementsForConnection(conn, sql), hooks.validator)
	return hideSensitive(refusal, sensitivesql.Of(sql, databaseConnectionDialect(conn)))
}

// runMigrationFileStatement runs one statement of a migration file, records
// that it ran and reports it to the observer.
func runMigrationFileStatement(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	event StatementEvent,
	hooks statementExecutionHooks,
	interceptorDirectives map[string]string,
) error {
	if err := migrationLockLost(ctx); err != nil {
		return err
	}
	// The committer is installed only on a target with query units, and it
	// claims every unit that changes data only there. An interceptor is
	// offered the units that run outside a transaction alone: a data unit
	// commits in one transaction with its checkpoint, which an executor that
	// runs the statement itself could not join (see StatementInterceptor).
	committed, err := commitStatement(ctx, event)
	if err != nil {
		return migrationFileStatementError(err, event)
	}
	if committed {
		if err := observeExecutedStatement(ctx, event); err != nil {
			return err
		}
		return observeMigrationFileStatement(ctx, hooks.observer, event)
	}
	if err := recordStatementProgressBefore(ctx, event); err != nil {
		return err
	}

	handled := false
	if hooks.interceptor != nil {
		handled, err = hooks.interceptor.ExecuteStatement(ctx, conn, event.Statement, interceptorDirectives)
		if err != nil {
			return migrationFileStatementError(markedStatementFailure(ctx, conn, event.Statement, err), event)
		}
	}
	if !handled {
		if err := executeSQLOn(ctx, conn, event.Statement); err != nil {
			return migrationFileStatementError(markedStatementFailure(ctx, conn, event.Statement, explainFailedIndexBuild(ctx, conn, event.Statement, err)), event)
		}
	}
	if err := recordAndObserveExecutedStatement(ctx, event); err != nil {
		return err
	}
	return observeMigrationFileStatement(ctx, hooks.observer, event)
}

// migrationFileStatementError reports that event's statement failed.
func migrationFileStatementError(err error, event StatementEvent) error {
	failure := sentStatementError(fmt.Errorf("failed to execute migration SQL: %w", err), event.Statement, event.Index, event.Total)
	failure.SourcePath = event.SourcePath
	return failure
}

// observeMigrationFileStatement reports a statement that ran to observer, when
// there is one, after the record counts it.
func observeMigrationFileStatement(ctx context.Context, observer StatementObserver, event StatementEvent) error {
	if observer == nil {
		return nil
	}
	if err := settleStatementProgress(ctx); err != nil {
		return err
	}
	if err := observer.ObserveStatement(ctx, event); err != nil {
		return &StatementObservationError{
			Err:   err,
			Event: event,
		}
	}
	return nil
}

func validateMigrationStatements(
	filename string,
	statements []string,
	validator StatementValidator,
) error {
	if validator == nil {
		return nil
	}
	accepted, err := fileTransactionBoundaries(filename, statements, validator)
	if err != nil {
		return err
	}
	if reader, ok := validator.(RoleStatementValidator); ok {
		accepted = slices.Concat(accepted, reader.RoleStatements(statements))
	}
	for i, statement := range statements {
		statement = strings.TrimSpace(statement)
		if statement == "" || slices.Contains(accepted, i) {
			continue
		}
		if err := validator.ValidateStatement(statement); err != nil {
			return &MigrationExecutionError{
				Err:            fmt.Errorf("failed to validate migration SQL in %s: %w", filename, err),
				Statement:      statement,
				StatementIndex: i + 1,
				Total:          len(statements),
			}
		}
	}
	return nil
}

// fileTransactionBoundaries asks validator which statements of a file are its
// own transaction boundaries, when validator can say. A file it refuses is
// reported against the statement it names.
func fileTransactionBoundaries(filename string, statements []string, validator StatementValidator) ([]int, error) {
	reader, ok := validator.(TransactionBoundaryValidator)
	if !ok {
		return nil, nil
	}
	boundaries, err := reader.TransactionBoundaries(statements)
	if err == nil {
		return boundaries, nil
	}
	failure := &MigrationExecutionError{
		Err:            fmt.Errorf("failed to validate migration SQL in %s: %w", filename, err),
		StatementIndex: 1,
		Total:          len(statements),
	}
	var structure interface{ StatementIndex() int }
	if errors.As(err, &structure) && structure.StatementIndex() < len(statements) {
		failure.Statement = strings.TrimSpace(statements[structure.StatementIndex()])
		failure.StatementIndex = structure.StatementIndex() + 1
	}
	return nil, failure
}

// MigrationExecutionError reports the statement that failed while applying a
// SQL migration.
type MigrationExecutionError struct {
	Err error
	// Statement is the statement that failed, as the migrator sent it. The
	// values of one the migration marks with `-- atlas:sensitive` are left out
	// of it, as they are out of the message of Err.
	Statement      string
	StatementIndex int
	Total          int
	// SourcePath is the migration file the statement came from, as the
	// migrator names it, for a statement of a migration read from a file that
	// the migrator sent: relative to the migration directory, with "#" and
	// the section name after it for a section of an Atlas txtar file. It is
	// empty otherwise.
	SourcePath string
	// sent reports that the statement reached the database, or the executor
	// that runs it there, and failed. A refusal raised before any statement ran
	// names a statement too, and leaves it false.
	sent bool
	// written is Statement before values were left out of it, and empty when
	// none were.
	written string
	// unit reports that Statement is the source of a unit of a native
	// migration format, which Error names as a unit rather than as SQL.
	unit bool
}

// sentStatementError reports that a statement the migrator sent failed.
func sentStatementError(err error, statement string, index, total int) *MigrationExecutionError {
	return &MigrationExecutionError{
		Err:            err,
		Statement:      statement,
		StatementIndex: index,
		Total:          total,
		sent:           true,
	}
}

// Error renders the wrapped failure with the statement that caused it.
//
// The statement line is omitted when the wrapped error already carries it. Every
// dialect writer appends its own `SQL: <statement>` line, so adding one here
// unconditionally printed the same statement twice for one failure -- in the
// CLI message, and in the recorded revision `error` column, which is where
// stokaro/ptah#1196 found it.
//
// The comparison is against this error's own Statement rather than a search for
// any SQL line, so a wrapped error mentioning a DIFFERENT statement still gets
// this one appended.
func (e *MigrationExecutionError) Error() string {
	label := "SQL"
	if e.unit {
		label = "Unit"
	}
	message := fmt.Sprintf("%v", e.Err)
	if strings.Contains(message, "\n"+label+": "+e.Statement) {
		return message
	}
	return fmt.Sprintf("%s\n%s: %s", message, label, e.Statement)
}

func (e *MigrationExecutionError) Unwrap() error {
	return e.Err
}

// Sent reports whether the statement reached the database, or the executor
// that runs it there, and failed. A refusal raised before any statement ran,
// such as a statement validator's or the transaction preflight's, names a
// statement too and reports false, so Err is then a refusal the database never
// saw rather than an answer it gave.
func (e *MigrationExecutionError) Sent() bool {
	return e.sent
}

// StatementObservationError reports a post-execution observer failure. The
// statement in Event was applied before the observer returned Err.
type StatementObservationError struct {
	Err   error
	Event StatementEvent
}

func (e *StatementObservationError) Error() string {
	return fmt.Sprintf(
		"failed to observe migration SQL: %v\nSource: %s\nSQL: %s",
		e.Err,
		e.Event.SourcePath,
		e.Event.Statement,
	)
}

func (e *StatementObservationError) Unwrap() error {
	return e.Err
}

// executeSQLOn uses the selected execution handle. Native providers expose
// receipts rather than database/sql results; transaction and dry-run executors
// must remain selected for both SQL-backed and native connections.
//
// A statement that converts a column a value-loss check of the running
// migration names runs under the table lock the guard ctx carries, after the
// check is evaluated again; see [valueLossGuard.run].
func executeSQLOn(ctx context.Context, conn *dbschema.DatabaseConnection, sql string, args ...any) error {
	sql = rewrittenStatement(ctx, sql)
	if guard := valueLossGuardFrom(ctx); guard != nil {
		if checks := guard.converting(sql); len(checks) > 0 {
			return guard.run(ctx, conn, checks, func(exec catalog.SchemaExecutor) error {
				return exec.ExecuteSQL(ctx, sql, args...)
			})
		}
	}
	return conn.Writer().ExecuteSQL(ctx, sql, args...)
}

func databaseConnectionDialect(conn *dbschema.DatabaseConnection) string {
	if conn == nil {
		return ""
	}
	return conn.Info().Dialect
}
