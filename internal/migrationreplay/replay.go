// Package migrationreplay replays migration directories on disposable dev
// databases for Atlas-compatible validation and lint workflows.
package migrationreplay

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/dbanswer"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/serverwide"
	"ptah.run/internal/sourcestatement"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Options configures a migration replay run.
type Options struct {
	Dir       string
	DirFormat migrationfile.DirFormat
	DevURL    string
	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own, as [devdocker.DisposableServerDeclared]
	// resolved it. The replay then runs the statements whose effect reaches
	// past the dev database; see [devclean.DevReplayRealm].
	DevServerDisposable bool
	// FS supplies an immutable migration snapshot. When nil, Replay opens Dir.
	FS                fs.FS
	AtlasTemplateData any
	// RevisionVersions maps numeric execution-order keys in FS to exact Atlas
	// revision identities used in replay diagnostics. Compatibility adapters
	// set it for converted directories; native callers leave it nil.
	RevisionVersions map[int64]string
	// ObserveVersion, when set, runs before each migration is replayed, with the
	// connection bound to the schema state that migration starts from. It is how
	// a caller reads the before-state of one migration without replaying the
	// directory once per migration. An error from it aborts the replay.
	ObserveVersion func(ctx context.Context, migration *migrator.Migration, conn *dbschema.DatabaseConnection) error
	// BeforeStatement, when set, runs before each statement of each migration,
	// with the connection bound to the state that statement starts from, inside
	// the transaction the statement runs in. An error from it aborts the
	// replay.
	BeforeStatement func(ctx context.Context, conn *dbschema.DatabaseConnection, statement string) error
	// ObserveReplayed, when set, runs once after every migration has been
	// replayed and before the dev database realm is cleaned. It is the
	// after-state counterpart of ObserveVersion. An error from it aborts the
	// replay.
	ObserveReplayed func(conn *dbschema.DatabaseConnection) error
	// ObserveServer, when set, runs once with what the dev database reported
	// about itself, before any migration is replayed.
	//
	// It is separate from the two observers above because it answers a
	// different question and answers it in a case they cannot: a directory
	// with nothing to replay still reached a server, and a caller that plans
	// against that server's version needs the answer whether or not any
	// migration ran.
	//
	// An error from it aborts the replay, before the realm is cleaned and
	// before a single migration runs. The server is a fact, but what a caller
	// concludes from it can be a refusal -- a version the operator declared
	// that the connected product does not own -- and replaying first would
	// destroy and rebuild a database to report an input that was already wrong.
	ObserveServer func(info catalog.ServerInfo) error
	// OwnTransactions replays the directory as one written for a runner that
	// opens no transaction around a file, the way a migrate apply of it runs
	// each file; see [migrator.WithOwnTransactions]. A compatibility adapter
	// sets it for a golang-migrate directory, which reaches the replay
	// converted to Atlas's layout.
	OwnTransactions bool
	// TxMode, when set, is the transaction mode of the `migrations up` run the
	// replay answers for, rather than applied history; see
	// [migrator.ReplayUpRun]. A validation of the directory sets it, and a
	// replay that reconstructs the directory's schema leaves it empty. Such a
	// replay observes no version, so it cannot be set beside ObserveVersion.
	TxMode migrator.MigrationTxMode
}

// Replay connects to the configured dev database and replays the migration
// directory against it.
func Replay(ctx context.Context, opts Options) error {
	devURL := strings.TrimSpace(opts.DevURL)
	if devURL == "" {
		return nil
	}
	if opts.TxMode != "" && opts.ObserveVersion != nil {
		return errors.New("replay migrations: a replay that answers for a run of migrations up observes no version")
	}
	// A docker:// value is provisioned into a real database here rather than
	// refused. The release runs on every exit path below, including the panic
	// path, which is why it is deferred immediately and not at the end.
	//
	// The operator's spelling is what decides, not the trimmed copy above:
	// see [devdocker.Parse] for why a leading space is a different value and
	// not the same one with whitespace on it.
	resolved, releaseDev, err := devdocker.Resolve(ctx, opts.DevURL, devdocker.Options{
		DeclaredDisposable: opts.DevServerDisposable,
	})
	if err != nil {
		return err
	}
	defer releaseDev()
	devURL = strings.TrimSpace(resolved)

	sourceFS := opts.FS
	if sourceFS == nil {
		sourceFS = os.DirFS(opts.Dir)
	}
	snapshot, err := migrationsnapshot.Capture(sourceFS)
	if err != nil {
		return fmt.Errorf("capture migration directory: %w", err)
	}
	conn, err := dbschema.ConnectToServer(ctx, devURL)
	if err != nil {
		return fmt.Errorf("error connecting to dev database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)
	if opts.ObserveServer != nil {
		if err := opts.ObserveServer(conn.Info()); err != nil {
			return err
		}
	}

	return replayOnConnection(
		ctx,
		conn,
		snapshot,
		opts.DirFormat,
		opts.AtlasTemplateData,
		opts.RevisionVersions,
		replayHooks{
			observeVersion:  opts.ObserveVersion,
			beforeStatement: opts.BeforeStatement,
			consume:         observerConsumer(opts.ObserveReplayed),
			ownTransactions: opts.OwnTransactions,
			txMode:          opts.TxMode,
		},
	)
}

// ReplayOnConnection replays the migration directory on an already-open dev
// database connection.
func ReplayOnConnection(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dir string,
	dirFormat migrationfile.DirFormat,
) error {
	snapshot, err := migrationsnapshot.Capture(os.DirFS(dir))
	if err != nil {
		return fmt.Errorf("capture migration directory: %w", err)
	}
	return ReplaySnapshotOnConnection(ctx, conn, snapshot, dirFormat)
}

// WithReplayedDirectory replays one migration directory, invokes consume while
// the replayed database is bound to the same physical session, and cleans the
// database realm before returning.
func WithReplayedDirectory(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	dir string,
	dirFormat migrationfile.DirFormat,
	consume Consumer,
) error {
	snapshot, err := migrationsnapshot.Capture(os.DirFS(dir))
	if err != nil {
		return fmt.Errorf("capture migration directory: %w", err)
	}
	return WithReplayedSnapshot(ctx, conn, snapshot, dirFormat, consume)
}

// ReplaySnapshotOnConnection replays one immutable migration filesystem on an
// already-open dev database connection.
func ReplaySnapshotOnConnection(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	snapshot fs.FS,
	dirFormat migrationfile.DirFormat,
) error {
	snapshot, err := migrationsnapshot.Capture(snapshot)
	if err != nil {
		return fmt.Errorf("capture migration snapshot: %w", err)
	}
	return replayOnConnection(ctx, conn, snapshot, dirFormat, nil, nil, replayHooks{})
}

// Consumer reads a dev database a replay left, on the replay's session.
//
// baseline is what the replay claimed the dev database with: the environment
// the database held before the replay, which every reset keeps. A consumer
// that compares the replayed state with another side leaves that environment
// out of the comparison with [devclean.Baseline.WithoutEnvironment], so a
// migration planned from the comparison does not remove it. A consumer reads the
// database under [devclean.Baseline.ReadContext], so the read describes none of
// the objects the dev server holds beside the ones the history writes.
type Consumer func(conn *dbschema.DatabaseConnection, baseline devclean.Baseline) error

// SnapshotOption adjusts how [WithReplayedSnapshot] and
// [WithReplayedSnapshotLocked] load the snapshot they replay.
type SnapshotOption func(*replayHooks)

// AtlasEnv supplies the selected project environment to SQL templates.
func AtlasEnv(env string) SnapshotOption {
	return func(hooks *replayHooks) { hooks.atlasEnv = env }
}

// OwnTransactions loads the snapshot as a directory written for a runner that
// opens no transaction around a file; see [Options.OwnTransactions].
func OwnTransactions() SnapshotOption {
	return func(hooks *replayHooks) {
		hooks.ownTransactions = true
	}
}

// LockTimeout bounds waiting for the dev database lock. Zero waits until the
// context ends. A negative duration requests an immediate answer.
func LockTimeout(timeout time.Duration) SnapshotOption {
	return func(hooks *replayHooks) {
		hooks.lockTimeout = timeout
	}
}

// WithReplayedSnapshot replays one immutable migration filesystem, invokes
// consume while the replayed database is bound to the same physical session,
// and cleans the database realm before returning.
func WithReplayedSnapshot(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	snapshot fs.FS,
	dirFormat migrationfile.DirFormat,
	consume Consumer,
	options ...SnapshotOption,
) error {
	if consume == nil {
		return fmt.Errorf("consume replayed database callback is nil")
	}
	snapshot, err := migrationsnapshot.Capture(snapshot)
	if err != nil {
		return fmt.Errorf("capture migration snapshot: %w", err)
	}
	hooks := snapshotHooks(consume, options)
	return replayOnConnection(ctx, conn, snapshot, dirFormat, migrationfile.AtlasTemplateData{Env: hooks.atlasEnv}, nil, hooks)
}

// WithReplayedSnapshotLocked performs the same replay as
// [WithReplayedSnapshot] while relying on the caller to hold the dev database
// realm lock across a larger operation.
func WithReplayedSnapshotLocked(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	snapshot fs.FS,
	dirFormat migrationfile.DirFormat,
	consume Consumer,
	options ...SnapshotOption,
) error {
	if consume == nil {
		return fmt.Errorf("consume replayed database callback is nil")
	}
	snapshot, err := migrationsnapshot.Capture(snapshot)
	if err != nil {
		return fmt.Errorf("capture migration snapshot: %w", err)
	}
	hooks := snapshotHooks(consume, options)
	return replayOnLockedConnection(ctx, conn, snapshot, dirFormat, migrationfile.AtlasTemplateData{Env: hooks.atlasEnv}, nil, hooks)
}

// snapshotHooks are the hooks of a snapshot replay that consumes the replayed
// database with consume, adjusted by options.
func snapshotHooks(consume Consumer, options []SnapshotOption) replayHooks {
	hooks := replayHooks{consume: consume}
	for _, option := range options {
		option(&hooks)
	}
	return hooks
}

// sessionOptions says what the run does with the dev database after the
// migrations: a run with no observer reads nothing back, which is
// [devclean.ResultUnread]; ObserveServer reads the server's version, not
// the schema, so it does not count.
func (h replayHooks) sessionOptions() []devclean.SessionOption {
	if h.observeVersion == nil && h.consume == nil {
		return []devclean.SessionOption{devclean.ResultUnread}
	}
	return nil
}

// replayHooks are the optional callbacks a replay runs alongside the
// migrations, and how it loads them. The zero value replays and observes
// nothing.
// ThroughVersion stops after the named revision. The migration directory
// has already passed checksum verification in full.
func ThroughVersion(version string) SnapshotOption {
	return func(hooks *replayHooks) { hooks.version = version }
}

type replayHooks struct {
	version  string
	atlasEnv string
	// observeVersion runs before each migration, with the connection bound to
	// the state that migration starts from.
	observeVersion func(context.Context, *migrator.Migration, *dbschema.DatabaseConnection) error
	// beforeStatement is [Options.BeforeStatement].
	beforeStatement statementObserver
	// consume runs once after every migration, before the realm is cleaned.
	consume Consumer
	// ownTransactions loads the directory with [migrator.WithOwnTransactions].
	ownTransactions bool
	// txMode, when set, replays the directory with [migrator.ReplayUpRun] as a
	// run of `migrations up` in that mode applies it.
	txMode      migrator.MigrationTxMode
	lockTimeout time.Duration
}

// statementObserver is an interceptor that takes over no statement: the
// migrator asks it before each one, and then runs the statement itself.
type statementObserver func(ctx context.Context, conn *dbschema.DatabaseConnection, statement string) error

// ValidateDirectives implements [migrator.StatementInterceptor]. No directive
// is one of the observer's.
func (statementObserver) ValidateDirectives(map[string]string) error { return nil }

// ClaimsStatement implements [migrator.StatementClaimer].
func (statementObserver) ClaimsStatement(*dbschema.DatabaseConnection, string, map[string]string) bool {
	return false
}

// ExecuteStatement implements [migrator.StatementInterceptor].
func (o statementObserver) ExecuteStatement(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	statement string,
	_ map[string]string,
) (handled bool, err error) {
	return false, o(ctx, conn, statement)
}

func replayOnConnection(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	atlasTemplateData any,
	revisionVersions map[int64]string,
	hooks replayHooks,
) (resultErr error) {
	if conn == nil {
		return fmt.Errorf("replay migrations: nil database connection")
	}
	lock, err := devlock.Acquire(ctx, conn, hooks.lockTimeout)
	if err != nil {
		return err
	}
	defer func() {
		resultErr = errors.Join(resultErr, lock.Release())
	}()
	ctx, settle := lock.Guard(ctx)
	return settle(replayOnLockedConnection(ctx, conn, fsys, dirFormat, atlasTemplateData, revisionVersions, hooks))
}

func replayOnLockedConnection(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	atlasTemplateData any,
	revisionVersions map[int64]string,
	hooks replayHooks,
) error {
	if conn == nil {
		return fmt.Errorf("replay migrations: nil database connection")
	}
	return conn.WithSession(ctx, func(replayConn *dbschema.DatabaseConnection) (resultErr error) {
		var claim replayClaim
		// A history written for a runner that sends each file as it is carries
		// files that open and close their own transaction. Replay runs those
		// outside a transaction of its own and rolls a failed one back on this
		// pinned session, which it then cleans.
		guard, err := devclean.NewDevReplayGuardFor(ctx, replayConn, hooks.sessionOptions()...)
		if err != nil {
			return err
		}
		guard = guard.WithPreview(&claim.baseline).WithSessionScope().WithOwnTransactions().
			WithSchemaCommentReturned(claim.returnsSchemaState).WithPublications(claim.publications).
			WithSurvivors(claim.survivors).WithDatabaseRoles(claim.databaseRoles)
		if hooks.ownTransactions {
			guard = guard.WithUnwrappedTransactions()
		}
		options := []migrator.FSProviderOption{
			migrator.WithMigrationDirFormat(dirFormat),
			migrator.WithAtlasTemplateData(atlasTemplateData),
			migrator.WithAtlasRevisionVersions(revisionVersions),
			migrator.WithStatementValidator(guard),
			// A file of the engine's native format is read, so the
			// validator refuses it by name: replay checks SQL statements.
			migrator.WithMigrationFormats(migrator.MigrationFormatsOf(replayConn)...),
		}
		if hooks.ownTransactions {
			options = append(options, migrator.WithOwnTransactions())
		}
		if hooks.beforeStatement != nil {
			options = append(options, migrator.WithStatementInterceptor(hooks.beforeStatement))
		}
		provider, err := migrator.NewFSMigrationProvider(fsys, options...)
		if err != nil {
			return fmt.Errorf("load migration directory: %w", err)
		}
		migrations := provider.Migrations()
		if hooks.version != "" {
			selected := 0
			for i, migration := range migrations {
				if migration.RevisionVersion() == hooks.version {
					selected = i + 1
					break
				}
			}
			if selected == 0 {
				return fmt.Errorf("migration version %q not found in directory", hooks.version)
			}
			migrations = migrations[:selected]
		}
		restoreSession, err := captureReplaySessionState(ctx, replayConn)
		if err != nil {
			return err
		}
		defer func() {
			restoreCtx, release := devclean.CleanupContext(ctx, devclean.CleanupGrace)
			defer release()
			resultErr = errors.Join(resultErr, restoreSession(restoreCtx))
		}()
		return replayMigrations(
			ctx,
			replayConn,
			migrations,
			hooks,
			&claim,
		)
	})
}

// replayClaim holds what a replay claimed the dev database with. The replay builds
// its guard before it claims the database and validates a statement after, so the
// guard asks here when it validates. Asked before the claim, it answers no.
type replayClaim struct {
	baseline devclean.Baseline
}

// returnsSchemaState is [devclean.Baseline.ReturnsSchemaState] for the claim.
func (c *replayClaim) returnsSchemaState() bool {
	return c.baseline.ReturnsSchemaState()
}

// publications is [devclean.Baseline.Publications] for the claim.
func (c *replayClaim) publications() replay.PublicationScope {
	return c.baseline.Publications()
}

// databaseRoles allows only the database role changes the claim can undo.
func (c *replayClaim) databaseRoles() replay.DatabaseRoleScope {
	return c.baseline.DatabaseRoles()
}

// survivors is [devclean.Baseline.Survivors] for the claim.
func (c *replayClaim) survivors() replay.CleanupSurvivors {
	return c.baseline.Survivors()
}

func replayMigrations(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migrations []*migrator.Migration,
	hooks replayHooks,
	claim *replayClaim,
) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := refuseUnsetCollectionValues(ctx, conn, migrations); err != nil {
		return err
	}
	baseline, err := devclean.Claim(ctx, conn)
	if err != nil {
		return err
	}
	claim.baseline = baseline
	replaySucceeded := false
	defer func() {
		if !devlock.MayClean(ctx) {
			// The realm's lock was lost, and another replay may hold the
			// realm; the lock's settle says what was left. See
			// devlock.MayClean.
			return
		}
		cleanupCtx, release := devclean.CleanupContext(ctx, devclean.CleanupGrace)
		defer release()
		if cleanupErr := devclean.DatabaseRealmKeeping(cleanupCtx, conn, baseline); cleanupErr != nil {
			label := "clean dev database after replay"
			if !replaySucceeded {
				label = "clean dev database after failed replay"
			}
			resultErr = errors.Join(resultErr, fmt.Errorf("%s: %w", label, cleanupErr))
		}
	}()
	if err := devclean.DatabaseRealmKeeping(ctx, conn, baseline); err != nil {
		return fmt.Errorf("clean dev database: %w", err)
	}
	// The first cleanup refuses a session that already holds objects of its
	// own, so what the session holds from here on was created by this replay.
	// Registered after it, so a refused session keeps what it had, and run
	// before the realm cleanup, which refuses the replay's own session
	// objects. It runs without the lock check: the objects belong to this
	// connection, not to the realm, and a database that keeps its only
	// connection would hand them to the next replay.
	defer func() {
		sessionCtx, releaseSession := devclean.CleanupContext(ctx, devclean.CleanupGrace)
		defer releaseSession()
		if sessionErr := devclean.SessionObjects(sessionCtx, conn); sessionErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("drop session objects after replay: %w", sessionErr))
		}
	}()
	if err := replayEachMigration(ctx, conn, migrations, hooks); err != nil {
		return err
	}
	if hooks.consume != nil {
		history := make([]string, 0, len(migrations))
		for _, migration := range migrations {
			history = append(history, migration.UpSQL)
		}
		if err := hooks.consume(conn, baseline.WithRun(serverwide.Of(conn.Info().Dialect, history))); err != nil {
			return err
		}
	}
	replaySucceeded = true
	return nil
}

// refuseUnsetCollectionValues refuses a replay that reads a value of a named
// collection from an environment variable that is not set. The statement would be
// refused when it runs, after the cleanup and the migrations before it: a
// collection belongs to the server, and one they created could stay there with
// its values.
func refuseUnsetCollectionValues(ctx context.Context, conn *dbschema.DatabaseConnection, migrations []*migrator.Migration) error {
	checker, ok := conn.Writer().(interface {
		CheckStatement(ctx context.Context, statement string) error
	})
	if !ok {
		return nil
	}
	for _, migration := range migrations {
		if err := checker.CheckStatement(ctx, migration.UpSQL); err != nil {
			return newMigrationError(migration, conn.Info().Dialect, err)
		}
	}
	return nil
}

// replayEachMigration replays migrations on conn in order: as a run of
// `migrations up` in hooks.txMode applies them when it is set, and as applied
// history otherwise, with hooks.observeVersion asked before each migration.
func replayEachMigration(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migrations []*migrator.Migration,
	hooks replayHooks,
) error {
	if hooks.txMode != "" {
		failed, err := migrator.ReplayUpRun(ctx, conn, hooks.txMode, migrations)
		if failed != nil {
			return newMigrationError(failed, conn.Info().Dialect, err)
		}
		return err
	}
	for _, migration := range migrations {
		versionLabel := replayMigrationVersionLabel(migration.RevisionVersion())
		if hooks.observeVersion != nil {
			if err := hooks.observeVersion(ctx, migration, conn); err != nil {
				return fmt.Errorf("observe dev database before migration %s: %w", versionLabel, err)
			}
		}
		if err := migration.UpForReplay(ctx, conn); err != nil {
			return newMigrationError(migration, conn.Info().Dialect, err)
		}
	}
	return nil
}

func replayMigrationVersionLabel(version string) string {
	if version == "" {
		return strconv.Quote(version)
	}
	return version
}

// MigrationError reports the migration a replay stopped at: a statement of it
// failed on the dev database or was refused before it ran, or its body could
// not be run at all. A failure before the first migration or after the last
// one, such as a connection, a lock or a cleanup that failed, is not one.
//
// It is how a caller that reports a failed replay per file finds the file,
// without reading the message, which is written for a person.
type MigrationError struct {
	// Version is the migration's version as the replayed directory orders it,
	// and VersionKey its exact revision identity, as
	// [migrator.Migration.RevisionVersion] spells it. A converted directory
	// orders by a key of its own, so the two can differ.
	Version    int64
	VersionKey string
	// Statement is the statement the dev database answered with an error. It
	// is nil when the migration stopped at anything else: a statement refused
	// before it ran, or a body that could not be prepared or committed.
	Statement *FailedStatement
	// Err is why the migration stopped.
	Err error
}

// FailedStatement is a statement of a replayed migration that the dev database
// answered with an error.
type FailedStatement struct {
	// SQL is the statement as it was sent, without its terminator.
	SQL string
	// Written is the statement as the migration body spells it, a semicolon
	// the body wrote after it included and a delimiter the body declared left
	// out, read by [sourcestatement.Written]. It is SQL where the body's own
	// text at Index is not the statement that was sent.
	Written string
	// Index is the statement's 1-based position among the statements of the
	// migration body.
	Index int
	// Answer is what the database answered, without the context the migrator
	// and the dialect writer add in front of it: for a built-in engine, the
	// error its driver returned, so its message differs between two drivers of
	// one engine. A wrapper that rewrote the driver's text, such as one that
	// took a secret out of it, is kept, and so is its rewritten text.
	Answer error
}

func newMigrationError(migration *migrator.Migration, dialect string, err error) *MigrationError {
	failure := &MigrationError{
		Version:    migration.Version,
		VersionKey: migration.RevisionVersion(),
		Err:        err,
	}
	if statement, ok := errors.AsType[*migrator.MigrationExecutionError](err); ok && statement.Sent() {
		failure.Statement = &FailedStatement{
			SQL:     statement.Statement,
			Written: sourcestatement.Written(migration.UpSQL, dialect, statement.StatementIndex, statement.Statement),
			Index:   statement.StatementIndex,
			Answer:  dbanswer.Of(statement.Err),
		}
	}
	return failure
}

// Error names the migration by its revision identity, quoted when that is
// the empty string a Flyway repeatable records, so the label is never blank.
func (e *MigrationError) Error() string {
	return fmt.Sprintf("replay migration %s on dev database: %v", replayMigrationVersionLabel(e.VersionKey), e.Err)
}

func (e *MigrationError) Unwrap() error {
	return e.Err
}

// captureReplaySessionState reads the session settings the engine's
// descriptor says a migration may change (Migration.ReplayedSession) and
// returns the function that sets each back to the value read, in the order
// they were read.
func captureReplaySessionState(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
) (func(context.Context) error, error) {
	described, _ := platform.Lookup(conn.Info().Dialect)
	settings := described.Migration.ReplayedSession
	values := make([]bool, len(settings))
	for index, setting := range settings {
		if err := conn.QueryRowContext(ctx, setting.Query).Scan(&values[index]); err != nil {
			return nil, fmt.Errorf("capture %s before migration replay: %w", setting.Name, err)
		}
	}
	return func(restoreCtx context.Context) error {
		var restoreErr error
		for index, setting := range settings {
			statement := setting.Off
			if values[index] {
				statement = setting.On
			}
			if _, err := conn.ExecContext(restoreCtx, statement); err != nil {
				restoreErr = errors.Join(restoreErr, fmt.Errorf("restore %s after migration replay: %w", setting.Name, err))
			}
		}
		return restoreErr
	}, nil
}

// observerConsumer adapts an [Options.ObserveReplayed] observer, which reads
// the replayed state for itself and compares it with nothing, to the
// [Consumer] a replay runs, or returns nil for none.
func observerConsumer(observe func(*dbschema.DatabaseConnection) error) Consumer {
	if observe == nil {
		return nil
	}
	return func(conn *dbschema.DatabaseConnection, _ devclean.Baseline) error {
		return observe(conn)
	}
}
