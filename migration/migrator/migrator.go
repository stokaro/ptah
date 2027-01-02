package migrator

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/migrationsplit"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/migration/migrationfile"
)

// MigrationStatus represents the current state of migrations: what the
// revision metadata table records, measured against what the migration
// provider holds. [Migrator.GetMigrationStatus] computes it; MarshalJSON and
// UnmarshalJSON keep the CurrentVersionKeySet presence bit across
// serialization.
type MigrationStatus struct {
	// CurrentVersion is the highest version the revision table records: the
	// highest applied version under the Ptah format, and the highest recorded
	// revision version under the Atlas format.
	CurrentVersion int64 `json:"current_version"`
	// CurrentVersionKey is the exact revision identity the status points at:
	// the current version's identity, or the dirty revision's while one
	// exists. For a native directory it is a decimal version spelling; Atlas
	// repeatable migrations carry opaque tokens such as "2R".
	CurrentVersionKey string `json:"current_version_key,omitempty"`
	// CurrentVersionKeySet reports whether CurrentVersionKey carries an
	// identity at all: it distinguishes an exact empty identity, which one
	// Flyway repeatable migration records, from no identity. The bit is
	// authoritative — a CurrentVersionKey left behind with the bit clear is not
	// serialized as an identity — and it survives a JSON round trip.
	CurrentVersionKeySet bool `json:"-"`
	// AppliedMigrations holds the applied versions; AppliedMigrationKeys aligns
	// with it index for index and carries each row's exact revision identity.
	AppliedMigrations    []int64  `json:"applied_migrations"`
	AppliedMigrationKeys []string `json:"applied_migration_keys,omitempty"`
	// PendingMigrations holds the provider migrations not yet applied;
	// PendingMigrationKeys aligns with it index for index.
	PendingMigrations    []int64  `json:"pending_migrations"`
	PendingMigrationKeys []string `json:"pending_migration_keys,omitempty"`
	// OutOfOrderMigrations holds the pending versions below CurrentVersion;
	// OutOfOrderMigrationKeys aligns with it index for index. Whether such a
	// migration runs is decided by the migrator's [ExecOrder].
	OutOfOrderMigrations    []int64  `json:"out_of_order_migrations"`
	OutOfOrderMigrationKeys []string `json:"out_of_order_migration_keys,omitempty"`
	// TotalMigrations counts the migrations the provider holds.
	TotalMigrations int `json:"total_migrations"`
	// HasPendingChanges reports that pending migrations exist, that a dirty
	// revision does, or that a repeatable migration is new, changed or dirty.
	HasPendingChanges bool `json:"has_pending_changes"`
	// DirtyRevision is a revision row a failed or interrupted run left in a
	// non-applied state, and nil when every row is clean. While it is non-nil,
	// migration operations refuse to continue until the row is repaired; see
	// [Migrator.RepairMigration].
	DirtyRevision *MigrationRevision `json:"dirty_revision,omitempty"`
	// RunningRevision is a pending revision observed with the migration lock held.
	RunningRevision *MigrationRevision `json:"running_revision,omitempty"`
	// UnconfirmedRevision is a pending revision whose lock could not be checked.
	UnconfirmedRevision *MigrationRevision `json:"unconfirmed_revision,omitempty"`
	// ContractVersion is [StatusContractVersion], so a consumer can refuse a
	// document it does not understand instead of reading the fields it
	// recognizes out of a shape that means something else.
	ContractVersion int `json:"contract_version"`
	// Command names the command that printed the status as its document, such
	// as "migrations status". It is empty in a status a caller computed, and
	// in the status a run document carries.
	Command string `json:"command,omitempty"`
	// Dialect names the dialect of the database server the status was read
	// from, as the connection reports it once connected, such as "postgres",
	// "mysql" or "mariadb". It is the server's own dialect rather than the one
	// the URL scheme names: a mysql:// URL that reaches MariaDB reads
	// "mariadb". Like Command, it is set by the command that prints the status
	// as its document, and is empty in a status a caller computed and in the
	// status a run document carries, which names the dialect itself.
	Dialect string `json:"dialect,omitempty"`
	// Migrations is every migration the directory holds, in directory order,
	// with what the file is, what the database recorded for it, and whether the
	// two still agree. The version lists above answer "which versions"; this
	// answers the questions a caller has to settle before it may execute
	// anything.
	Migrations []MigrationRecord `json:"migrations,omitempty"`
	// MissingMigrations are the revisions the database records as applied that
	// the directory holds no file for, in recorded order. Each carries the
	// state "missing" and an empty Checksum, because there is no file to hash.
	//
	// They are reported separately because Migrations answers "what does this
	// directory hold"; a row with no file is not an entry in that list, and
	// folding it in would change what the list means. A revision below a
	// checkpoint or a baseline is absent from here: those boundaries are what
	// make a missing file the intended shape.
	MissingMigrations []MigrationRecord `json:"missing_migrations,omitempty"`
	// Repeatables is every repeatable migration the directory holds, in the
	// order an up run executes them, with what the database records for each,
	// followed by the records no file of the directory carries, in identity
	// order (see [RepeatableRecord.Orphaned]). It is empty when neither the
	// directory nor the database holds any, and for a migrator whose provider
	// does not load them; see [WithRepeatableMigrations].
	Repeatables []RepeatableRecord `json:"repeatables,omitempty"`
	// CheckpointVersion is the checkpoint that covers the migrations below it:
	// the one a fresh database bootstraps from, or the newest one this database
	// has applied. It is zero when no checkpoint covers anything. A migration
	// below it is covered rather than missing, and stays covered once the
	// checkpoint is applied -- applying it is what the bootstrap did.
	CheckpointVersion int64 `json:"checkpoint_version,omitempty"`
}

// MigrationStatusSnapshot contains a migration status and the revision rows
// used to derive it.
type MigrationStatusSnapshot struct {
	Status    *MigrationStatus
	Revisions []MigrationRevision
}

// MigrationDirection identifies the migration direction in a selected plan.
type MigrationDirection string

const (
	// MigrationDirectionUp applies pending migrations.
	MigrationDirectionUp MigrationDirection = "up"
	// MigrationDirectionDown rolls applied migrations back.
	MigrationDirectionDown MigrationDirection = "down"
)

// MigrationPlan describes the migration work selected while holding the
// migration lock.
type MigrationPlan struct {
	// Inputs binds value-free input names to the exact statements selected
	// before the plan observer, guard, and approval hook run.
	Inputs               []MigrationInput
	Direction            MigrationDirection
	CurrentVersion       int64
	CurrentVersionKey    string
	CurrentVersionKeySet bool
	TargetVersion        int64
	TargetVersionKey     string
	Versions             []int64
	VersionKeys          []string
	// Repeatables is the repeatable work an up run selected, in the order it
	// runs after every versioned migration in Versions has succeeded. A
	// rollback selects none.
	Repeatables []RepeatableWork
}

// PreMigrationHook runs after the migrator has acquired its migration lock and
// selected the final migration plan, but before it changes schema or revision
// state. It runs for a plan that applies a versioned migration or runs a
// repeatable one, and not for a plan that selects neither.
type PreMigrationHook func(ctx context.Context, plan MigrationPlan) error

// MigrationPlanObserver sees the final migration plan while the migration lock
// is held, before static transaction-mode validation. It is intended for
// metadata capture only; unlike PreMigrationHook, it cannot abort execution.
type MigrationPlanObserver func(ctx context.Context, plan MigrationPlan)

// MigrationPlanGuard decides whether a selected plan may run at all. It runs
// under the migration lock for every selection, the empty one included, before
// transaction-mode validation, any pre-migration hook and any change, so a
// refusal leaves the schema and the revision table exactly as they were.
type MigrationPlanGuard func(ctx context.Context, plan MigrationPlan) error

// MigrateUpOptions selects the pending up migration plan.
type MigrateUpOptions struct {
	// TargetVersion limits the run to pending migrations at or below this
	// version. Zero means latest.
	TargetVersion int64
	// RefuseTargetVersionAlreadyPassed fails a run that cannot reach
	// TargetVersion with a [*TargetVersionPassedError] instead of selecting
	// nothing. It is read only when TargetVersion is above zero, and only when
	// the selection came out empty, so a target still reachable through an
	// out-of-order pending migration is applied either way. A caller that hands
	// an operator's exact version to the migrator sets it; a caller for which
	// an empty run is a successful no-op leaves it clear.
	RefuseTargetVersionAlreadyPassed bool
	// Amount limits the run to the first N pending migrations after exec-order
	// and target-version filtering. Zero means all selected migrations.
	Amount uint64
	// AllowDirty skips the default dirty revision guard and requests recovery of
	// a pending dirty migration. It does not bypass committed-prefix verification;
	// in exact Atlas identity mode, retired rows the current provider no longer
	// owns remain blocking. Callers should expose it only as an explicit recovery
	// action.
	AllowDirty bool
	// DiscardRolledBackFailure removes the Atlas revision row written for a
	// failed up migration only when this invocation observed a successful
	// transaction rollback. Existing dirty revisions and uncertain commit or
	// rollback outcomes remain recorded and block automatic retry.
	DiscardRolledBackFailure bool
	// AssumedAppliedVersions are treated as applied for plan selection without
	// reading or writing revision metadata. This is intended for dry-run paths
	// that need to model metadata-only operations such as baseline.
	AssumedAppliedVersions []int64
	// AssumedAppliedVersionKeys carries the exact revision identities aligned
	// with AssumedAppliedVersions. A present empty key is exact, not a numeric
	// fallback. An omitted entry keeps the numeric identity.
	AssumedAppliedVersionKeys []string
	// Preflight runs after the migration lock is acquired and the final plan is
	// selected, but before any schema or revision changes.
	Preflight PreMigrationHook
	// PlanObserver sees the selected plan under the migration lock before
	// transaction-mode validation. It runs even for an empty plan so callers
	// can replace metadata captured before lock acquisition.
	PlanObserver MigrationPlanObserver
	// PlanGuard refuses a selected plan before anything else acts on it. Unlike
	// Preflight it runs for an empty selection too: a caller that approved one
	// exact plan has not approved "nothing to do", and a run that selected
	// nothing where work was approved is a history that moved, not a success.
	PlanGuard MigrationPlanGuard
	// ChecksDeferredObserver receives the versions whose checks were parsed
	// and statically validated but not evaluated against the database, because
	// a dry run cannot produce the state they are about. A postcondition is
	// deferred by any dry run and a precondition by every position but the
	// first, so one version reaching this list can mean either. It
	// runs after a successful run and only when the list is non-empty, so a
	// preview can say how much of the guard it did not answer instead of
	// dropping it silently.
	ChecksDeferredObserver ChecksDeferredObserver
	// AddedBack names, for a version, the constraints it drops and adds back
	// that the caller let through without review because the file restores
	// them. The migrator reads each one inside the version's transaction
	// before the body runs and again before the commit, and rolls the version
	// back with an [*AddedBackLostError] where a constraint is not on the
	// table object it was dropped from with the definition it had. A version
	// that would run outside a transaction, or on an engine whose DDL does
	// not roll back with one, is refused before the run changes anything,
	// unless the engine's ALTER TABLE runs no code a user wrote. It is read
	// after Preflight returns, so a preflight hook may decide it. Nil names
	// none.
	AddedBack func(version int64) []AddedBackConstraint
}

// ChecksDeferredObserver is notified with the migration versions whose checks
// a run declined to evaluate. The slice is owned by the caller and must not be
// retained.
type ChecksDeferredObserver func(ctx context.Context, versions []int64)

// Migrator executes and tracks database migrations: it takes migrations from
// a [MigrationProvider], applies or rolls them back over one
// dbschema.DatabaseConnection, and records each outcome in the revision
// metadata table. Configuration happens through the With* methods, which
// return modified copies rather than mutating the receiver. A Migrator
// instance is not safe for concurrent use from multiple goroutines; concurrent
// runs from separate processes are serialized by the migration advisory lock
// instead, on the dialects that support one.
type Migrator struct {
	conn                 *dbschema.DatabaseConnection
	noTransactionSession *dbschema.DatabaseConnection
	// runSession is the session an up run executes every migration body on;
	// see [Migrator.withRunSession]. Nil outside such a run.
	runSession        *dbschema.DatabaseConnection
	migrationProvider MigrationProvider
	// bodyHashes is shared by the copies of the migrator that one run makes.
	bodyHashes       *bodyHashes
	defaultTimeouts  migrationfile.Timeouts
	migrationsTable  string
	migrationsSchema string
	// atlasPlacedSchema reports that migrationsSchema holds Atlas's placement
	// for its revision table rather than a schema the caller named. See
	// placeAtlasRevisionTable.
	atlasPlacedSchema bool
	// namedSchema and namedTable are what the caller handed
	// [Migrator.WithMigrationsTable], trimmed, and namedTable is empty again
	// once a revision format replaces the name with its own default. Neither
	// the placement nor a session scoped to one connection fills them in, so a
	// recovery command names exactly the schema and the table the caller named.
	namedSchema string
	namedTable  string
	// locatedSchema is the schema the engine's catalog says the migrator's
	// tables live in where nothing configures one, and historyLocated reports
	// that it was asked; see [Migrator.locateHistory].
	locatedSchema        string
	historyLocated       bool
	migrationsEngine     string
	revisionTableFormat  RevisionTableFormat
	execOrder            ExecOrder
	outOfOrderExempt     []int64
	sourceVersions       map[int64]string
	atlasRevisionCompare AtlasRevisionVersionComparator
	// atlasStringLinearity decides linearity over an Atlas directory on the
	// revision strings; see [Migrator.WithAtlasStringLinearity].
	atlasStringLinearity bool
	// replaysHistory selects the transaction mode of each up file by the rule
	// of [Migrator.WithAppliedHistoryReplay] rather than by txMode.
	replaysHistory bool
	// recordedAtlasIdentities are the versions the Atlas revision table
	// records that are not numbers and that no file of the directory carries,
	// such as v1 once v1_x.sql is removed, in text order. Initialize reads
	// them, and each runs under a key above every key of the directory; see
	// [Migrator.recordedAtlasIdentityKey].
	recordedAtlasIdentities  []string
	txMode                   MigrationTxMode
	afterBegin, beforeCommit []string
	checkSQL                 func([]string, []string) error
	migrationLockName        string
	migrationLockTimeout     time.Duration
	migrationLockSkipped     bool
	// repeatableRecordDisowned is set by [Migrator.WithoutRepeatableRecord].
	repeatableRecordDisowned bool
	initialized              bool
	// initializedDryRun records the writer's dry-run mode at the time
	// initialized was set, so the memoized state is never reused across a
	// mode change.
	initializedDryRun bool
	logger            *slog.Logger
	// migrationLogEnabled turns the append-only operation log on. It is a
	// separate table from the revision one and answers a separate question;
	// see [MigrationLogEntry].
	migrationLogEnabled bool
	// migrationLogRunID groups the entries one invocation writes.
	migrationLogRunID string
	// migrationLogSeq orders them. It is a pointer because every With*
	// builder copies the Migrator by value, and the entries of one run have to
	// share a counter or two derived migrators would both start at one.
	migrationLogSeq *atomic.Int64
	// migrationLogReady memoizes that the table has been created, so a run
	// that writes two entries per migration sends its DDL once. A pointer for
	// the same reason the counter is one.
	migrationLogReady *atomic.Bool
	// migrationLogRefused latches a log table this connection does not own, so
	// the refusal is reported once rather than on every entry the run would
	// have written.
	migrationLogRefused *atomic.Bool
	// migrationLogTally gathers which entries reached the log and which did not.
	// See [Migrator.MigrationLogReport].
	migrationLogTally *migrationLogTally
	// actor is the name the log records for this run, and actorSource says
	// what that name is worth. See [ActorSource].
	actor       string
	actorSource ActorSource
	// actorOrigin is the caller's word for where a provided actor came from.
	// See [Migrator.WithActorOrigin].
	actorOrigin string
	// runReference is the caller's identifier for this run, stored on every
	// log entry beside migrationLogRunID. See [Migrator.WithRunReference].
	runReference string
	observer     Observer
	// statementValidator reads every body a run executes; see
	// [Migrator.WithStatementValidator].
	statementValidator       StatementValidator
	skipChecks               bool
	valueRounding            ValueRounding
	metadataAvailable        bool
	legacyRevisionTable      bool
	postgresIndexObservation *postgresIndexObservation
}

// NewFSMigrator creates a new migrator that loads migrations from a filesystem.
// It scans the provided filesystem for migration files following the naming convention
// NNNNNNNNNN_description.up.sql and NNNNNNNNNN_description.down.sql and automatically
// registers them with the migrator. Files of the native migration formats conn's
// engine declares are read too, as [WithMigrationFormats] with [MigrationFormatsOf]
// reads them, unless opts names the formats itself. Returns an error if the
// filesystem cannot be scanned or if any migrations are incomplete (missing up or
// down files). In Ptah format it loads R__<identity>.sql by default. Use
// [WithoutRepeatableMigrations] for versioned work only.
func NewFSMigrator(conn *dbschema.DatabaseConnection, fsys fs.FS, opts ...FSProviderOption) (*Migrator, error) {
	opts = append([]FSProviderOption{WithMigrationFormats(MigrationFormatsOf(conn)...)}, opts...)
	provider, err := NewFSMigrationProvider(fsys, opts...)
	if err != nil {
		return nil, err
	}
	return NewMigrator(conn, provider), nil
}

// NewMigrator creates a migrator that executes the provider's migrations over
// conn. The returned migrator uses the Ptah revision-table format in a
// schema_migrations table, linear execution order, per-file transaction mode,
// the "ptah_migrate" advisory lock name, slog.Default() logging, a no-op
// observer, and enforced pre-migration checks; the With* methods return
// adjusted copies. A nil conn supports only work that never touches the
// database, such as inspecting the provider through
// [Migrator.MigrationProvider]; every migration, status, and revision method
// requires a real connection.
func NewMigrator(conn *dbschema.DatabaseConnection, provider MigrationProvider) *Migrator {
	return &Migrator{
		conn:                conn,
		migrationProvider:   provider,
		migrationsTable:     defaultPtahMigrationsTable,
		revisionTableFormat: RevisionTableFormatPtah,
		execOrder:           ExecOrderLinear,
		txMode:              MigrationTxModeFile,
		migrationLockName:   migrationAdvisoryLockName,
		logger:              slog.Default(),
		observer:            NoopObserver{},
		migrationLogEnabled: true,
		migrationLogRunID:   newMigrationLogRunID(),
		migrationLogSeq:     new(atomic.Int64),
		migrationLogReady:   new(atomic.Bool),
		migrationLogRefused: new(atomic.Bool),
		migrationLogTally:   new(migrationLogTally),
		actor:               actorName,
		actorSource:         actorSource,
		bodyHashes:          new(bodyHashes),
	}
}

// WithMigrationLog returns a copy of the migrator that writes, or does not
// write, the append-only operation log.
//
// On by default: a database that cannot say what happened to it is the gap
// this exists to close, and a log nobody turned on closes nothing. The switch
// is for the caller that must not add a table to the database it migrates --
// the Atlas-compatible surface is the one in the tree, which ships the
// revision table Atlas defines and nothing beside it.
func (m *Migrator) WithMigrationLog(enabled bool) *Migrator {
	tmp := *m
	tmp.migrationLogEnabled = enabled
	return &tmp
}

// WithActor returns a copy of the migrator that records name as the actor of
// its operations.
//
// An empty name falls back to the user the process runs as, and the two are
// recorded as different claims: see [ActorSource]. Nothing here verifies
// either, which is why the provenance travels with the name.
func (m *Migrator) WithActor(name string) *Migrator {
	tmp := *m
	tmp.actor, tmp.actorSource = resolveActor(name)
	return &tmp
}

// WithActorOrigin returns a copy of the migrator that records origin beside a
// provided actor: the caller's own word for where the name came from, such as
// "admission" for a name an admission controller stamped, so it reads
// differently from a name somebody typed.
//
// It is the caller's claim, recorded as given and checked by nothing, and it
// describes only a name the caller supplied: an entry whose actor is the
// process user, or nobody, records no origin. Empty records none.
// [ValidateActorOrigin] says which words the log can store as given.
func (m *Migrator) WithActorOrigin(origin string) *Migrator {
	tmp := *m
	tmp.actorOrigin = origin
	return &tmp
}

// WithRunReference returns a copy of the migrator that stores reference on
// every entry it writes to the operation log, beside the run identifier the
// migrator generates. A caller that keeps its own record of the run, such as
// an operator's operation ID, joins the two through it.
//
// Empty stores none. [ValidateRunReference] says which references the log can
// store as given; a reference the database refuses loses the entry, as any
// refused value does. A log kept by an executable provider stores no
// reference, and [MigrationLogReport.RunReference] then names none.
func (m *Migrator) WithRunReference(reference string) *Migrator {
	tmp := *m
	tmp.runReference = reference
	return &tmp
}

// WithLogger returns a copy of the migrator that logs through l. A nil logger
// falls back to slog.Default().
func (m *Migrator) WithLogger(l *slog.Logger) *Migrator {
	tmp := *m
	if l == nil {
		l = slog.Default()
	}
	tmp.logger = l
	return &tmp
}

// WithObserver returns a copy of the migrator that reports tracing and metrics
// through the given observer. A nil observer falls back to [NoopObserver].
func (m *Migrator) WithObserver(observer Observer) *Migrator {
	tmp := *m
	if observer == nil {
		observer = NoopObserver{}
	}
	tmp.observer = observer
	return &tmp
}

// WithSkipChecks returns a copy of the migrator with pre-migration check
// enforcement configured: whether `-- +ptah check` assertions and Atlas txtar
// checks.sql and checks/*.sql sections are evaluated before applying up
// migrations. The default (false) enforces checks; pass true as an explicit
// emergency bypass, mirroring --allow-destructive.
func (m *Migrator) WithSkipChecks(skip bool) *Migrator {
	tmp := *m
	tmp.skipChecks = skip
	return &tmp
}

// ValueRounding is how a run treats [CheckKindRoundedValues] and
// [CheckKindTimeZoneLoss], the checks guarding fractional and time-zone loss.
type ValueRounding struct {
	// Allowed skips those checks, and warns once for each check skipped: the
	// run converts the columns they read without reading the rows, and the
	// server rounds the value or removes its time zone or offset. The zero value
	// evaluates them like any other check.
	Allowed bool
	// Request is how the caller asks for Allowed, which a failed check of that
	// kind names. Empty names no way to ask.
	Request string
}

// Waives reports whether a run that treats rounding checks as r says skips
// check without evaluating it, which only a check of kind
// [CheckKindRoundedValues] or [CheckKindTimeZoneLoss] is, and only while Allowed holds. A report of the
// checks a run evaluated leaves out the ones this waives.
func (r ValueRounding) Waives(check Check) bool {
	return r.Allowed && check.Kind.guardsValueLoss()
}

// WithValueRounding returns a copy of the migrator that treats the checks of
// kinds [CheckKindRoundedValues] and [CheckKindTimeZoneLoss] as rounding says. [Migrator.WithSkipChecks]
// waives them with every other check whatever rounding says.
func (m *Migrator) WithValueRounding(rounding ValueRounding) *Migrator {
	tmp := *m
	tmp.valueRounding = rounding
	return &tmp
}

// warnWaivedChecks raises one warning for each check of kind
// [CheckKindRoundedValues] in migration's body in direction that the run
// skips, before the body runs: every such check when the run allows the
// rounding or skips every check. A skipped check of that kind is a column whose
// values the server rounds without a word, so a run that skips one says so
// whichever opt-in skipped it. A body whose directives do not parse raises
// none: the checks refuse it.
//
// Every path that runs a body calls it, including a tx-mode all batch, which
// evaluates no check outside a dry run: there the rounding check is the one a
// waiver lets through, and nothing else would say that it was not read.
func (m *Migrator) warnWaivedChecks(ctx context.Context, migration *Migration, direction MigrationDirection) {
	if !m.skipChecks && !m.valueRounding.Allowed {
		return
	}
	body := migration.UpSQL
	if direction == MigrationDirectionDown {
		body = migration.DownSQL
	}
	checks, err := ParseChecks(body, m.connectionDialect())
	if err != nil {
		return
	}
	version := m.versionText(migration.Version)
	for _, check := range checks {
		if !check.Kind.guardsValueLoss() {
			continue
		}
		line := fmt.Sprintf("pre-migration check %s of migration %d is skipped, so migration %d converts a column "+
			"without a scan of the values the table holds: the server rounds, cuts or replaces each value the new type "+
			"does not keep", check.Name, version, version)
		if check.Kind == CheckKindTimeZoneLoss {
			line = fmt.Sprintf("pre-migration check %s of migration %d is skipped, so migration %d removes a time zone "+
				"or offset without a scan of the values the column holds", check.Name, version, version)
		}
		out := rundiag.Stream(ctx)
		if out == nil {
			m.logger.Warn(line)
			continue
		}
		_ = rundiag.Warn(ctx, out, rundiag.UnscannedRoundings, rundiag.Record{
			Key:   fmt.Sprintf("%d %s", version, check.Name),
			Line:  line,
			Attrs: []slog.Attr{slog.String("check", check.Name)},
		})
	}
	rundiag.Settle(ctx, rundiag.UnscannedRoundings)
}

// migrationCheckGroups collects a migration's pre-migration checks: Atlas
// txtar check files first (in archive order), then `-- +ptah check` directives
// parsed from the body the given direction is about to run.
//
// The direction is explicit rather than implicitly up. With it implicit, a
// `-- +ptah check` written into a down body is parsed by nothing and ignored
// without a word -- no error, no warning, no assertion, and the rollback simply
// runs. A rollback is where a precondition is worth asserting most, and a
// safety gate that is accepted and discarded is worse than one that was never
// offered (stokaro/ptah#1715).
//
// The Atlas txtar check files of the up file stay attached to the migration
// rather than to a direction: the archive carries one checks.sql for the
// migration, and it guards the rollback as well. A .down.sql file that is an
// archive has check files of its own, which guard the rollback alone.
func (m *Migrator) migrationCheckGroups(
	migration *Migration,
	direction MigrationDirection,
) ([]checkGroup, error) {
	dialect := m.connectionDialect()
	files := migration.atlasCheckFiles
	if direction == MigrationDirectionDown {
		files = slices.Concat(files, migration.downCheckFiles)
	}
	groups := make([]checkGroup, 0, len(files)+1)
	for _, file := range files {
		mode := atlasCheckFileMode(file.SQL, dialect)
		checks := parseAtlasTxtarChecks(file.Name, file.SQL, dialect)
		if len(checks) == 0 && mode != checkGroupOneOf {
			continue
		}
		groups = append(groups, checkGroup{
			name:   file.Name,
			checks: checks,
			mode:   mode,
		})
	}

	body := migration.UpSQL
	if direction == MigrationDirectionDown {
		body = migration.DownSQL
	}
	parsed, err := ParseChecks(body, dialect)
	if err != nil {
		return nil, fmt.Errorf("migration %d has invalid check directives: %w", m.versionText(migration.Version), err)
	}
	parsed = slices.DeleteFunc(parsed, m.valueRounding.Waives)
	for _, phase := range []CheckPhase{CheckPhaseBefore, CheckPhaseAfter} {
		checks := checksInPhase(parsed, phase)
		if len(checks) == 0 {
			continue
		}
		groups = append(groups, checkGroup{
			checks: checks, mode: checkGroupAll, phase: phase, roundingRequest: m.valueRounding.Request,
		})
	}
	return groups, nil
}

// checksInPhase selects the checks a phase evaluates, keeping the order they
// were written in. A migration may declare both phases, and the two are
// separate groups because they run at different points against different
// state.
func checksInPhase(checks []Check, phase CheckPhase) []Check {
	selected := make([]Check, 0, len(checks))
	for _, check := range checks {
		if check.Phase != phase {
			continue
		}
		selected = append(selected, check)
	}
	return selected
}

// groupsInPhase selects the check groups a phase evaluates.
//
// An Atlas txtar check file names no phase and carries the zero value, so it
// belongs to the precondition phase along with every `-- +ptah check` that
// named none. Both ends of the selection read this one predicate: a second
// list would agree with the first until a phase was added.
func groupsInPhase(groups []checkGroup, phase CheckPhase) []checkGroup {
	selected := make([]checkGroup, 0, len(groups))
	for _, group := range groups {
		groupPhase := group.phase
		if groupPhase == "" {
			groupPhase = CheckPhaseBefore
		}
		if groupPhase != phase {
			continue
		}
		selected = append(selected, group)
	}
	return selected
}

// runMigrationChecks evaluates the assertion checks a migration's body
// declares for one phase (`-- +ptah check` directives and, before the body,
// Atlas txtar checks.sql sections) against conn. It is a no-op when checks are
// skipped. A malformed check directive or an unsatisfied assertion returns an
// error; what the caller does with it depends on the phase, because before the
// body nothing is applied and after it everything is.
func (m *Migrator) runMigrationChecks(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	direction MigrationDirection,
	phase CheckPhase,
) error {
	if m.skipChecks {
		return nil
	}
	groups, err := m.migrationCheckGroups(migration, direction)
	if err != nil {
		return err
	}
	selected := groupsInPhase(groups, phase)
	if len(selected) == 0 {
		return nil
	}
	rule, err := m.checkAssertionRule(ctx, conn, migration, direction)
	if err != nil {
		return err
	}
	return runCheckGroups(ctx, conn, rule, m.versionText(migration.Version), selected)
}

// runPostMigrationChecks evaluates a migration's `phase=after` assertions once
// its body has run and its revision says applied, and reports whether the run
// deferred them instead.
//
// A failure here is not the migration failing. The body is committed, so the
// error says applied and the run stops rather than retrying or rolling back;
// what to do about a database that took the change without reaching the state
// it was for is an operator's decision, not a migrator's (stokaro/ptah#3405).
//
// A dry run defers every postcondition, whatever its position in the run. A
// precondition on the first migration observes the state a real apply would
// give it, which is why that one is evaluated; a postcondition asks about the
// state the body produces, and a dry run has refused to produce it. Its text
// was judged with the rest of the file by [Migrator.refuseInvalidChecks].
func (m *Migrator) runPostMigrationChecks(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
) (bool, error) {
	if m.skipChecks {
		return false, nil
	}
	groups, err := m.migrationCheckGroups(migration, direction)
	if err != nil {
		return false, err
	}
	selected := groupsInPhase(groups, CheckPhaseAfter)
	if len(selected) == 0 {
		return false, nil
	}
	if m.conn.Writer().IsDryRun() {
		return true, nil
	}
	if err := m.runMigrationChecks(ctx, m.conn, migration, direction, CheckPhaseAfter); err != nil {
		return false, &PostMigrationCheckFailedError{
			Version: migration.Version, Direction: direction, Err: err,
			versionLabel: m.versionText(migration.Version).label,
		}
	}
	return false, nil
}

// refuseInvalidChecks refuses a migration whose checks for direction no
// database could evaluate: a directive that does not parse, or an assertion of
// either phase that is not one read-only SELECT. It never queries the database.
//
// A run asks it of every file before the first of them runs, with the other
// refusals that follow from the text alone. Without it an earlier migration of
// the run is applied when the refusal comes, and for a `phase=after` assertion
// the migration itself is, whose file can then no longer be corrected without
// changing the checksum of an applied migration. Whether an assertion holds
// needs the database, and is asked when the file runs.
func (m *Migrator) refuseInvalidChecks(ctx context.Context, migration *Migration, direction MigrationDirection) error {
	if m.skipChecks {
		return nil
	}
	groups, err := m.migrationCheckGroups(migration, direction)
	if err != nil {
		return err
	}
	if len(groups) == 0 {
		return nil
	}
	rule, err := m.checkAssertionRule(ctx, m.conn, migration, direction)
	if err != nil {
		return err
	}
	return validateCheckGroups(groups, rule, m.versionText(migration.Version))
}

// declaresChecksInPhase reports whether the selected direction evaluates a
// check in phase.
func (m *Migrator) declaresChecksInPhase(migration *Migration, direction MigrationDirection, phase CheckPhase) (bool, error) {
	if m.skipChecks {
		return false, nil
	}
	groups, err := m.migrationCheckGroups(migration, direction)
	return len(groupsInPhase(groups, phase)) > 0, err
}

// deferPreMigrationChecks reports whether a migration's assertions must not be
// evaluated against the live database.
//
// A pre-migration check is a read, and a dry run intercepts only writes, so
// every check in a dry run is evaluated for real against a database the dry run
// has refused to change. That is sound for exactly one migration: the first one
// executed in the run observes precisely the state a real apply would give it.
// Every later migration's precondition is asked about state that only exists
// once its predecessors apply — state the dry run has, by construction, refused
// to produce — so a failure there is an artifact of the preview rather than a
// finding about the migrations (#1005).
//
// Position in the RUN decides this, not version and not file order: a migration
// sitting second in its directory is first in the run once its predecessor is
// already applied, and its checks are accurate again.
func (m *Migrator) deferPreMigrationChecks(observesApplyState bool) bool {
	return !observesApplyState && m.conn.Writer().IsDryRun()
}

// txModeAllTimeoutAdvice and txModeAllCheckAdvice explain the two --tx-mode
// all exclusions.
//
// A timeout and a pre-migration check are both scoped to one migration, and
// `--tx-mode all` deliberately has no such scope: one transaction spans every
// migration in the run. A timeout set inside it would bound the whole batch
// rather than the file that asked for it, and a check would read committed
// pre-batch state and evaluate its precondition against a database the earlier
// migrations in the same transaction have already changed.
//
// Each refusal names the migration and the feature, because a user who adopts
// tx-mode all for atomicity otherwise discovers the two incompatibilities one
// migration at a time (stokaro/ptah#1713). Each gives the reason of its own
// feature only: a file whose one directive is a check is told nothing about
// timeouts.
const (
	txModeAllTimeoutAdvice = "tx-mode all runs every migration in one transaction, " +
		"so a per-migration timeout would bound the whole batch; use the default per-file transaction mode, or " +
		"remove the timeout directives from this migration"
	txModeAllCheckAdvice = "tx-mode all runs every migration in one transaction, " +
		"so a per-migration check would read state the batch has already changed; use the default per-file " +
		"transaction mode, or remove the checks from this migration"
)

// rejectChecksUnderTxModeAll refuses a migration that declares pre-migration
// checks when running with tx-mode all. Under a single shared transaction a
// check reads committed pre-batch state on the pool connection and cannot see
// earlier batched migrations' uncommitted changes, so it would silently
// evaluate a precondition against stale state. Bypassing checks lifts the
// restriction.
//
// A dry run is NOT exempt, and the reason is what a preview is for. The refusal
// is decidable without touching the database -- tx-mode is all, the migration
// declares checks, checks are not skipped -- so the real apply of the same
// directory refuses deterministically. Exempting the preview made it report
// "Would have applied 2 migrations." with an empty stderr for a run that cannot
// succeed, which is worse than not previewing at all.
//
// "No batch transaction executes here" answers whether the check could be
// evaluated. A preview answers what the real run will do.
func (m *Migrator) rejectChecksUnderTxModeAll(migration *Migration, direction MigrationDirection) error {
	if m.skipChecks {
		return nil
	}
	groups, err := m.migrationCheckGroups(migration, direction)
	if err != nil {
		return err
	}
	if len(groups) > 0 {
		return fmt.Errorf(
			"migration %d declares pre-migration checks, which cannot run with tx-mode all: "+
				"%s", m.versionText(migration.Version), txModeAllCheckAdvice)
	}
	return nil
}

// WithExecOrder returns a copy of the migrator that handles pending migrations
// whose version is below the current high-water mark according to execOrder.
func (m *Migrator) WithExecOrder(execOrder ExecOrder) *Migrator {
	tmp := *m
	tmp.execOrder = normalizeExecOrder(execOrder)
	return &tmp
}

// WithOutOfOrderExempt exempts specific versions from the linear execution
// guard. It is an escape hatch, and using it wrongly disables a safety check
// silently, so read this before reaching for it.
//
// WHAT THE GUARD ASSUMES. Under [ExecOrderLinear] the migrator refuses a pending
// migration whose version is below the highest version already applied, and
// under [ExecOrderLinearSkip] it leaves such a migration unapplied. Both treat
// "version below the current one" as evidence that the migration was AUTHORED
// before what is already in the database — someone branched, and their migration
// arrived late. That inference is only sound while the version is a chronology:
// a number that increases as migrations are written.
//
// WHEN IT IS NOT A CHRONOLOGY. A migration directory laid out in another tool's
// convention is converted in memory, and its Atlas version is whatever that
// conversion assigns. For Flyway the version is a projection of Atlas CE's
// atlas.sum ORDER, which is not authoring order: a surviving baseline is emitted
// and executed FIRST whatever its own version — measured, and measured to hold
// across runs and not only within a single conversion — so it is deliberately
// placed below every migration it squashes. On a database that already has
// migrations recorded it therefore sorts below all of them and trips a guard
// that has nothing to guard against. Exempting that one version is what this
// method is for.
//
// HOW TO MISUSE IT. The exempt list is taken on trust. Supplying a version that
// IS chronological — an ordinary migration that really was authored late —
// silently turns off out-of-order detection for it: no error, no warning, it
// simply applies, and under linear-skip it is no longer skipped either. Pass
// only versions whose position you computed yourself and know to be an artifact
// of a layout projection. Anything derived from user input, or a whole band of
// versions rather than the specific ones, defeats the guard for real branching
// mistakes, which is the failure it exists to catch.
//
// It changes only whether the guard refuses. Execution order is still version
// order, and an exempt migration is applied in its numeric position like any
// other.
func (m *Migrator) WithOutOfOrderExempt(versions []int64) *Migrator {
	tmp := *m
	tmp.outOfOrderExempt = slices.Clone(versions)
	return &tmp
}

// WithSourceVersions supplies, for a migration directory converted from another
// tool's layout, the SOURCE version token each executed version was projected
// from. It makes the linear execution guard stricter; it never makes it looser.
//
// WHY A SECOND KEY EXISTS AT ALL. The int64 version a converted directory
// executes under is a projection of the source tool's ORDER. For Flyway that
// order is numeric on the version components — V2 executes before V10 — and
// reproducing it is what lets Ptah write the same atlas.sum and run the same
// sequence as the tool it is standing in for. But "was this migration added
// after everything already applied" is not an ordering question, and the source
// tool does not answer it with the ordering: Flyway's version token is compared
// as a STRING, where "10" sorts below "2". Supplying the token lets the guard
// ask the linearity question on the operand that decides it, while execution
// order, atlas.sum and every recorded revision keep the int64 they already have
// (stokaro/ptah#1098).
//
// The two comparisons are unioned. A pending migration is refused under
// [ExecOrderLinear], and left unapplied under [ExecOrderLinearSkip], when its
// version sorts below the current one OR its token does not sort above every
// applied token. Neither half subsumes the other: V3 added to a database
// holding V2 and V10 is caught only by the first, and V10 added to a database
// holding V2 only by the second.
//
// Passing tokens for a NATIVE Atlas directory would be a mistake rather than a
// no-op: there the int64 is the version, not a projection of one, and comparing
// its decimal spelling as text would refuse ordinary sequences.
//
// Versions absent from the map are governed by the numeric comparison alone, so
// a partial map narrows what the guard can see rather than corrupting it.
func (m *Migrator) WithSourceVersions(sourceVersions map[int64]string) *Migrator {
	tmp := *m
	tmp.sourceVersions = maps.Clone(sourceVersions)
	return &tmp
}

// WithAtlasRevisionVersionComparator supplies the source format's ordering
// rule for exact revision identities that no migration in the current provider
// owns. SetRevision uses it only to decide whether retired exact history lies
// above the selected target. Each [AtlasRevisionOrderIdentity] carries the row
// type and operator marker needed to preserve a source role when one was
// recorded. The comparator returns a negative value when left precedes right
// and a positive value when it follows right. Its bool result must be false
// when the pair cannot be ordered without missing source context; SetRevision
// then refuses before changing metadata rather than guessing from the identity
// bytes.
func (m *Migrator) WithAtlasRevisionVersionComparator(
	compare AtlasRevisionVersionComparator,
) *Migrator {
	tmp := *m
	tmp.atlasRevisionCompare = compare
	return &tmp
}

// WithAtlasStringLinearity returns a copy of the migrator that decides whether
// a pending migration of an Atlas directory, recorded in an Atlas revision
// table, was added out of order the way Atlas decides it: by its file name and
// its version string, compared byte for byte, rather than by its numeric
// version. Under it 3__x.sql added after 20260101000000_ts.sql applies, and
// 10_b.sql added after 1_a.sql or after 9_a.sql is out of order.
//
// A caller reproducing the Atlas CLI selects it. Without it, and for every
// directory a source tool's tokens order (see [Migrator.WithSourceVersions]),
// the numeric rule decides. [Migrator.WithExecOrder] decides what happens to
// an out-of-order migration under either rule.
//
// [Migrator.SetRevision] orders versions as text under it too: a set to 2
// keeps 10, which sorts below 2 as text, and removes v1.
func (m *Migrator) WithAtlasStringLinearity() *Migrator {
	tmp := *m
	tmp.atlasStringLinearity = true
	return &tmp
}

// WithTransactionMode returns a copy of the migrator that wraps pending up
// migrations in transactions according to mode. An empty mode selects the
// default, [MigrationTxModeFile]. It replaces the rule
// [Migrator.WithAppliedHistoryReplay] selects.
func (m *Migrator) WithTransactionMode(mode MigrationTxMode) *Migrator {
	tmp := *m
	tmp.txMode = normalizeMigrationTxMode(mode)
	tmp.replaysHistory = false
	return &tmp
}

// WithAppliedHistoryReplay returns a copy of the migrator that runs its up
// migrations as a replay of files that already ran on another database. The
// revision table records that a file ran and not the transaction mode it ran
// in, so the replay decides the mode of each file from the file alone.
//
// A file runs in a transaction of its own, as under [MigrationTxModeFile],
// unless a run in that mode refuses the file. It ran without a transaction,
// since it ran at all, and it replays without one. The refusals are:
//   - a statement the engine refuses inside a transaction, found before any
//     file runs, such as CREATE INDEX CONCURRENTLY beside another statement on
//     PostgreSQL, or, on MySQL and MariaDB, a statement the transaction
//     witness cannot follow, such as a view definition;
//   - on MySQL and MariaDB, a database the witness cannot follow, found before
//     the file's first statement, such as one holding a MyISAM table;
//   - on PostgreSQL, the server's refusal of a statement inside the file's
//     transaction for being in one (SQLSTATE 25001, 2D000 or 55P04), such as a
//     CALL of a procedure that commits or an enum value used in the
//     transaction that added it. The transaction rolls back, and the file
//     runs once more without one, on the same session. Before it does, on
//     PostgreSQL, each sequence goes back to the value the session would
//     have taken next before the first run, and the prepared statements and
//     session advisory locks the first run added are dropped. For a sequence
//     that caches more than one value in the session, that value follows the
//     session's currval, so it assumes the session still holds the rest of
//     the block it took; an ALTER SEQUENCE on the same session after it took
//     the value drops the block, which no catalog shows. A prepared statement
//     or a lock the first run removed stays removed. A target whose rollback does not undo schema
//     changes, such as CockroachDB, returns the refusal, and the file does not
//     run again.
//
// A file whose txmode directive names a mode runs in that mode. Down
// migrations run as they do without the rule.
//
// A file that a run in [MigrationTxModeNone] applied, and whose effect a
// transaction changes without refusing it, replays in a transaction and so not
// as it ran: on PostgreSQL a SET LOCAL does nothing outside a transaction and
// takes effect inside one. Such a file replays as it ran only if it carried a
// directive when it was applied.
//
// The copy's transaction mode is [MigrationTxModeFile]. A
// [Migrator.WithTransactionMode] after it replaces the rule.
func (m *Migrator) WithAppliedHistoryReplay() *Migrator {
	tmp := *m
	tmp.txMode = MigrationTxModeFile
	tmp.replaysHistory = true
	return &tmp
}

// WithMigrationsEngine names the storage engine the revision table is created
// with. An empty engine leaves the dialect's own default.
//
// Only ClickHouse reads it. There a table has no engine unless one is named,
// and whether an unnamed one is even legal is decided by the server's
// `default_table_engine` -- whose own default value is `None`
// (stokaro/ptah#2234).
func (m *Migrator) WithMigrationsEngine(engine string) *Migrator {
	tmp := *m
	tmp.migrationsEngine = strings.TrimSpace(engine)
	tmp.initialized = false
	tmp.initializedDryRun = false
	return &tmp
}

// migrationsTableCreateError names the engine and the flag that chose it when a
// target has one, because the server's own message does not.
//
// A ClickHouse engine the revision table cannot use is refused as
// `code: 36, message: Engine Log doesn't support ... ORDER_BY ...`, which says
// what is wrong and not where the engine came from. On a deployment that set it
// through PTAH_MIGRATIONS_ENGINE rather than on the command line, that is the
// difference between a one-line fix and a search (stokaro/ptah#2234).
//
// Each names what the surface the caller ran takes ([clisurface]): ptah-compat
// has --revisions-schema for the schema and no engine flag at all.
func (m *Migrator) migrationsTableCreateError(ctx context.Context, err error) error {
	surface := clisurface.From(ctx)
	if kept, connected, apart := m.metadataSchemaApart(); apart {
		return fmt.Errorf(
			"failed to create migrations table in schema %q, where Ptah keeps its history when no schema is named; "+
				"for a user that cannot create tables there, pass %s %s, or add schema=%s to the URL: %w",
			kept, surface.SchemaFlag(), connected, connected, err)
	}
	return engineCreateError(surface, m.revisionEngineClause(), err)
}

// engineCreateError reports a failed CREATE of the revision table, naming the
// engine clause the statement carried and how surface chooses another.
func engineCreateError(surface clisurface.Surface, clause string, err error) error {
	clause = strings.TrimSpace(clause)
	if clause == "" {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}
	return fmt.Errorf("failed to create migrations table with %s (set %s to choose another): %w",
		clause, surface.EngineSetting(), err)
}

// revisionEngineClause is the storage-engine clause the revision table carries.
//
// MySQL and MariaDB have always named InnoDB here, because the server default
// is a deployment setting there too. ClickHouse now names one for the same
// reason and a stronger one: an unnamed engine is not merely a different table,
// it is a statement the server may refuse outright, and on a cluster it is a
// local MergeTree holding a migration history the other replicas do not have.
//
// MergeTree is the default rather than a Log engine because the revision table
// is read back and updated, and because it is what a server with the usual
// `default_table_engine = MergeTree` was already producing -- so an existing
// deployment sees the same table it had.
func (m *Migrator) revisionEngineClause() string {
	return revisionEngineClauseFor(m.connectionDialect(), m.migrationsEngine)
}

// revisionEngineRefusal answers a named engine the revision table cannot be,
// before any statement runs.
//
// Some targets cannot take one, for opposite reasons.
//
// On the MySQL family the server accepts the statement and Ptah then refuses
// the table: requireTransactionalMetadataEngine reads the engine back and
// insists on InnoDB, because the revision table is the witness a migration was
// applied and MyISAM has no transaction to roll a failed one back with. MySQL
// DDL commits, and the create is `CREATE TABLE IF NOT EXISTS`, so refusing
// after the fact leaves a table Ptah will not use and will not recreate --
// every later verb fails until an operator drops it by hand. Refusing first
// leaves the database as it was.
//
// A target whose tables take no engine clause states no EngineClause on its
// revision table: the PostgreSQL family, SQLite, SQL Server and Oracle. A
// named engine is refused there whatever it is. Rendered, a named engine is a syntax error on the first
// statement -- SQLite answers `near "=": syntax error` -- or, in a statement of
// the engine's own without {engine}, dropped in silence, and an unrelated
// create failure would then name a clause the server never saw.
//
// ClickHouse takes any engine. Which engines a revision table can be is the
// server's judgment there, it answers with its own message, and the failure
// creates nothing.
//
// The refusal names what the surface the caller ran takes ([clisurface]):
// ptah-compat chooses the engine through PTAH_MIGRATIONS_ENGINE alone.
func revisionEngineRefusal(ctx context.Context, dialect, engine string) error {
	engine = strings.TrimSpace(engine)
	if engine == "" {
		return nil
	}
	setting := clisurface.From(ctx).EngineSetting()
	required := revisionTableFor(dialect).RequiredEngine
	switch {
	case required != "" && !strings.EqualFold(engine, required):
		return fmt.Errorf(
			"migrations engine %q is not usable for the revision table on %s: it must be %s, "+
				"which records that a migration was applied even when the statement around it fails "+
				"(unset %s for this target)",
			engine, dialect, required, setting)
	case revisionTableTakesNoEngine(dialect):
		return fmt.Errorf(
			"migrations engine %q cannot be named on %s: the revision table there has no engine clause "+
				"(unset %s for this target)",
			engine, dialect, setting)
	}
	return nil
}

// revisionTableTakesNoEngine reports whether the target's tables take no
// engine clause, which its revision table states by naming no EngineClause.
//
// It is one predicate because the refusal above and the expansion of {engine}
// have to agree: a target listed here expands {engine} to nothing, so the
// generic statement and an engine's own statement both carry no clause, and a
// named engine is refused before either runs.
// TestRevisionTableTakesNoEngine_AgreesWithBothBuilders holds the pair.
func revisionTableTakesNoEngine(dialect string) bool {
	return revisionTableFor(dialect).EngineClause == ""
}

// revisionEngineClauseFor is what a table statement's {engine} expands to on
// dialect: nothing on a target whose tables take no engine clause, else the
// engine the caller named, or the clause the engine's revision table states
// when the caller named none.
func revisionEngineClauseFor(dialect, engine string) string {
	if revisionTableTakesNoEngine(dialect) {
		return ""
	}
	if engine = strings.TrimSpace(engine); engine != "" {
		return " ENGINE = " + engine
	}
	return revisionTableFor(dialect).EngineClause
}

// WithMigrationsTable returns a copy of the migrator that records applied
// migrations in the named schema and table. An empty table name falls back to
// the revision-table format's default name. An empty schema puts the table in
// the connection's default schema, which on SQL Server is the schema the URL's
// schema parameter names, else dbo, whatever the account's default schema is
// (see [catalog.ServerInfo.MetadataSchema]). Atlas's own table, the Atlas
// layout under its default name, is the one exception: it goes where Atlas
// keeps it, which on the PostgreSQL family through a URL that pins no
// search_path is the atlas_schema_revisions schema.
func (m *Migrator) WithMigrationsTable(schema, table string) *Migrator {
	tmp := *m
	tmp.migrationsSchema = strings.TrimSpace(schema)
	tmp.atlasPlacedSchema = false
	tmp.migrationsTable = strings.TrimSpace(table)
	tmp.namedSchema = tmp.migrationsSchema
	tmp.namedTable = tmp.migrationsTable
	tmp.locatedSchema, tmp.historyLocated = "", false
	if tmp.migrationsTable == "" {
		tmp.migrationsTable = tmp.defaultMigrationsTable()
	}
	tmp.placeAtlasRevisionTable()
	tmp.resetLogIfMoved(m)
	tmp.initialized = false
	tmp.initializedDryRun = false
	tmp.metadataAvailable = false
	tmp.legacyRevisionTable = false
	return &tmp
}

// WithRevisionTableFormat returns a copy of the migrator that uses the given
// database table layout for migration revisions; a default table name follows
// the format to its own default, and so does a default schema (see
// [Migrator.WithMigrationsTable]). Both layouts retain Ptah's dirty-state
// protection; the Atlas layout encodes rollback direction in its existing
// operator_version column.
func (m *Migrator) WithRevisionTableFormat(format RevisionTableFormat) *Migrator {
	tmp := *m
	tmp.revisionTableFormat = format
	if tmp.namedTable == "" {
		tmp.migrationsTable = tmp.defaultMigrationsTable()
	}
	tmp.locatedSchema, tmp.historyLocated = "", false
	tmp.placeAtlasRevisionTable()
	tmp.resetLogIfMoved(m)
	tmp.initialized = false
	tmp.initializedDryRun = false
	tmp.metadataAvailable = false
	tmp.legacyRevisionTable = false
	return &tmp
}

// placeAtlasRevisionTable puts Atlas's own revision table where Atlas keeps it
// when the caller named no schema, and takes the placement back when the
// format or the table stops being Atlas's. The rule is
// [revisiontable.Schema], the one the Atlas-compatible verbs apply to their
// own flag: the atlas_schema_revisions schema on the PostgreSQL family through
// a URL that pins no search_path, and the connection's schema otherwise.
//
// Applying it here gives every native verb and every embedder the answer the
// Atlas-compatible verbs give. Without it a history written through the native
// binary sits in the connection's schema, where Atlas does not look, and each
// tool reports the other's database as never migrated.
//
// A table under another name is left in the connection's schema. Atlas reads
// only its own table name, so moving one it cannot read gains no reader and
// surprises the caller who named it.
func (m *Migrator) placeAtlasRevisionTable() {
	if m.atlasPlacedSchema {
		m.migrationsSchema = ""
		m.atlasPlacedSchema = false
	}
	if !m.revisionTableFormat.isAtlas() || m.migrationsSchema != "" ||
		m.migrationsTable != defaultAtlasRevisionsTable || m.conn == nil {
		return
	}
	placed := revisiontable.Schema("", m.conn.Info().URL)
	if placed == "" {
		return
	}
	m.migrationsSchema = placed
	m.atlasPlacedSchema = true
}

func (m *Migrator) defaultMigrationsTable() string {
	if m.revisionTableFormat.isAtlas() {
		return defaultAtlasRevisionsTable
	}
	return defaultPtahMigrationsTable
}

func (m *Migrator) qualifiedMigrationsTable() string {
	return m.qualifiedMetadataTable(m.migrationsTableName())
}

// MigrationsTableIdentifier returns the dialect-quoted metadata table name.
func (m *Migrator) MigrationsTableIdentifier() string {
	return m.qualifiedMigrationsTable()
}

// migrationsSchemaStatement creates the schema the migrator's tables are
// configured to live in, in the spelling the engine's revision table states,
// or is empty when there is no schema to create.
func (m *Migrator) migrationsSchemaStatement() string {
	table := m.revisionTable()
	schema := m.migrationsSchema
	if table.QualifiedByDefault {
		schema = m.metadataTableSchemaName()
		if strings.EqualFold(schema, defaultSchemaFor(m.connectionDialect())) {
			return ""
		}
	}
	if schema == "" || table.CreateSchema == "" {
		return ""
	}
	quoted := m.quoteIdentifier(schema)
	return strings.NewReplacer(
		"{schema_escaped}", strings.ReplaceAll(quoted, "'", "''"),
		"{schema_object}", sqlStringLiteral(schema),
		"{schema}", quoted,
	).Replace(table.CreateSchema)
}

func (m *Migrator) quoteIdentifier(identifier string) string {
	return sqlident.Quote(m.connectionDialect(), identifier)
}

func (m *Migrator) connectionDialect() string {
	if m.conn == nil {
		return ""
	}
	return m.conn.Info().Dialect
}

func (m *Migrator) connectionSchemaName() string {
	if m.conn == nil {
		return ""
	}
	return m.conn.Info().Schema
}

// connectionMetadataSchema is the schema the connection keeps the migrator's
// tables in when none is configured: [catalog.ServerInfo.MetadataSchema], or
// the connection's schema where the connection states none. A session that
// pins its tables to a schema pins this one, so a run reads and writes the
// history where the next run, as another account, looks for it.
func (m *Migrator) connectionMetadataSchema() string {
	if m.conn == nil {
		return ""
	}
	info := m.conn.Info()
	return cmp.Or(m.locatedSchema, info.MetadataSchema, info.Schema)
}

// locateHistory asks the engine which schema the migrator's tables live in
// ([migratorext.Services.HistorySchema]) where nothing configures one, once
// per migrator. Every later read and write names that schema. Read along the
// session's search path, the tables move whenever a migration creates a
// schema the path names before theirs, and the next run reads an empty
// history and applies every migration again.
//
// It is the one place the history is located. Every exported method that
// takes a context and names a history table reaches it before naming one:
// through Initialize, the run session, the lock, or the catalog check every
// read starts with ([Migrator.metadataTableExists]). A method that skips it
// names the connection's current schema: after a migration creates a schema
// under the role's name, `migrations log` finds no log there and reports no
// operations while public holds them. A function that calls it calls it
// before any return but one that returns an error, so a dry run or a run
// without the lock cannot hand its caller an unlocated migrator.
// TestEveryHistoryReaderLocatesIt and TestHistoryIsLocatedBeforeAnyReturn
// hold the rule.
func (m *Migrator) locateHistory(ctx context.Context) error {
	if m.historyLocated || m.conn == nil || m.migrationsSchema != "" {
		return nil
	}
	locator := m.services().HistorySchema
	if locator == nil {
		m.historyLocated = true
		return nil
	}
	// The revision table first, so a history stays where it is; then the
	// schema apply log, so a database only schema apply has written keeps
	// its log where the first apply put it.
	schema, err := locator.Locate(ctx, m.conn, m.migrationsTableName(), revisiontable.ApplyLog)
	if err != nil {
		return err
	}
	m.locatedSchema, m.historyLocated = schema, true
	return nil
}

func sqlStringLiteral(value string) string {
	return "N'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func (m *Migrator) createMigrationsTableSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return m.createAtlasRevisionsTableSQL()
	}
	// The dialect is a parameter for the same reason atlasRevisionsTableDDL
	// takes one: it keeps every branch reachable from a zero-value Migrator, so
	// the guard tests can assert the statement each target is sent without a
	// live database of that engine.
	return ptahRevisionsTableDDL(
		m.connectionDialect(),
		m.qualifiedMigrationsTable(),
		sqlStringLiteral(m.metadataObjectName(m.migrationsTableName())),
		m.migrationsEngine,
	)
}

func ptahRevisionsTableDDL(dialect, qualifiedTable, objectLiteral, engine string) string {
	return expandTableStatement(
		revisionTableFor(dialect).Create,
		qualifiedTable,
		objectLiteral,
		revisionEngineClauseFor(dialect, engine),
	)
}

func (m *Migrator) getVersionSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(
			"SELECT COALESCE(MAX(%s), 0) FROM %s",
			m.atlasVersionNumberExpression(),
			m.qualifiedMigrationsTable(),
		)
	}
	if m.legacyRevisionTable {
		return fmt.Sprintf("SELECT COALESCE(MAX(version), 0) FROM %s", m.qualifiedMigrationsTable())
	}
	return fmt.Sprintf("SELECT COALESCE(MAX(version), 0) FROM %s WHERE state = 'applied'", m.qualifiedMigrationsTable())
}

func (m *Migrator) getAppliedMigrationsSQL() string {
	if m.revisionTableFormat.isAtlas() {
		return fmt.Sprintf(
			"SELECT version FROM %s WHERE %s AND %s ORDER BY %s, version",
			m.qualifiedMigrationsTable(),
			atlasAppliedRevisionPredicateFor(m.connectionDialect()),
			m.atlasRevisionRowPredicate(),
			m.atlasVersionNumberExpression(),
		)
	}
	if m.legacyRevisionTable {
		return fmt.Sprintf("SELECT version FROM %s ORDER BY version", m.qualifiedMigrationsTable())
	}
	return fmt.Sprintf("SELECT version FROM %s WHERE state = 'applied' ORDER BY version", m.qualifiedMigrationsTable())
}

func (m *Migrator) deleteMigrationSQL() string {
	return fmt.Sprintf("DELETE FROM %s WHERE version = ?", m.qualifiedMigrationsTable())
}

// Initialize prepares the revision metadata this migrator reads and writes. It
// creates the metadata schema and the migrations table when they are absent,
// refuses an existing table the configured layout cannot safely use, and
// brings a table that predates the current layout up to it — so Initialize can
// execute DDL, ALTER TABLE included, against live metadata. A refusal happens
// before any statement runs, leaving the metadata untouched.
//
// Every read and write entry point calls Initialize implicitly, GetRevisions
// included; a writer in dry-run mode, which only inspects the metadata, is the
// one read-only route. Initialize is idempotent, and a migrator that later
// leaves dry-run mode still gets its table created.
func (m *Migrator) Initialize(ctx context.Context) error {
	if err := validateProviderVersions(m.migrationProvider); err != nil {
		return err
	}
	dryRun := m.conn.Writer().IsDryRun()

	// Before the memoized return: a malformed value must not stay dormant
	// because this invocation happened to be the second one.
	if err := m.validateMetadataInputs(); err != nil {
		return err
	}
	// Before any other return, so every caller that goes on to name a table
	// names the located one ([Migrator.locateHistory]).
	if err := m.locateHistory(ctx); err != nil {
		return err
	}

	// Skip if already initialized. The memoized result is only valid for the
	// dry-run mode it was computed under: a real Initialize records that the
	// metadata now exists, while a dry-run Initialize only records what the
	// metadata looks like, so a writer that later leaves dry-run mode must
	// still get its table created.
	if m.initialized && m.initializedDryRun == dryRun {
		return nil
	}

	store, err := m.conn.HistoryStore()
	if err != nil {
		return err
	}
	if store != nil {
		return m.initializeProviderHistory(ctx, store)
	}

	// Before any statement, including the dry run's inspection: a named engine
	// the revision table cannot be is a refusal, not a table.
	if err := revisionEngineRefusal(ctx, m.connectionDialect(), m.migrationsEngine); err != nil {
		return err
	}

	// Before the dry run too: a dry run reads the existing metadata table, and
	// a foreign one can attach a policy or a default expression that runs the
	// squatter's SQL during a SELECT. A refusal that only covered writes would
	// describe a protection the read path does not have. The dry run creates
	// nothing, so it asks only about a table that exists.
	refuse := m.refuseForeignMetadataTable
	if dryRun {
		refuse = m.refuseForeignMetadataRead
	}
	if err := refuse(ctx, m.migrationsTableName()); err != nil {
		return err
	}

	// Before the dry run as well: a status or a plan that read the empty
	// placed table would report a migrated database as never migrated.
	if err := m.refuseStrandedHistory(ctx); err != nil {
		return err
	}

	if dryRun {
		return m.initializeDryRun(ctx)
	}

	if err := m.prepareRevisionTable(ctx); err != nil {
		return err
	}

	// Mark as initialized
	m.initialized = true
	m.initializedDryRun = false
	m.metadataAvailable = true
	m.legacyRevisionTable = false
	return nil
}

func (m *Migrator) prepareRevisionTable(ctx context.Context) error {
	if err := m.createMigrationsTable(ctx); err != nil {
		return err
	}
	// Again after the create, because the check above and this statement are
	// two round trips: a role that can create objects in the metadata schema
	// can place its table between them, and IF NOT EXISTS would adopt it
	// silently. What Ptah created it owns, so the second answer is the one
	// that holds.
	if err := m.refuseForeignMetadataTable(ctx, m.migrationsTableName()); err != nil {
		return err
	}
	// Check the engine before upgrading an existing table. ALTER TABLE itself
	// commits on the MySQL family, so validating afterward could mutate metadata
	// that Ptah has already decided is unsafe to use as a transaction witness.
	if err := m.requireTransactionalMetadataEngine(ctx); err != nil {
		return err
	}
	if m.revisionTableFormat.isAtlas() {
		if err := m.validateAtlasRevisionIdentityCollation(ctx); err != nil {
			return err
		}
	}
	if !m.revisionTableFormat.isAtlas() {
		if err := m.ensureMigrationsVersionColumn(ctx); err != nil {
			return fmt.Errorf("failed to prepare migrations version column: %w", err)
		}
		if err := m.ensureMigrationsRevisionColumns(ctx); err != nil {
			return fmt.Errorf("failed to prepare migrations revision columns: %w", err)
		}
	}

	if columns := m.services().RevisionErrors; columns != nil {
		if err := columns.Widen(ctx, m.conn, m.metadataTable(m.migrationsTableName())); err != nil {
			return fmt.Errorf("failed to widen migration checkpoint columns: %w", err)
		}
	}

	return nil
}

// createMigrationsTable creates the revision table's schema and the table,
// both guarded, unless [Migrator.createsMetadataTable] leaves a table the
// catalog shows as it is.
//
// Both statements run deliberately outside the migration writer: Initialize
// runs before any per-migration transaction exists. Initialize returns before
// this on a dry run, so metadata DDL is never written when callers asked for a
// simulation.
func (m *Migrator) createMigrationsTable(ctx context.Context) error {
	create, err := m.createsMetadataTable(ctx, m.migrationsTableName())
	if err != nil || !create {
		return err
	}
	createSQL, err := m.metadataTableStatement(m.createMigrationsTableSQL())
	if err != nil {
		return err
	}
	if schemaSQL := m.migrationsSchemaStatement(); schemaSQL != "" {
		if _, err := m.conn.ExecContext(ctx, schemaSQL); err != nil {
			return fmt.Errorf("failed to create migrations schema: %w", err)
		}
	}
	if _, err := m.conn.ExecContext(ctx, createSQL); err != nil {
		return m.migrationsTableCreateError(ctx, err)
	}
	return nil
}

// metadataTableStatement returns statement, which creates one of the
// migrator's tables with the engine [Migrator.WithMigrationsEngine] named, as
// a run with a statement validator sends it.
//
// A run that validates its statements replays a history on a disposable
// database, and there the named engine is the one part of the statement that
// can reach past that database: on ClickHouse, a Distributed engine writes the
// replay's revisions into another table, and a Replicated MergeTree engine
// with its own Keeper path registers the table as a replica of the target's
// revision table. So a statement carrying a named engine is first confined as
// a [MetadataTableConfiner] validator says, which on ClickHouse removes a
// fixed replica path, then validated as a statement of the history is, before
// anything is created, and a refusal names the setting that chose the engine.
// The rest of the statement is Ptah's own, and a statement without a named
// engine is not validated: a dialect's guard may refuse the spelling of a
// revision table it never had to read. The statement is then rewritten as a
// [StatementRewriter] validator says.
func (m *Migrator) metadataTableStatement(statement string) (string, error) {
	if m.statementValidator == nil {
		return statement, nil
	}
	if m.migrationsEngine != "" {
		if confiner, ok := m.statementValidator.(MetadataTableConfiner); ok {
			statement = confiner.ConfineMetadataTable(statement)
		}
		if err := m.statementValidator.ValidateStatement(statement); err != nil {
			return "", fmt.Errorf("migrations engine %q is refused on this database: %w", m.migrationsEngine, err)
		}
	}
	if rewriter, ok := m.statementValidator.(StatementRewriter); ok {
		return rewriter.RewriteStatement(statement), nil
	}
	return statement, nil
}

// initializeDryRun records what a real Initialize would find without writing
// anything. Like the real path it memoizes its result: every read entry point
// calls Initialize, so without memoization a single dry run re-inspects the
// metadata table — and repeats the "[DRY RUN] Would initialize" narration —
// once per read (stokaro/ptah#967).
func (m *Migrator) initializeDryRun(ctx context.Context) error {
	available, legacy, err := m.inspectDryRunMetadata(ctx)
	if err != nil {
		return err
	}
	if !available {
		m.logger.Info("[DRY RUN] Would initialize migrations metadata", "table", m.qualifiedMigrationsTable())
	}

	m.metadataAvailable = available
	m.legacyRevisionTable = legacy
	m.initialized = true
	m.initializedDryRun = true
	return nil
}

// inspectDryRunMetadata reports whether the revision metadata a dry run would
// read is present, and whether it still uses the legacy Ptah layout.
func (m *Migrator) inspectDryRunMetadata(ctx context.Context) (available, legacy bool, err error) {
	exists, err := m.migrationsTableExists(ctx)
	if err != nil {
		return false, false, fmt.Errorf("failed to inspect migrations table: %w", err)
	}
	if !exists {
		return false, false, nil
	}
	if err := m.requireTransactionalMetadataEngine(ctx); err != nil {
		return false, false, err
	}
	if m.revisionTableFormat.isAtlas() {
		if err := m.validateAtlasRevisionIdentityCollation(ctx); err != nil {
			return false, false, err
		}
		return true, false, nil
	}

	legacy, err = m.migrationsTableUsesLegacyRevisionLayout(ctx)
	if err != nil {
		return false, false, fmt.Errorf("failed to inspect migrations table layout: %w", err)
	}
	return true, legacy, nil
}

func (m *Migrator) ensureMigrationsRevisionColumns(ctx context.Context) error {
	errorColumn := "TEXT NULL"
	if columns := m.services().RevisionErrors; columns != nil {
		errorColumn = columns.Definition()
	}
	columns := []struct {
		name       string
		definition string
	}{
		{name: "state", definition: "VARCHAR(32) NOT NULL DEFAULT 'applied'"},
		{name: "applied", definition: "INTEGER NOT NULL DEFAULT 1"},
		{name: "total", definition: "INTEGER NOT NULL DEFAULT 1"},
		{name: "error", definition: errorColumn},
		{name: "error_stmt", definition: errorColumn},
		{name: "execution_time_ms", definition: "BIGINT NOT NULL DEFAULT 0"},
		{name: "checksum", definition: "VARCHAR(64) NOT NULL DEFAULT ''"},
	}
	for _, column := range columns {
		if err := m.ensureMigrationsRevisionColumn(ctx, column.name, column.definition); err != nil {
			return err
		}
	}
	return nil
}

func (m *Migrator) ensureMigrationsRevisionColumn(ctx context.Context, name, definition string) error {
	if err := m.ensureMetadataColumn(ctx, m.migrationsTableName(), name, definition); err != nil {
		return fmt.Errorf("failed to add migrations metadata column %s: %w", name, err)
	}
	return nil
}

// ensureMetadataColumn adds column to the metadata table named table when an
// older layout created the table without it. fallback is the definition the
// column takes where the engine's descriptor lists none in AddedColumns.
//
// The column is spelled as the CREATE statements and the writes spell it,
// bare where the engine folds a bare name. On Oracle a quoted "actor_origin"
// is a column no statement names: every write asks for ACTOR_ORIGIN, and
// measured on Oracle Free 23 each one failed with ORA-00904.
func (m *Migrator) ensureMetadataColumn(ctx context.Context, table, column, fallback string) error {
	exists, err := m.metadataColumnExists(ctx, table, column)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	described := m.revisionTable()
	definition, ok := described.AddedColumns[column]
	if !ok {
		definition = fallback
	}
	clause := described.AddColumn
	if clause == "" {
		clause = "ADD"
	}
	query := fmt.Sprintf("ALTER TABLE %s %s %s %s",
		m.qualifiedMetadataTable(table), clause, sqlident.Ident(m.connectionDialect(), column), definition)
	_, err = m.conn.ExecContext(ctx, query)
	return err
}

// metadataColumnExists reports whether the metadata table named table has
// column, asking the engine's catalog.
func (m *Migrator) metadataColumnExists(ctx context.Context, table, column string) (bool, error) {
	return m.columnExistsIn(ctx, m.metadataTable(table), column)
}

// columnExistsIn reports whether the table described has column, asking the
// engine's catalog.
func (m *Migrator) columnExistsIn(ctx context.Context, described migratorext.Table, column string) (bool, error) {
	if metadataCatalog := m.services().Catalog; metadataCatalog != nil {
		return metadataCatalog.ColumnExists(ctx, m.conn, described, column)
	}
	query := sqlutil.Rebind(m.connectionDialect(), migratorext.InformationSchemaColumnsQuery)
	return migratorext.InformationSchemaColumnExists(ctx, m.conn, query, described.ConfiguredSchema, described, column)
}

// ensureMigrationsVersionColumn widens the version column of a revision table
// an older layout created, where the engine has a service that does.
func (m *Migrator) ensureMigrationsVersionColumn(ctx context.Context) error {
	widen := m.services().VersionColumn
	if widen == nil {
		return nil
	}
	return widen.WidenVersion(ctx, m.conn, m.metadataTable(m.migrationsTableName()))
}

func (m *Migrator) metadataTableSchemaName() string {
	if m.migrationsSchema == "" && m.locatedSchema != "" {
		return m.locatedSchema
	}
	return metadataTableSchemaName(m.connectionDialect(), m.connectionMetadataSchema(), m.migrationsSchema)
}

// metadataTableSchemaName is the schema the metadata tables live in. Each
// schema keeps its bytes, because a schema name may begin or end with a space.
// [Migrator.WithMigrationsTable] trims the schema a caller configures, and a
// session scoped to the connection configures the connection's own schema:
// trimmed here, a run whose current schema is " a" created
// " a".atlas_schema_revisions and then read "a".atlas_schema_revisions, and
// the apply failed with 42P01.
func metadataTableSchemaName(dialect, connectionSchema, configuredSchema string) string {
	if strings.TrimSpace(configuredSchema) != "" {
		return configuredSchema
	}
	if !revisionTableFor(dialect).QualifiedByDefault {
		return ""
	}
	if strings.TrimSpace(connectionSchema) != "" {
		return connectionSchema
	}
	return defaultSchemaFor(dialect)
}

func (m *Migrator) migrationsTableName() string {
	if m.migrationsTable == "" {
		return m.defaultMigrationsTable()
	}
	return m.migrationsTable
}

// GetCurrentVersion returns the current migration version from the database
func (m *Migrator) GetCurrentVersion(ctx context.Context) (int64, error) {
	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get migration revisions: %w", err)
	}
	if m.revisionTableFormat.isAtlas() {
		return maxRevisionVersion(revisions), nil
	}
	return maxAppliedVersion(appliedRevisionVersions(revisions)), nil
}

// GetAppliedMigrations returns a list of applied migration versions
func (m *Migrator) GetAppliedMigrations(ctx context.Context) ([]int64, error) {
	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get migration revisions: %w", err)
	}
	return appliedRevisionVersions(revisions), nil
}

// GetRevisions returns every migration metadata row, including dirty rows.
//
// It refuses, with a *RevisionSpellingError, an Atlas-format table whose rows
// spell a migration file's version another way, such as 1 for 001_init.sql.
// Every command reads the table through here, so each one refuses that
// history rather than answering from its own reading of it.
func (m *Migrator) GetRevisions(ctx context.Context) ([]MigrationRevision, error) {
	revisions, err := m.readRevisionRows(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.refuseRespelledRevisions(revisions); err != nil {
		return nil, err
	}
	if err := m.refuseNumberlessVersionsInANumericTable(); err != nil {
		return nil, err
	}
	return revisions, nil
}

// refuseNumberlessVersionsInANumericTable refuses an Atlas directory holding a
// version that is not a number, over a revision table that records numbers.
//
// Where the directory's migrations run under their positions in execution
// order, it holds a version such as v1_x.sql, or a repeatable that spells a
// numbered file's number. A position moves when a file is added before it, so
// the row a Ptah table keeps for it would name another file the next run.
//
// Otherwise the one such version is a repeatable, R__x.sql, which the Atlas
// format runs once as the version R, under the key above every numbered file.
// The table would record that key, and no file spells it: the next status
// reads R as pending and the key as a migration with no file, and the next run
// refuses the directory. A file added after the last numbered one would take
// the key the table holds.
//
// The refusal names the first file whose version is not a number.
func (m *Migrator) refuseNumberlessVersionsInANumericTable() error {
	if m.revisionTableFormat.isAtlas() || m.migrationProvider == nil {
		return nil
	}
	positions := m.hasAtlasPositions()
	for _, migration := range m.migrationProvider.Migrations() {
		if !revisiontable.NumericTableRefuses(migration.atlasRevisionVersion, migration.atlasRepeatable, positions) {
			continue
		}
		remedy := "use the Atlas revision table (--revision-format atlas)"
		if migration.atlasRepeatable {
			remedy += ", or Ptah's file names, under which R__<name>.sql is a repeatable migration; " +
				"a directory of repeatable migrations alone is read in Ptah's format with --dir-format ptah"
		}
		return fmt.Errorf(
			"Atlas migration %s has version %q, which a revision table that records numbers cannot keep; %s",
			migration.atlasOrderKey, migration.atlasRevisionVersion, remedy,
		)
	}
	return nil
}

func queryMigrationRows[T any](
	ctx context.Context,
	m *Migrator,
	query func(*Migrator) string,
	scan func(rowScanner) (T, error),
	queryErr,
	scanErr,
	iterErr string,
) ([]T, error) {
	if err := m.Initialize(ctx); err != nil {
		return nil, fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if !m.metadataAvailable {
		return make([]T, 0), nil
	}

	var revisions []T
	err := m.withMigrationMetadataSession(ctx, func(scoped *Migrator) error {
		rows, err := queryMigrationRowsFrom(
			ctx,
			scoped.conn,
			query(scoped),
			scan,
			queryErr,
			scanErr,
			iterErr,
		)
		revisions = rows
		return err
	})
	return revisions, err
}

func (m *Migrator) withMigrationMetadataSession(ctx context.Context, use func(*Migrator) error) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return use(m)
	}
	return m.conn.WithSessionOrCurrent(ctx, func(conn *dbschema.DatabaseConnection) error {
		scoped := *m
		scoped.conn = conn
		if scoped.migrationsSchema == "" {
			scoped.migrationsSchema = scoped.connectionMetadataSchema()
		}
		if err := scoped.refuseMySQLTemporaryMetadataShadow(ctx); err != nil {
			return err
		}
		return use(&scoped)
	})
}

type migrationRowsQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func queryMigrationRowsFrom[T any](
	ctx context.Context,
	queryer migrationRowsQueryer,
	query string,
	scan func(rowScanner) (T, error),
	queryErr,
	scanErr,
	iterErr string,
) ([]T, error) {
	rows, err := queryer.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", queryErr, err)
	}
	defer func() { _ = rows.Close() }()

	items := make([]T, 0)
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", scanErr, err)
		}
		items = append(items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", iterErr, err)
	}
	return items, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

// allDigitsToken reports whether value is one or more ASCII digits, the shape
// the numeric prefix of a repeatable revision token must have.
func allDigitsToken(value string) bool {
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return value != ""
}

func parseAtlasRevisionVersion(version string) (int64, error) {
	trimmed := strings.TrimSpace(version)
	parsed, err := strconv.ParseInt(trimmed, 10, 64)
	if err == nil {
		return parsed, nil
	}
	if trimmed == "R" {
		return 0, nil
	}
	if prefix, ok := strings.CutSuffix(trimmed, "R"); ok && allDigitsToken(prefix) {
		parsed, parseErr := strconv.ParseInt(prefix, 10, 64)
		if parseErr == nil {
			return parsed, nil
		}
	}
	return 0, fmt.Errorf("Atlas revision version %q is not a numeric or repeatable Ptah migration version: %w", version, err)
}

// GetPendingMigrations returns a list of pending migration versions
func (m *Migrator) GetPendingMigrations(ctx context.Context) ([]int64, error) {
	snapshot, err := m.GetMigrationStatusSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot.Status.PendingMigrations, nil
}

// getPreviousMigrationVersion finds the previous migration version compared to the current one.
// Returns an error and -1 if no previous migrations exist.
func (m *Migrator) getPreviousMigrationVersion(ctx context.Context) (int64, error) {
	applied, err := m.GetAppliedMigrations(ctx)
	if err != nil {
		return -1, fmt.Errorf("failed to get applied migrations: %w", err)
	}
	if len(applied) == 0 {
		return -1, fmt.Errorf("no previous migrations exist")
	}
	if len(applied) == 1 {
		return 0, nil
	}

	return applied[len(applied)-2], nil
}

// GetMigrationStatus returns the current migration status derived from the
// provider's migrations and the revision metadata rows: current version,
// applied, pending, and out-of-order versions, and the dirty revision when one
// blocks new work. It is [Migrator.GetMigrationStatusSnapshot] without the raw
// revision rows.
func (m *Migrator) GetMigrationStatus(ctx context.Context) (status *MigrationStatus, err error) {
	snapshot, err := m.GetMigrationStatusSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot.Status, nil
}

// GetMigrationStatusSnapshot returns status and the revision rows used to
// derive it from one metadata query.
func (m *Migrator) GetMigrationStatusSnapshot(
	ctx context.Context,
) (snapshot MigrationStatusSnapshot, err error) {
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.status", m.operationAttributes("")...)
	defer func() { span.End(err) }()

	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return MigrationStatusSnapshot{}, fmt.Errorf("failed to get migration revisions: %w", err)
	}
	if err := m.refuseAtlasRepeatableReading(ctx, revisions); err != nil {
		return MigrationStatusSnapshot{}, err
	}
	appliedMigrations := appliedRevisionVersions(revisions)
	appliedMigrationKeys := appliedRevisionVersionKeys(revisions)
	effectiveAppliedMigrations := m.effectiveAppliedVersionsFromRevisions(appliedMigrations, revisions)
	effectiveAppliedIdentities := m.effectiveAppliedIdentitySetFromRevisions(effectiveAppliedMigrations, revisions)
	currentVersion := maxAppliedVersion(appliedMigrations)
	exactRevisionOrder := m.hasExactAtlasRevisionOrder()
	currentVersionKey, currentVersionKeySet := m.currentRevisionVersionKey(revisions)
	if m.revisionTableFormat.isAtlas() {
		currentVersion = maxRevisionVersion(revisions)
	}
	providerMigrations := m.MigrationProvider().Migrations()
	bootstrap := checkpointBootstrap(providerMigrations, effectiveAppliedMigrations, 0)
	floor := checkpointFloor(providerMigrations, effectiveAppliedMigrations, bootstrap)
	pendingMigrationList := pendingMigrationsFloored(providerMigrations, effectiveAppliedIdentities, bootstrap, floor, 0)
	pendingMigrations := migrationVersions(pendingMigrationList)
	pendingMigrationKeys := migrationVersionKeys(pendingMigrationList)
	outOfOrderMigrations := outOfOrderMigrationVersions(pendingMigrations, currentVersion)
	outOfOrderMigrationKeys := outOfOrderMigrationKeys(pendingMigrationList, currentVersion)
	if m.readsAtlasRevisionOrder(providerMigrations) {
		late := atlasRevisionOutOfOrder(providerMigrations, pendingMigrationList, effectiveAppliedIdentities)
		outOfOrderMigrations, outOfOrderMigrationKeys = migrationVersions(late), migrationVersionKeys(late)
	}
	dirtyRevision := firstDirtyRevision(revisions)
	if dirtyRevision != nil {
		currentVersionKey = dirtyRevision.RevisionVersion()
		currentVersionKeySet = true
	} else if !exactRevisionOrder {
		currentVersionKey, currentVersionKeySet = currentMigrationVersionKey(
			providerMigrations,
			effectiveAppliedIdentities,
			currentVersionKey,
			currentVersionKeySet,
		)
	}

	classified, err := m.classifyAppliedChecksums(providerMigrations, revisions)
	if err != nil {
		return MigrationStatusSnapshot{}, err
	}
	repeatables, err := m.readRepeatableState(ctx)
	if err != nil {
		return MigrationStatusSnapshot{}, err
	}
	// The floor, not the bootstrap. A checkpoint bootstraps a database that has
	// applied nothing, so the bootstrap is nil the moment one has -- including
	// the moment right after the bootstrap ran. What a reader needs is the
	// checkpoint that COVERS the migrations below it, which checkpointFloor
	// answers on both sides of that moment, and which the pending selection is
	// already computed from (stokaro/ptah#3356).
	status := &MigrationStatus{
		ContractVersion:         StatusContractVersion,
		CurrentVersion:          currentVersion,
		CurrentVersionKey:       currentVersionKey,
		CurrentVersionKeySet:    currentVersionKeySet,
		AppliedMigrations:       appliedMigrations,
		AppliedMigrationKeys:    appliedMigrationKeys,
		PendingMigrations:       pendingMigrations,
		PendingMigrationKeys:    pendingMigrationKeys,
		OutOfOrderMigrations:    outOfOrderMigrations,
		OutOfOrderMigrationKeys: outOfOrderMigrationKeys,
		TotalMigrations:         len(providerMigrations),
		HasPendingChanges:       len(pendingMigrationList) > 0 || dirtyRevision != nil || repeatables.hasWork(),
		DirtyRevision:           dirtyRevision,
		CheckpointVersion:       floor,
		Migrations: m.migrationRecords(
			providerMigrations,
			revisions,
			pendingMigrationList,
			outOfOrderMigrations,
			floor,
			dirtyRevision,
			classified.mismatchedKeys(),
		),
		MissingMigrations: m.missingMigrationRecords(classified.missing),
		Repeatables:       repeatables.records(),
	}
	span.SetAttributes(
		m.VersionAttribute("migration.current_version", status.CurrentVersion),
		attr("migration.pending_count", len(status.PendingMigrations)),
		attr("migration.out_of_order_count", len(status.OutOfOrderMigrations)),
		attr("migration.total_count", status.TotalMigrations),
	)
	return MigrationStatusSnapshot{Status: status, Revisions: revisions}, nil
}

func appliedRevisionVersions(revisions []MigrationRevision) []int64 {
	versions := make([]int64, 0, len(revisions))
	for _, revision := range revisions {
		if revision.State == RevisionStateApplied {
			versions = append(versions, revision.Version)
		}
	}
	return versions
}

func appliedRevisionVersionKeys(revisions []MigrationRevision) []string {
	keys := make([]string, 0, len(revisions))
	for _, revision := range revisions {
		if revision.State == RevisionStateApplied {
			keys = append(keys, revision.RevisionVersion())
		}
	}
	return keys
}

func (m *Migrator) currentRevisionVersionKey(revisions []MigrationRevision) (string, bool) {
	if m.hasExactAtlasRevisionOrder() {
		return currentExactRevisionVersionKey(revisions)
	}
	return currentRuntimeRevisionVersionKey(revisions)
}

func (m *Migrator) hasExactAtlasRevisionOrder() bool {
	return m.revisionTableFormat.isAtlas() && m.hasAtlasRevisionVersionMap()
}

func currentRuntimeRevisionVersionKey(revisions []MigrationRevision) (string, bool) {
	current := ""
	var currentVersion int64
	found := false
	for _, revision := range revisions {
		if revision.State != RevisionStateApplied {
			continue
		}
		if !found || revision.Version > currentVersion {
			current = revision.RevisionVersion()
			currentVersion = revision.Version
			found = true
		}
	}
	return current, found
}

func currentExactRevisionVersionKey(revisions []MigrationRevision) (string, bool) {
	current := ""
	found := false
	for _, revision := range revisions {
		if revision.State == RevisionStateApplied &&
			(!found || revision.RevisionVersion() > current) {
			current = revision.RevisionVersion()
			found = true
		}
	}
	return current, found
}

func currentMigrationVersionKey(
	migrations []*Migration,
	applied migrationIdentitySet,
	fallback string,
	fallbackSet bool,
) (string, bool) {
	current := fallback
	var currentVersion int64
	found := false
	for _, migration := range migrations {
		if applied.containsMigration(migration) &&
			migration.RevisionVersion() != "" &&
			(!found || migration.Version > currentVersion) {
			current = migration.RevisionVersion()
			currentVersion = migration.Version
			found = true
		}
	}
	if found {
		return current, true
	}
	return current, fallbackSet
}

func maxRevisionVersion(revisions []MigrationRevision) int64 {
	var version int64
	for _, revision := range revisions {
		if revision.Version > version {
			version = revision.Version
		}
	}
	return version
}

type migrationIdentitySet struct {
	versions  map[int64]struct{}
	exactKeys map[string]struct{}
	// exact marks a set read from an Atlas revision table, whose rows record
	// each file's version string. There the string is the identity of a file
	// that carries one, and the numeric fallback of
	// [migrationIdentitySet.containsMigration] does not apply to it.
	exact bool
}

func newMigrationIdentitySet(versions []int64, revisions []MigrationRevision) migrationIdentitySet {
	set := migrationIdentitySet{
		versions:  versionSet(versions),
		exactKeys: make(map[string]struct{}, len(revisions)),
	}
	for _, revision := range revisions {
		if revision.State == RevisionStateApplied {
			set.exactKeys[revision.RevisionVersion()] = struct{}{}
		}
	}
	return set
}

func (s migrationIdentitySet) addMigration(migration *Migration) {
	s.versions[migration.Version] = struct{}{}
	s.exactKeys[migration.RevisionVersion()] = struct{}{}
}

func (s migrationIdentitySet) addVersionsWithKeys(versions []int64, keys []string) {
	for index, version := range versions {
		s.versions[version] = struct{}{}
		key := strconv.FormatInt(version, 10)
		if index < len(keys) {
			key = keys[index]
		}
		s.exactKeys[key] = struct{}{}
	}
}

func assumedAppliedVersionKey(versions []int64, keys []string, target int64) string {
	for index, version := range versions {
		if version != target {
			continue
		}
		if index < len(keys) {
			return keys[index]
		}
		break
	}
	return strconv.FormatInt(target, 10)
}

func (s migrationIdentitySet) containsMigration(migration *Migration) bool {
	if _, ok := s.exactKeys[migration.RevisionVersion()]; ok {
		return true
	}
	if migration.atlasRevisionVersionMapped {
		return false
	}
	// Without this, 1_a.sql added beside an applied 1R__rep.sql reads as
	// applied, since both run under the number 1, and it never runs.
	if s.exact && migration.hasAtlasRevisionVersion {
		return false
	}
	_, ok := s.versions[migration.Version]
	return ok
}

func (s migrationIdentitySet) revisionKeys() []string {
	return slices.Sorted(maps.Keys(s.exactKeys))
}

func firstDirtyRevision(revisions []MigrationRevision) *MigrationRevision {
	for _, revision := range revisions {
		if revision.State != RevisionStateApplied {
			revision.Dirty = true
			return &revision
		}
	}
	return nil
}

// MigrateUp migrates the database up to the latest version
func (m *Migrator) MigrateUp(ctx context.Context) error {
	return m.MigrateUpWithOptions(ctx, MigrateUpOptions{})
}

// MigrateUpWithOptions migrates up using an explicitly selected apply plan.
//
// One call executes the body of every migration it applies on one database
// session, pinned from the connection and discarded before the call returns,
// so session state a migration leaves, such as a PostgreSQL search_path or a
// temporary table, holds for the migrations after it in the call and for none
// in a later call. Revision bookkeeping names the revision table with its
// schema, so that state cannot move it. On SQLite the bodies run on the
// connection pool's sessions instead, and a dry run pins nothing. On a
// provider's connection that holds the migration lock the bodies run on the
// connection's own session, where the provider guards each commit, and what
// they leave there outlives the call.
func (m *Migrator) MigrateUpWithOptions(ctx context.Context, opts MigrateUpOptions) (err error) {
	if err := validateMigrateUpOptions(opts); err != nil {
		return err
	}
	observer := m.migrationObserver()
	attrs := m.operationAttributes(MigrationDirectionUp)
	if opts.TargetVersion > 0 {
		attrs = append(attrs, m.VersionAttribute("migration.requested_target_version", opts.TargetVersion))
	}
	if opts.Amount > 0 {
		attrs = append(attrs, attr("migration.requested_amount", opts.Amount))
	}
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.up", attrs...)
	defer func() { span.End(err) }()
	ctx = contextWithRootSpan(ctx, span)
	return m.withMigrationLock(ctx, "migrate up", func(ctx context.Context) error {
		return m.migrateUpLocked(ctx, opts)
	})
}

func validateMigrateUpOptions(opts MigrateUpOptions) error {
	if err := validateTargetVersion(opts.TargetVersion); err != nil {
		return err
	}
	if opts.TargetVersion > 0 && opts.Amount > 0 {
		return fmt.Errorf("target version and amount cannot both be set")
	}
	return nil
}

// validateTargetVersion refuses a version no migration can have. A caller
// that spells "unset" as -1 would otherwise roll back every migration.
func validateTargetVersion(version int64) error {
	if version < 0 {
		return fmt.Errorf("target version must be greater than or equal to zero")
	}
	return nil
}

// prepareUp refuses a directory the target cannot run before it changes
// anything, then initializes the revision table and checks for dirty state.
func (m *Migrator) prepareUp(ctx context.Context, opts MigrateUpOptions) error {
	if err := m.refuseRepeatableDirectory(); err != nil {
		return err
	}
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if !opts.AllowDirty {
		return m.failIfDirty(ctx)
	}
	return nil
}

func (m *Migrator) migrateUpLocked(ctx context.Context, opts MigrateUpOptions) error {
	if err := m.prepareUp(ctx, opts); err != nil {
		return err
	}

	migrations := m.migrationProvider.Migrations()
	if opts.TargetVersion > 0 && !hasMigrationVersion(migrations, opts.TargetVersion) {
		return fmt.Errorf("target version %d was not found in the migration provider", m.versionText(opts.TargetVersion))
	}

	revisions, err := m.upRevisions(ctx)
	if err != nil {
		return err
	}
	if opts.AllowDirty {
		if err := m.failIfUnownedDirtyRevision(revisions, migrations); err != nil {
			return err
		}
	}
	appliedMigrations := appliedRevisionVersions(revisions)
	appliedMigrations = m.effectiveAppliedVersionsFromRevisions(appliedMigrations, revisions)
	appliedIdentities := m.effectiveAppliedIdentitySetFromRevisions(appliedMigrations, revisions)
	appliedMigrations = mergeAppliedVersions(appliedMigrations, opts.AssumedAppliedVersions)
	appliedIdentities.addVersionsWithKeys(opts.AssumedAppliedVersions, opts.AssumedAppliedVersionKeys)
	currentVersion := maxAppliedVersion(appliedMigrations)
	currentVersionKey, currentVersionKeySet := m.upStartVersionKey(revisions, opts, currentVersion)

	reconcileChecksums, err := m.verifyBeforeApply(ctx, migrations)
	if err != nil {
		return err
	}

	migrationsToApply, err := m.selectUpMigrations(opts, migrations, appliedMigrations, appliedIdentities, currentVersion)
	if err != nil {
		return err
	}
	repeatables, repeatableWork, err := m.planRepeatables(
		ctx, opts, migrations, appliedMigrations, appliedIdentities, migrationsToApply,
	)
	if err != nil {
		return err
	}
	ctx, inputs, err := m.prepareMigrationInputs(ctx, migrationsToApply, MigrationDirectionUp)
	if err != nil {
		return err
	}
	plan := MigrationPlan{
		Inputs:               inputs,
		Direction:            MigrationDirectionUp,
		CurrentVersion:       currentVersion,
		CurrentVersionKey:    currentVersionKey,
		CurrentVersionKeySet: currentVersionKeySet,
		TargetVersion:        upTargetVersion(currentVersion, migrationsToApply),
		TargetVersionKey:     upTargetVersionKey(currentVersionKey, migrationsToApply),
		Versions:             migrationVersions(migrationsToApply),
		VersionKeys:          migrationVersionKeys(migrationsToApply),
		Repeatables:          repeatableWork,
	}
	if err := m.checkPlannedSQL(migrationsToApply, repeatables, repeatableWork); err != nil {
		return err
	}
	ctx, err = m.admitUpPlan(ctx, opts, plan, migrationsToApply)
	if err != nil {
		return err
	}
	if span := rootSpanFromContext(ctx); span != nil {
		span.SetAttributes(
			m.VersionAttribute("migration.current_version", currentVersion),
			m.VersionAttribute("migration.target_version", upTargetVersion(currentVersion, migrationsToApply)),
			attr("migration.pending_count", len(migrationsToApply)),
		)
	}

	if err := m.createRepeatableRecord(ctx, repeatableWork); err != nil {
		return err
	}

	m.logger.Info("Migrating up", "currentVersion", m.logVersion(currentVersion), "totalMigrations", len(migrations))
	checksDeferred, err := m.applyUpBatch(ctx, opts, migrationsToApply)
	if err != nil {
		return err
	}
	notifyChecksDeferredObserver(ctx, opts.ChecksDeferredObserver, checksDeferred)
	if reconcileChecksums {
		if err := m.reconcileAppliedMigrationChecksums(ctx, migrations); err != nil {
			return err
		}
	}
	if err := m.applyRepeatables(ctx, repeatables, repeatableWork); err != nil {
		return err
	}

	m.logger.Info("All migrations applied successfully")
	return nil
}

// applyUpBatch applies the selected versioned migrations. A failure the run
// rolled back is discarded from the revision table when opts asks for that.
func (m *Migrator) applyUpBatch(ctx context.Context, opts MigrateUpOptions, migrations []*Migration) ([]int64, error) {
	checksDeferred, err := m.applyUpMigrations(ctx, migrations)
	if err != nil && opts.DiscardRolledBackFailure {
		return checksDeferred, errors.Join(err, m.discardRolledBackFailure(ctx, err))
	}
	return checksDeferred, err
}

// upStartVersionKey is the key of the version an up run starts from: the
// newest revision row's, or the newest assumed version's when the caller's
// assumption reaches at least as high as the recorded history.
func (m *Migrator) upStartVersionKey(
	revisions []MigrationRevision,
	opts MigrateUpOptions,
	currentVersion int64,
) (string, bool) {
	if assumedCurrent := maxAppliedVersion(opts.AssumedAppliedVersions); assumedCurrent > 0 && assumedCurrent >= currentVersion {
		return assumedAppliedVersionKey(opts.AssumedAppliedVersions, opts.AssumedAppliedVersionKeys, assumedCurrent), true
	}
	return m.currentRevisionVersionKey(revisions)
}

// upSelection is what one selection pass decided: the migrations an up run
// applies, the pending migrations the execution order left behind, and the
// order that decided both.
type upSelection struct {
	apply     []*Migration
	skipped   []int64
	execOrder ExecOrder
}

// selectUpMigrations picks the migrations one up run applies: the pending set
// the execution order allows, narrowed by the target version and then by the
// amount, and refused outright where the bound cannot be honored. Narrowing
// and refusing stay beside the selection because each reads what the step
// before it produced, and the refusal is about what was selected rather than
// about the options.
func (m *Migrator) selectUpMigrations(
	opts MigrateUpOptions,
	migrations []*Migration,
	appliedMigrations []int64,
	appliedIdentities migrationIdentitySet,
	currentVersion int64,
) ([]*Migration, error) {
	selection, err := m.migrationsToApply(migrations, appliedMigrations, appliedIdentities, opts.TargetVersion)
	if err != nil {
		return nil, err
	}
	selection.apply = limitMigrationsToApply(selection.apply, opts.Amount)
	if err := refuseUnreachableTargetVersion(opts, m.versionText(opts.TargetVersion), m.versionText(currentVersion), selection); err != nil {
		return nil, err
	}
	return selection.apply, nil
}

// TargetVersionPassedError reports an up run bounded at a version the recorded
// history already sits above, with no pending migration left that reaches it.
type TargetVersionPassedError struct {
	// TargetVersion is the bound the caller asked the run to stop at.
	TargetVersion int64
	// CurrentVersion is the highest version the revision table records as
	// applied.
	CurrentVersion int64
	// currentVersionLabel names CurrentVersion as versionLabel names
	// TargetVersion.
	currentVersionLabel string
	// versionLabel names TargetVersion as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
}

// Error describes the target the run was given and the version the database
// already holds.
func (e *TargetVersionPassedError) Error() string {
	return fmt.Sprintf(
		"cannot migrate up to version %d: the database already records version %d",
		versionText{number: e.TargetVersion, label: e.versionLabel},
		versionText{number: e.CurrentVersion, label: e.currentVersionLabel},
	)
}

// TargetVersionSkippedError reports an up run bounded at a version the
// execution order leaves pending. The migration is in the directory and
// unapplied, and [ExecOrderLinearSkip] passes over it for sorting below the
// recorded version.
type TargetVersionSkippedError struct {
	// TargetVersion is the bound the caller asked the run to stop at.
	TargetVersion int64
	// CurrentVersion is the highest version the revision table records as
	// applied.
	CurrentVersion int64
	// currentVersionLabel names CurrentVersion as versionLabel names
	// TargetVersion.
	currentVersionLabel string
	// ExecOrder is the execution order that passed over the target.
	ExecOrder ExecOrder
	// versionLabel names TargetVersion as its file name spells it, for an Atlas
	// file whose version is not a number; empty otherwise.
	versionLabel string
}

// Error names the execution order that left the target pending, which is what
// a caller can act on: the same target is reachable under
// [ExecOrderNonLinear].
func (e *TargetVersionSkippedError) Error() string {
	return fmt.Sprintf(
		"cannot migrate up to version %d: execution order %s leaves it pending because it sorts below the recorded version %d",
		versionText{number: e.TargetVersion, label: e.versionLabel},
		e.ExecOrder,
		versionText{number: e.CurrentVersion, label: e.currentVersionLabel},
	)
}

// refuseUnreachableTargetVersion reports a bounded run that cannot arrive
// where it was sent. Without it the run selects nothing and exits 0, so an
// operator executing an approved plan is told a version was reached that the
// database never reached.
//
// The reason is read out of the selection rather than out of the recorded
// version alone. Both refusals describe a run that selected nothing while the
// history sits above the bound, and telling an operator the history moved past
// a version their directory still holds as pending sends them to look at the
// database instead of at the execution order.
func refuseUnreachableTargetVersion(opts MigrateUpOptions, target, current versionText, selection upSelection) error {
	if !opts.RefuseTargetVersionAlreadyPassed || opts.TargetVersion <= 0 {
		return nil
	}
	if len(selection.apply) > 0 || current.number <= opts.TargetVersion {
		return nil
	}
	if slices.Contains(selection.skipped, opts.TargetVersion) {
		return &TargetVersionSkippedError{
			TargetVersion:       opts.TargetVersion,
			versionLabel:        target.label,
			CurrentVersion:      current.number,
			currentVersionLabel: current.label,
			ExecOrder:           selection.execOrder,
		}
	}
	return &TargetVersionPassedError{
		TargetVersion:       opts.TargetVersion,
		versionLabel:        target.label,
		CurrentVersion:      current.number,
		currentVersionLabel: current.label,
	}
}

func hasMigrationVersion(migrations []*Migration, version int64) bool {
	for _, migration := range migrations {
		if migration.Version == version {
			return true
		}
	}
	return false
}

func limitMigrationsToApply(migrations []*Migration, amount uint64) []*Migration {
	if amount == 0 || amount >= uint64(len(migrations)) {
		return migrations
	}
	return migrations[:amount]
}

func mergeAppliedVersions(applied, assumed []int64) []int64 {
	if len(assumed) == 0 {
		return applied
	}
	merged := make([]int64, 0, len(applied)+len(assumed))
	seen := make(map[int64]struct{}, len(applied)+len(assumed))
	for _, version := range applied {
		if _, ok := seen[version]; ok {
			continue
		}
		seen[version] = struct{}{}
		merged = append(merged, version)
	}
	for _, version := range assumed {
		if _, ok := seen[version]; ok {
			continue
		}
		seen[version] = struct{}{}
		merged = append(merged, version)
	}
	slices.Sort(merged)
	return merged
}

func (m *Migrator) effectiveAppliedVersionsFromRevisions(
	applied []int64,
	revisions []MigrationRevision,
) []int64 {
	boundary := atlasRevisionBoundary(revisions)
	if boundary == 0 {
		return applied
	}

	implicit := migrationVersions(m.migrationsAtOrBelow(boundary))
	return mergeAppliedVersions(applied, implicit)
}

func (m *Migrator) effectiveAppliedIdentitySetFromRevisions(
	applied []int64,
	revisions []MigrationRevision,
) migrationIdentitySet {
	set := newMigrationIdentitySet(applied, revisions)
	set.exact = m.revisionTableFormat.isAtlas()
	boundary := atlasRevisionBoundary(revisions)
	if boundary == 0 {
		return set
	}
	for _, migration := range m.migrationsAtOrBelow(boundary) {
		set.addMigration(migration)
	}
	return set
}

func atlasRevisionBoundary(revisions []MigrationRevision) int64 {
	var boundary int64
	for _, revision := range revisions {
		if revision.State == RevisionStateApplied &&
			revision.AtlasType == AtlasRevisionTypeBaseline &&
			revision.Version > boundary {
			boundary = revision.Version
		}
	}
	return boundary
}

// MigrateDown migrates the database down to the previous version
func (m *Migrator) MigrateDown(ctx context.Context) (err error) {
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.down", m.operationAttributes(MigrationDirectionDown)...)
	defer func() { span.End(err) }()
	ctx = contextWithRootSpan(ctx, span)
	return m.withMigrationLock(ctx, "migrate down", func(ctx context.Context) error {
		return m.migrateDownLocked(ctx)
	})
}

func (m *Migrator) migrateDownLocked(ctx context.Context) error {
	// Initialize the migrations table
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if err := m.failIfDirty(ctx); err != nil {
		return err
	}

	targetVersion, err := m.getPreviousMigrationVersion(ctx)
	if err != nil {
		return fmt.Errorf("failed to get previous version: %w", err)
	}

	return m.migrateDownToLocked(ctx, targetVersion, nil)
}

// MigrateDownTo rolls back every applied migration above targetVersion, newest
// first. It never applies one: a target at or above the newest applied
// version changes nothing and returns nil.
//
// A target of 0 rolls back every applied migration. A target no migration
// carries is a boundary all the same: over the versions 1, 2 and 10, a target
// of 5 rolls back 10 and ends at version 2. A negative target is refused
// before anything changes.
//
// Two targets are refused because the versions between them and the current
// one are not recorded one by one: a target below an applied checkpoint,
// except 0, with a [*CheckpointRollbackError], and a target below an applied
// Atlas baseline that covers other migrations, with a
// [*BaselineRollbackError].
func (m *Migrator) MigrateDownTo(ctx context.Context, targetVersion int64) error {
	return m.MigrateDownToWithPreflight(ctx, targetVersion, nil)
}

// MigrateDownToWithPreflight is [Migrator.MigrateDownTo] that runs hook inside
// the migration advisory lock, before the first statement. A nil hook is
// equivalent to [Migrator.MigrateDownTo].
func (m *Migrator) MigrateDownToWithPreflight(ctx context.Context, targetVersion int64, hook PreMigrationHook) (err error) {
	if err := validateTargetVersion(targetVersion); err != nil {
		return err
	}
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.down", append(m.operationAttributes(MigrationDirectionDown),
		m.VersionAttribute("migration.requested_target_version", targetVersion))...)
	defer func() { span.End(err) }()
	ctx = contextWithRootSpan(ctx, span)
	return m.withMigrationLock(ctx, "migrate down", func(ctx context.Context) error {
		return m.migrateDownToLocked(ctx, targetVersion, hook)
	})
}

func (m *Migrator) migrateDownToLocked(ctx context.Context, targetVersion int64, hook PreMigrationHook) error {
	// Initialize the migrations table
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if err := m.failIfDirty(ctx); err != nil {
		return err
	}

	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}
	appliedMigrations := appliedRevisionVersions(revisions)
	currentVersion := maxAppliedVersion(appliedMigrations)

	// Skip if already at or below target version (shouldn't happen)
	if targetVersion >= currentVersion {
		m.logger.Info("Already at or below target version", "targetVersion", m.logVersion(targetVersion), "currentVersion", m.logVersion(currentVersion))
		return nil
	}
	if err := m.repeatableRollbackRefusal(ctx); err != nil {
		return err
	}

	if boundary := checkpointRollbackBoundary(m.migrationProvider.Migrations(), appliedMigrations, targetVersion); boundary > 0 {
		return &CheckpointRollbackError{
			TargetVersion:     targetVersion,
			CheckpointVersion: boundary,
			versionLabel:      m.versionText(targetVersion).label,
			checkpointLabel:   m.versionText(boundary).label,
		}
	}
	if err := m.refuseRollbackBelowBaseline(revisions, targetVersion); err != nil {
		return err
	}

	migrations := m.migrationProvider.Migrations()
	migrationMap := migrationsByVersion(migrations)
	reconcileChecksums, err := m.verifyBeforeApply(ctx, migrations)
	if err != nil {
		return err
	}
	migrationsToRollback, err := migrationsToRollback(migrationMap, appliedMigrations, targetVersion)
	if err != nil {
		return err
	}
	if err := m.validateDownMigrations(ctx, migrationsToRollback); err != nil {
		return err
	}
	ctx, inputs, err := m.prepareMigrationInputs(ctx, migrationsToRollback, MigrationDirectionDown)
	if err != nil {
		return err
	}
	if err := runPreMigrationHook(ctx, hook, m.downPlan(
		inputs, currentVersion, downTargetVersion(appliedMigrations, targetVersion), migrationVersions(migrationsToRollback),
	)); err != nil {
		return err
	}
	if span := rootSpanFromContext(ctx); span != nil {
		span.SetAttributes(
			m.VersionAttribute("migration.current_version", currentVersion),
			m.VersionAttribute("migration.target_version", downTargetVersion(appliedMigrations, targetVersion)),
			attr("migration.pending_count", len(migrationsToRollback)),
		)
	}

	m.logger.Info("Migrating down", "targetVersion", m.logVersion(targetVersion), "currentVersion", m.logVersion(currentVersion), "totalMigrations", len(m.migrationProvider.Migrations()))

	// The bodies run on one session the run pins and discards afterwards, as
	// an up run's do: a setting a down file changes holds for the files after
	// it, and reaches no later run and no other caller of the pool.
	var checksDeferred []int64
	err = m.withRunSession(ctx, func(run *Migrator) error {
		// Built from the run's migrator, which names the schema the history
		// lives in, so a file that moves name resolution, such as MySQL's USE,
		// cannot send the next file's delete to another database's table.
		// Rebound once: the version is bound as a parameter.
		deleteSQL := sqlutil.Rebind(run.conn.Info().Dialect, run.deleteMigrationSQL())
		for index, migration := range migrationsToRollback {
			deferred, err := run.rollbackMigration(ctx, migration, deleteSQL, index)
			if err != nil {
				return err
			}
			if deferred {
				checksDeferred = append(checksDeferred, migration.Version)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	m.reportDeferredDownChecks(checksDeferred)
	if reconcileChecksums {
		if err := m.reconcileAppliedMigrationChecksums(ctx, migrations); err != nil {
			return err
		}
	}

	m.logger.Info("All migrations rolled back successfully")
	return nil
}

// MigrateTo migrates the database to targetVersion, up or down, and changes
// nothing when the database is at that version.
//
// The target has to name a state the call can reach. Above the current
// version it is a migration the provider holds, as
// [Migrator.MigrateUpWithOptions] requires of a target version. Below it, it
// is an applied migration, or 0, which rolls back every applied migration as
// [Migrator.MigrateDownTo] does. Any other target is refused before anything
// changes, a negative one included.
//
// A provider with repeatable migrations is refused with a
// [*RepeatableMigrationsUnsupportedError].
func (m *Migrator) MigrateTo(ctx context.Context, targetVersion int64) (err error) {
	if err := validateTargetVersion(targetVersion); err != nil {
		return err
	}
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.to", append(m.operationAttributes(""),
		m.VersionAttribute("migration.requested_target_version", targetVersion))...)
	defer func() { span.End(err) }()
	ctx = contextWithRootSpan(ctx, span)
	return m.withMigrationLock(ctx, "migrate to", func(ctx context.Context) error {
		return m.migrateToLocked(ctx, targetVersion)
	})
}

func (m *Migrator) migrateToLocked(ctx context.Context, targetVersion int64) error {
	if len(m.providerRepeatables()) > 0 {
		return &RepeatableMigrationsUnsupportedError{
			Reason: "MigrateTo moves between versions only; run MigrateUpWithOptions, which executes repeatable " +
				"migrations after the versioned ones, and roll back with MigrateDownTo",
		}
	}
	// Initialize the migrations table
	if err := m.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize migrations table: %w", err)
	}
	if err := m.failIfDirty(ctx); err != nil {
		return err
	}

	revisions, err := m.GetRevisions(ctx)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}
	appliedMigrations := appliedRevisionVersions(revisions)
	currentVersion := maxAppliedVersion(appliedMigrations)

	if targetVersion == currentVersion {
		m.logger.Info("Already at target version", "version", m.logVersion(targetVersion))
		return nil
	}

	if targetVersion > currentVersion {
		return m.migrateUpLocked(ctx, MigrateUpOptions{
			TargetVersion: targetVersion, RefuseTargetVersionAlreadyPassed: true,
		})
	}

	// Asked before the applied versions are, which hold none of the versions a
	// baseline covers.
	if err := m.refuseRollbackBelowBaseline(revisions, targetVersion); err != nil {
		return err
	}
	if targetVersion > 0 && !slices.Contains(appliedMigrations, targetVersion) {
		return fmt.Errorf("target version %d is below current version %d but is not applied", m.versionText(targetVersion), m.versionText(currentVersion))
	}

	// Migrate down to target version
	return m.migrateDownToLocked(ctx, targetVersion, nil)
}

// MigrationProvider returns the migration provider
func (m *Migrator) MigrationProvider() MigrationProvider {
	return m.migrationProvider
}

func notifyMigrationPlanObserver(ctx context.Context, observer MigrationPlanObserver, plan MigrationPlan) {
	if observer == nil {
		return
	}
	plan.Versions = slices.Clone(plan.Versions)
	plan.VersionKeys = slices.Clone(plan.VersionKeys)
	plan.Repeatables = slices.Clone(plan.Repeatables)
	plan.Inputs = cloneMigrationInputs(plan.Inputs)
	observer(ctx, plan)
}

func notifyChecksDeferredObserver(ctx context.Context, observer ChecksDeferredObserver, versions []int64) {
	if observer == nil || len(versions) == 0 {
		return
	}
	observer(ctx, slices.Clone(versions))
}

// admitUpPlan runs everything that may refuse a selected up plan before any
// of it executes, in this order: the observer sees the plan, the guard decides
// whether it may run at all, the transaction modes are validated, and the
// pre-migration hook runs last. The observer comes first so that it still
// records a plan the steps after it refuse. After the hook, it reads the
// constraints the hook let through as added back, and returns ctx carrying
// them ([Migrator.admitAddedBack]).
func (m *Migrator) admitUpPlan(
	ctx context.Context,
	opts MigrateUpOptions,
	plan MigrationPlan,
	migrations []*Migration,
) (context.Context, error) {
	notifyMigrationPlanObserver(ctx, opts.PlanObserver, plan)
	if err := runMigrationPlanGuard(ctx, opts.PlanGuard, plan); err != nil {
		return ctx, err
	}
	if err := m.validateUpTransactionMode(ctx, migrations); err != nil {
		return ctx, err
	}
	if err := runPreMigrationHook(ctx, opts.Preflight, plan); err != nil {
		return ctx, err
	}
	return m.admitAddedBack(ctx, opts, migrations)
}

func runMigrationPlanGuard(ctx context.Context, guard MigrationPlanGuard, plan MigrationPlan) error {
	if guard == nil {
		return nil
	}
	plan.Versions = slices.Clone(plan.Versions)
	plan.VersionKeys = slices.Clone(plan.VersionKeys)
	plan.Repeatables = slices.Clone(plan.Repeatables)
	plan.Inputs = cloneMigrationInputs(plan.Inputs)
	return guard(ctx, plan)
}

// runPreMigrationHook runs hook over a plan that changes something: one that
// applies a versioned migration, or runs a repeatable one, which changes the
// schema as much.
func runPreMigrationHook(ctx context.Context, hook PreMigrationHook, plan MigrationPlan) error {
	if hook == nil || len(plan.Versions) == 0 && len(plan.Repeatables) == 0 {
		return nil
	}
	plan.Versions = slices.Clone(plan.Versions)
	plan.VersionKeys = slices.Clone(plan.VersionKeys)
	plan.Repeatables = slices.Clone(plan.Repeatables)
	plan.Inputs = cloneMigrationInputs(plan.Inputs)
	return hook(ctx, plan)
}

func migrationVersions(migrations []*Migration) []int64 {
	versions := make([]int64, 0, len(migrations))
	for _, migration := range migrations {
		versions = append(versions, migration.Version)
	}
	return versions
}

func migrationVersionKeys(migrations []*Migration) []string {
	keys := make([]string, 0, len(migrations))
	for _, migration := range migrations {
		keys = append(keys, migration.RevisionVersion())
	}
	return keys
}

func maxMigrationVersion(migrations []*Migration) int64 {
	var maxVersion int64
	for _, migration := range migrations {
		if migration.Version > maxVersion {
			maxVersion = migration.Version
		}
	}
	return maxVersion
}

// downPlan is the plan of a rollback from current to target that undoes the
// migrations at versions, with the version keys beside each number that an up
// plan carries too.
func (m *Migrator) downPlan(inputs []MigrationInput, current, target int64, versions []int64) MigrationPlan {
	keys := make([]string, len(versions))
	for i, version := range versions {
		keys[i] = m.planVersionKey(version)
	}
	currentKey := m.planVersionKey(current)
	return MigrationPlan{
		Inputs:               inputs,
		Direction:            MigrationDirectionDown,
		CurrentVersion:       current,
		CurrentVersionKey:    currentKey,
		CurrentVersionKeySet: currentKey != "",
		TargetVersion:        target,
		TargetVersionKey:     m.planVersionKey(target),
		Versions:             versions,
		VersionKeys:          keys,
	}
}

// planVersionKey is the version key of the migration at version, as a plan
// and the revision table spell it: empty for version 0, which names none, the
// revision version of the file that carries version, and the label of a
// version no file carries.
func (m *Migrator) planVersionKey(version int64) string {
	if version == 0 {
		return ""
	}
	if migration := m.migrationByVersion(version); migration != nil {
		return migration.RevisionVersion()
	}
	return m.VersionLabel(version)
}

func upTargetVersion(currentVersion int64, migrations []*Migration) int64 {
	return max(currentVersion, maxMigrationVersion(migrations))
}

func upTargetVersionKey(currentVersionKey string, migrations []*Migration) string {
	if len(migrations) == 0 {
		return currentVersionKey
	}
	return migrations[len(migrations)-1].RevisionVersion()
}

func downTargetVersion(applied []int64, targetVersion int64) int64 {
	var finalVersion int64
	for _, version := range applied {
		if version <= targetVersion && version > finalVersion {
			finalVersion = version
		}
	}
	return finalVersion
}

// applyUpMigrations executes the run and returns the versions whose
// pre-migration checks were parsed and statically validated but not evaluated
// against the database. That list is empty outside a dry run.
func (m *Migrator) applyUpMigrations(ctx context.Context, migrations []*Migration) ([]int64, error) {
	if err := m.reportMisplacedDirectives(migrations, MigrationDirectionUp); err != nil {
		return nil, err
	}
	switch m.txMode {
	case MigrationTxModeAll:
		return m.applyUpMigrationsInSingleTransaction(ctx, migrations)
	default:
		return m.applyUpMigrationsPerFile(ctx, migrations)
	}
}

// reportMisplacedDirectives warns about every directive line the run recognized
// and did not honor because of where it sits, and about a line that begins with
// the checkpoint directive and was read as a comment.
//
// It runs once per direction per run, on the execution path, so a dry run
// reports the same finding a real apply would -- the operator who is about to
// discover that `txmode none` did nothing is the one running `--dry-run` first.
// A migration whose directives are all honored produces nothing, which keeps a
// clean run silent on stderr the way Atlas is.
func (m *Migrator) reportMisplacedDirectives(migrations []*Migration, direction MigrationDirection) error {
	dialect := m.connectionDialect()
	for _, migration := range migrations {
		source, sourcePath := migration.UpSQL, migration.upSourcePath
		if direction == MigrationDirectionDown {
			source, sourcePath = migration.DownSQL, migration.downSourcePath
		}
		if comment := migration.checkpointComment; direction == MigrationDirectionUp && comment.line > 0 {
			m.logger.Warn(
				"A line that begins with the checkpoint directive was read as a comment, so the file is not a checkpoint",
				"version", m.logVersion(migration.Version),
				"file", migrationTxModeSourceName(sourcePath, migration.Description),
				"line", comment.line,
				"text", comment.text,
				"remedy", "if the file is a checkpoint, write nothing or one word after "+atlasCheckpointDirective,
			)
		}
		for line, key := range migrationfile.UnknownDirectiveKeys(source, dialect) {
			m.logger.Warn("Unknown +ptah directive key",
				"file", migrationTxModeSourceName(sourcePath, migration.Description), "line", line, "key", key,
			)
		}
		for _, misplaced := range migrationfile.MisplacedDirectives(source, dialect) {
			if misplaced.Err != nil {
				// Reported as the run's refusal by the toolkit's tx-mode
				// parsing, which names the line too. Warning about it here as
				// well would print the same line twice on a run that is about
				// to abort.
				continue
			}
			m.logger.Warn(
				"Migration directive was not honored because of where it appears in the file",
				"version", m.logVersion(migration.Version),
				"direction", string(direction),
				"file", migrationTxModeSourceName(sourcePath, migration.Description),
				"line", misplaced.Line,
				"directive", misplaced.Text,
				"remedy", misplaced.Remedy,
			)
		}
	}
	return nil
}

// applyUpMigrationsPerFile runs each migration in the mode it resolves to, every
// body on the one session [Migrator.withRunSession] pins for the run.
func (m *Migrator) applyUpMigrationsPerFile(ctx context.Context, migrations []*Migration) ([]int64, error) {
	if len(migrations) == 0 {
		return nil, nil
	}
	var checksDeferred []int64
	err := m.withRunSession(ctx, func(run *Migrator) error {
		var err error
		checksDeferred, err = run.applyUpMigrationsInRun(ctx, migrations)
		return err
	})
	if err != nil {
		return nil, err
	}
	return checksDeferred, nil
}

func (m *Migrator) applyUpMigrationsInRun(ctx context.Context, migrations []*Migration) ([]int64, error) {
	var checksDeferred []int64
	// The loop index is the migration's position in the RUN, which is what
	// decides whether its checks observe apply state — see
	// [Migrator.deferPreMigrationChecks].
	for i, migration := range migrations {
		txMode, err := m.resolveUpMigrationTxMode(migration)
		if err != nil {
			return nil, err
		}
		restoreResidue, err := m.captureRetryResidue(ctx, migration, txMode)
		if err != nil {
			return nil, err
		}
		m.logMigrationEvent(ctx, "up", migration, MigrationLogStarted, nil)
		deferred, err := m.applyUpMigrationObserved(ctx, migration, txMode, i == 0)
		if err != nil && m.replaysWithoutATransaction(migration, m.refusedInItsTransaction(migration, txMode, err)) {
			deferred, err = m.replayAgainWithoutATransaction(ctx, migration, err, restoreResidue, i == 0)
		}
		if err != nil {
			m.logMigrationEvent(ctx, "up", migration, MigrationLogFailed, err)
			return nil, err
		}
		// Before the postconditions, because the entry says what the database
		// holds: the body ran and its revision is recorded, and a check that
		// does not hold afterwards does not take that back.
		m.logMigrationEvent(ctx, "up", migration, MigrationLogApplied, nil)
		// After the body and its revision, so a failure is a statement about a
		// migration that applied.
		postDeferred, err := m.runPostMigrationChecks(ctx, migration, MigrationDirectionUp)
		if err != nil {
			return nil, err
		}
		if deferred || postDeferred {
			checksDeferred = append(checksDeferred, migration.Version)
		}
	}

	return checksDeferred, nil
}

// replayAgainWithoutATransaction runs migration's up body a second time,
// without a transaction, after the server refused a statement of its first
// run for running inside one; see [Migrator.replaysWithoutATransaction]. It
// first puts back with restore what the first run left that its rollback did
// not undo, so the second run starts where the first one did. A failure to
// put it back is returned with refusal, and the body does not run again.
func (m *Migrator) replayAgainWithoutATransaction(
	ctx context.Context,
	migration *Migration,
	refusal error,
	restore func(context.Context) error,
	observesApplyState bool,
) (bool, error) {
	if err := restore(ctx); err != nil {
		return false, errors.Join(refusal, fmt.Errorf(
			"put back what the refused run of migration %d left before running it again: %w",
			m.versionText(migration.Version), err))
	}
	m.logger.Info("Replaying migration again without a transaction, as the server refused it in one",
		"version", m.logVersion(migration.Version), "reason", refusal.Error())
	return m.applyUpMigrationObserved(ctx, migration, MigrationTxModeNone, observesApplyState)
}

// upSQLTexts is what the batch about to run in one transaction will execute,
// which is what decides whether that transaction needs foreign-key enforcement
// suspended for a table rebuild.
func upSQLTexts(migrations []*Migration) []string {
	texts := make([]string, 0, len(migrations))
	for _, migration := range migrations {
		texts = append(texts, migration.UpSQL)
	}
	return texts
}

func (m *Migrator) applyUpMigrationsInSingleTransaction(ctx context.Context, migrations []*Migration) ([]int64, error) {
	if len(migrations) == 0 {
		return nil, nil
	}
	// The batch runs on a session the run pins and discards afterwards, so a
	// setting a migration changes, which outlives the transaction's commit,
	// reaches no other caller of the pool. What a rollback leaves can depend on
	// what the server says of the session, and only a pinned session can be
	// asked. An engine that keeps the pool's sessions runs the batch on them;
	// see migratorext.Services.PoolSessions.
	if m.runSession == nil && !m.conn.Writer().IsDryRun() && !m.services().PoolSessions {
		var checksDeferred []int64
		err := m.withRunSession(ctx, func(run *Migrator) error {
			var err error
			checksDeferred, err = run.applyUpMigrationsInSingleTransaction(ctx, migrations)
			return err
		})
		return checksDeferred, err
	}
	if err := m.validateUpTransactionMode(ctx, migrations); err != nil {
		return nil, err
	}
	checksDeferred, err := m.runBatchPreMigrationChecks(ctx, migrations)
	if err != nil {
		return nil, err
	}

	// Every revision row this batch touches is decided before the transaction
	// opens: once it holds the only connection of a single-connection pool, a
	// read would deadlock. See [Migrator.planUpRetry].
	plans := make(map[string]upRetryPlan, len(migrations))
	for _, migration := range migrations {
		plan, err := m.planUpRetry(ctx, migration)
		if err != nil {
			return nil, err
		}
		// Same reason the plans are read here: the probe queries the catalog, so
		// it has to run before the batch transaction takes the connection. See
		// [Migrator.refuseUpOverUnsafeIndex].
		if err := m.refuseUpOverUnsafeIndex(ctx, migration, plan.resumeFrom, MigrationTxModeAll, ownTransactionRun{}); err != nil {
			return nil, err
		}
		plans[migration.RevisionVersion()] = plan
	}

	// One batch is one outcome: every migration in it applies or none does, so
	// the log opens an entry for each before the transaction starts and settles
	// all of them together. Recording a migration applied when a later one rolls
	// the whole transaction back would describe a database that never existed.
	//
	// The starts are written here rather than as each migration is reached
	// because the log writes on the pool: once the batch transaction holds the
	// write lock, SQLite refuses a second writer with SQLITE_BUSY and every
	// entry after the first would be lost.
	started := slices.Clone(migrations)
	m.logBatchStart(ctx, started)

	body := m.bodyConnection()
	tx, err := sqliterebuild.BeginTransactionForAnySQL(ctx, body, upSQLTexts(migrations))
	if err != nil {
		failure := fmt.Errorf("failed to begin tx-mode all transaction: %w", err)
		m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
		return nil, failure
	}
	txConn := body.WithExecutor(tx)
	transaction, err := m.markTransaction(ctx, body, txConn)
	if err != nil {
		failure := fmt.Errorf("failed to begin tx-mode all transaction: %w", errors.Join(err, tx.Rollback()))
		m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
		return nil, failure
	}
	if err := m.runTransactionSQL(ctx, txConn, "after_begin", m.afterBegin); err != nil {
		failure := errors.Join(err, tx.Rollback())
		m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
		return nil, failure
	}
	startedAt := make(map[string]time.Time, len(migrations))
	for index, migration := range migrations {
		key := migration.RevisionVersion()
		startedAt[key] = time.Now()
		plan := plans[key]
		migrationCtx := m.withTransactionWatch(withMigrationResume(ctx, plan.resumeFrom), transaction, migration.UpSQL)
		if err := m.applyUpMigrationInBatch(migrationCtx, txConn, tx, migration, startedAt[key]); err != nil {
			evidence := m.batchRollbackEvidence(migrationCtx, transaction, migrations[:index], plans, migration, err, bodyStopped)
			err = migrationFailureAfterRollback(migration.Version, err, tx.Rollback(), tx)
			if m.batchLeftStatements(ctx, evidence) {
				err = &rollbackLeftUnknownFailure{err: err}
			}
			recorded := m.recordRolledBackBatchFailure(ctx, migration, startedAt[key], err, plan)
			m.logBatchOutcome(ctx, started, MigrationLogFailed, recorded)
			return nil, recorded
		}
		if err := m.recordAppliedMigrationOn(ctx, txConn, migration, startedAt[key], plan); err != nil {
			_ = tx.Rollback()
			failure := fmt.Errorf(
				"failed to record migration %d in tx-mode all transaction: %w", m.versionText(migration.Version), err)
			m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
			return nil, failure
		}
	}
	last := migrations[len(migrations)-1]
	if err := m.runTransactionSQL(ctx, txConn, "before_commit", m.beforeCommit); err != nil {
		failure := errors.Join(err, tx.Rollback())
		m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
		return nil, failure
	}
	lastKey := last.RevisionVersion()
	// Read ahead of the commit, for the reason the per-file transaction reads it
	// there. A failed commit that left statements in place needs the row the
	// other failed commit does not: the history says nothing of them otherwise.
	lastCtx := withMigrationResume(ctx, plans[lastKey].resumeFrom)
	evidence := m.batchRollbackEvidence(lastCtx, transaction, migrations[:len(migrations)-1], plans, last, nil, bodyFinished)
	if err := m.commitMigrationTransaction(tx, last.body(MigrationDirectionUp)); err != nil {
		commitFailure := fmt.Errorf("failed to commit tx-mode all transaction: %w", err)
		failure := error(newFailedMigrationError(last, commitFailure))
		if m.batchLeftStatements(ctx, evidence) {
			failure = m.recordRolledBackBatchFailure(ctx, last, startedAt[lastKey], &rollbackLeftUnknownFailure{err: commitFailure}, plans[lastKey])
		}
		m.logBatchOutcome(ctx, started, MigrationLogFailed, failure)
		return nil, failure
	}
	m.logBatchOutcome(ctx, started, MigrationLogApplied, nil)
	m.logger.Info("Applied migrations in one transaction", "count", len(migrations))
	return checksDeferred, nil
}

// applyUpMigrationInBatch applies one migration of a batch in the batch's
// transaction, then gives the transaction's connection back the settings the
// migration changed, so the next migration in the batch runs under the
// settings the batch began with; see [sessionSettingsResetter].
func (m *Migrator) applyUpMigrationInBatch(
	ctx context.Context,
	txConn *dbschema.DatabaseConnection,
	tx catalog.SchemaTransaction,
	migration *Migration,
	startedAt time.Time,
) error {
	if err := m.applyUpMigrationInExistingTransaction(ctx, txConn, migration, startedAt); err != nil {
		return err
	}
	return resetSessionSettings(ctx, tx)
}

// logBatchStart opens a log entry for every migration the batch will attempt.
func (m *Migrator) logBatchStart(ctx context.Context, started []*Migration) {
	for _, migration := range started {
		m.logMigrationEvent(ctx, "up", migration, MigrationLogStarted, nil)
	}
}

// logBatchOutcome records the same outcome for every migration the batch
// started, because one transaction gives them one.
func (m *Migrator) logBatchOutcome(
	ctx context.Context,
	started []*Migration,
	state MigrationLogState,
	failure error,
) {
	for _, migration := range started {
		m.logMigrationEvent(ctx, "up", migration, state, failure)
	}
}

// runBatchPreMigrationChecks evaluates pre-migration checks for a tx-mode all
// run under the same rule as every other up path.
//
// It evaluates checks only in a dry run. A real batch never reaches here with
// a check to run, because [Migrator.rejectChecksUnderTxModeAll] refuses a
// checked directory before any migration is examined; a dry run is exempt from
// that refusal, because it opens no batch transaction whose uncommitted state a
// check could miss. What a real batch does reach here with is a check the run
// skips, which that refusal lets through, so it warns of each check of kind
// [CheckKindRoundedValues] the run skips, as [Migrator.runPreMigrationChecks]
// does on every other up path.
func (m *Migrator) runBatchPreMigrationChecks(ctx context.Context, migrations []*Migration) ([]int64, error) {
	if !m.conn.Writer().IsDryRun() {
		for _, migration := range migrations {
			m.warnWaivedChecks(ctx, migration, MigrationDirectionUp)
		}
		return nil, nil
	}
	var checksDeferred []int64
	for i, migration := range migrations {
		deferred, err := m.runPreMigrationChecks(ctx, migration, MigrationDirectionUp, i == 0)
		if err != nil {
			return nil, err
		}
		if deferred {
			checksDeferred = append(checksDeferred, migration.Version)
		}
	}
	return checksDeferred, nil
}

func (m *Migrator) validateUpTransactionMode(ctx context.Context, migrations []*Migration) error {
	if err := m.validateUpBodies(ctx, migrations); err != nil {
		return err
	}
	return m.validateVersionedUpModes(ctx, migrations)
}

// validateUpBodies enforces the same checks on versioned and repeatable SQL.
// The latter runs after all versioned work, so a workload drop must take
// into account everything that runs before it.
func (m *Migrator) validateUpBodies(ctx context.Context, migrations []*Migration) error {
	if err := m.refuseUnsplittableMigrations(ctx, migrations, MigrationDirectionUp); err != nil {
		return err
	}
	if err := m.refuseDefinersTheAccountCannotName(ctx, migrations, MigrationDirectionUp); err != nil {
		return err
	}
	if err := m.refuseMaskedSecrets(migrations, MigrationDirectionUp); err != nil {
		return err
	}
	if err := m.refuseUnsetCollectionValues(ctx, migrations, MigrationDirectionUp); err != nil {
		return err
	}
	if err := m.refuseWorkloadDropsThatOrphan(ctx, migrations, MigrationDirectionUp); err != nil {
		return err
	}
	return nil
}

func (m *Migrator) validateVersionedUpModes(ctx context.Context, migrations []*Migration) error {
	if err := m.refuseUpPlacements(migrations); err != nil {
		return err
	}
	if err := m.validateOwnTransactions(migrations, MigrationDirectionUp); err != nil {
		return err
	}
	resolvedTimeouts := make(map[*Migration]migrationfile.Timeouts, len(migrations))
	for _, migration := range migrations {
		timeouts, err := m.effectiveUpTimeouts(migration)
		if err != nil {
			return err
		}
		resolvedTimeouts[migration] = timeouts
	}
	if len(migrations) > 0 && m.txMode != MigrationTxModeAll {
		if _, err := m.resolveUpMigrationTxMode(migrations[0]); err != nil {
			return err
		}
	}

	if m.txMode != MigrationTxModeAll {
		for _, migration := range migrations {
			if err := m.refuseTimeoutsTheTargetCannotCarry(migration, resolvedTimeouts[migration]); err != nil {
				return err
			}
		}
		return m.refuseUpWhatFilesRefuse(ctx, migrations)
	}
	if err := m.validateTxModeAllDialect(); err != nil {
		return err
	}
	for _, migration := range migrations {
		if _, err := m.resolveUpMigrationTxMode(migration); err != nil {
			return err
		}
		if !resolvedTimeouts[migration].IsZero() {
			return fmt.Errorf(
				"migration %d declares timeouts, which cannot run with tx-mode all: "+
					"%s", m.versionText(migration.Version), txModeAllTimeoutAdvice)
		}
		if err := m.rejectChecksUnderTxModeAll(migration, MigrationDirectionUp); err != nil {
			return err
		}
	}
	return m.refuseUpWhatFilesRefuse(ctx, migrations)
}

// refuseUpWhatFilesRefuse applies [Migrator.refuseWhatAFileRefuses] to every
// migration of an up run, in run order and in the mode each resolves to. It
// comes after every other refusal of [Migrator.validateUpTransactionMode], so
// under tx-mode all a batch refusal of a later file, such as a declared
// timeout, is reported before the transaction control of an earlier one. A
// migration whose mode does not resolve is left to the step that runs it,
// which reports why.
func (m *Migrator) refuseUpWhatFilesRefuse(ctx context.Context, migrations []*Migration) error {
	for _, migration := range migrations {
		mode, err := m.resolveUpMigrationTxMode(migration)
		if err != nil {
			continue
		}
		if err := m.refuseWhatAFileRefuses(ctx, migration, MigrationDirectionUp, mode); err != nil {
			return err
		}
	}
	return nil
}

func (m *Migrator) effectiveUpTimeouts(migration *Migration) (migrationfile.Timeouts, error) {
	timeouts, err := migration.upTimeoutsForDialect(m.connectionDialect())
	if err != nil {
		return migrationfile.Timeouts{}, fmt.Errorf(
			"migration %d has invalid timeout directives: %w",
			m.versionText(migration.Version),
			err,
		)
	}
	return mergeMigrationTimeouts(m.defaultTimeouts, timeouts), nil
}

// effectiveTimeouts resolves the timeouts that bound a migration's statements
// in one direction.
func (m *Migrator) effectiveTimeouts(migration *Migration, direction MigrationDirection) (migrationfile.Timeouts, error) {
	if direction == MigrationDirectionDown {
		return m.effectiveDownTimeouts(migration)
	}
	return m.effectiveUpTimeouts(migration)
}

func (m *Migrator) effectiveDownTimeouts(migration *Migration) (migrationfile.Timeouts, error) {
	timeouts, err := migration.downTimeoutsForDialect(m.connectionDialect())
	if err != nil {
		return migrationfile.Timeouts{}, fmt.Errorf(
			"migration %d has invalid timeout directives: %w",
			m.versionText(migration.Version),
			err,
		)
	}
	return mergeMigrationTimeouts(m.defaultTimeouts, timeouts), nil
}

// validateTxModeAllDialect refuses --tx-mode all where the target cannot roll
// a schema change back as a unit.
//
// The decision is capability.TransactionalDDL rather than a second list of
// dialect names beside the one timeouts used. MySQL, MariaDB and ClickHouse
// commit DDL implicitly, so a failed migration leaves whatever ran before it --
// that is the engine, and the message says so rather than reporting an
// unexplained "not supported" (stokaro/ptah#1713).
func (m *Migrator) validateTxModeAllDialect() error {
	if m.conn.Info().Capabilities.Has(capability.TransactionalDDL) {
		return nil
	}
	return fmt.Errorf(
		"tx-mode all is not supported for dialect %q: this target commits schema changes as they run, "+
			"so a failed migration cannot be rolled back as a unit",
		m.conn.Info().Dialect)
}

func (m *Migrator) applyUpMigrationObserved(
	ctx context.Context,
	migration *Migration,
	txMode MigrationTxMode,
	observesApplyState bool,
) (checksDeferred bool, err error) {
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.apply", m.migrationAttributes(MigrationDirectionUp, migration)...)
	startedAt := time.Now()
	defer func() {
		duration := time.Since(startedAt)
		span.End(err)
		metricAttrs := m.migrationMetricAttributes(MigrationDirectionUp, migration)
		observer.RecordDuration(ctx, "ptah_migration_duration_seconds", duration, metricAttrs...)
		if err != nil {
			observer.AddCounter(ctx, "ptah_migrations_failed_total", 1, metricAttrs...)
			return
		}
		observer.AddCounter(ctx, "ptah_migrations_applied_total", 1, metricAttrs...)
	}()

	m.logger.Info("Applying migration", "version", m.logVersion(migration.Version), "description", migration.Description)
	own, err := m.upTransactionRun(ctx, migration, txMode)
	if err != nil {
		return false, err
	}
	txMode = own.mode
	plan, err := m.planUpRetry(ctx, migration)
	if err != nil {
		return false, own.describeUnknownOutcome(err, migration, m.migrationStatementCount(migration.body(MigrationDirectionUp)))
	}
	if err := m.refusePartlyCommittedRerun(ctx, migration, own, plan); err != nil {
		return false, err
	}
	if plan.resumeFrom <= 1 {
		checksDeferred, err = m.runPreMigrationChecks(ctx, migration, MigrationDirectionUp, observesApplyState)
		if err != nil {
			return false, err
		}
	}
	// A resumed attempt evaluates no precondition, and its value-loss checks
	// still read the rows of a conversion it has yet to run, under the lock.
	ctx, err = m.withValueLossGuard(ctx, migration, MigrationDirectionUp)
	if err != nil {
		return false, err
	}
	if plan.resumeFrom > 1 {
		m.logger.Info(
			"Skipping pre-migration checks for partially applied migration",
			"version", m.logVersion(migration.Version),
			"resumeFromStatement", plan.resumeFrom,
		)
	}
	// Read-only, and before the revision row is touched: a refusal has to leave
	// whatever an earlier attempt recorded exactly as it found it. See
	// [Migrator.refuseUpOverUnsafeIndex].
	if err := m.refuseUpOverUnsafeIndex(ctx, migration, plan.resumeFrom, txMode, own); err != nil {
		return false, err
	}
	if !own.blocks.Empty() {
		return checksDeferred, m.applyUpMigrationOwnTransactions(ctx, migration, startedAt, plan, own)
	}
	if txMode == MigrationTxModeNone {
		return checksDeferred, m.applyUpMigrationNoTransaction(ctx, migration, startedAt, plan)
	}
	if usesTransactionalProgressWitness(m.connectionDialect(), txMode) && !m.conn.Writer().IsDryRun() {
		ctx = withMigrationResume(ctx, plan.resumeFrom)
		return checksDeferred, m.applyUpMigrationTransactionalWithPlan(ctx, migration, startedAt, plan)
	}
	if err := m.recordPendingMigrationRevisionOn(ctx, m.conn, migration, startedAt, plan); err != nil {
		return false, fmt.Errorf("failed to record pending migration %d: %w", m.versionText(migration.Version), err)
	}
	if plan.resumeFrom > 1 {
		m.logger.Info(
			"Resuming migration after a partially applied attempt",
			"version", m.logVersion(migration.Version),
			"resumeFromStatement", plan.resumeFrom,
		)
	}
	ctx = withMigrationResume(ctx, plan.resumeFrom)
	return checksDeferred, m.applyUpMigrationTransactional(ctx, migration, startedAt)
}

// runPreMigrationChecks evaluates a migration's pre-migration assertions before
// any revision bookkeeping exists for it, and is the only place the up paths
// run them.
//
// Ordering is load-bearing. Checks are read-only reads of committed
// pre-migration state, so running them before the pending-revision insert means
// a failed check leaves the revision table byte-identical: the migration was
// never started, rather than started and marked dirty. Recording the failure
// instead would still cost the Atlas-compatible surface a flag it does not
// have: `ptah-compat migrate apply` registers no --skip-checks (Atlas has none
// either), so a check failure that recorded a dirty row would force every
// subsequent apply through --allow-dirty even after the data that tripped the
// check was fixed. (It would not wedge outright — that flag reuses the dirty
// row instead of failing on a re-insert — but a gate that
// leaves nothing behind needs no recovery at all.) Atlas itself writes no row
// when its checks fail, and the retry simply works (#956).
// observesApplyState says whether this migration observes the state a real
// apply would evaluate its assertions against — true for the first migration
// executed in the run, and always true outside a dry run. When it is false the
// assertions are not evaluated, and the migration's version is reported back as
// deferred so the run can say so out loud. See
// [Migrator.deferPreMigrationChecks]; [Migrator.refuseInvalidChecks] judged
// their text before the run began.
// observesApplyState travels as a parameter rather than as a Migrator field on
// purpose: every With* builder copies the Migrator by value, so a field would
// leak one run's position into every derived migrator.
func (m *Migrator) runPreMigrationChecks( //revive:disable-line:flag-parameter see above: a field would leak across derived migrators
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
	observesApplyState bool,
) (bool, error) {
	m.warnWaivedChecks(ctx, migration, direction)
	if m.deferPreMigrationChecks(observesApplyState) {
		return m.declaresChecksInPhase(migration, direction, CheckPhaseBefore)
	}
	if err := m.runMigrationChecks(ctx, m.conn, migration, direction, CheckPhaseBefore); err != nil {
		return false, fmt.Errorf("pre-migration check failed for migration %d: %w", m.versionText(migration.Version), err)
	}
	return false, nil
}

func (m *Migrator) applyUpMigrationInExistingTransaction(
	ctx context.Context,
	txConn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
) error {
	scoped := *m
	m.logger.Info("Applying migration in tx-mode all", "version", m.logVersion(migration.Version), "description", migration.Description)
	// Pre-migration checks are rejected under tx-mode all by
	// validateUpTransactionMode, because a check on the pool connection cannot
	// observe earlier batched migrations' uncommitted changes and would evaluate
	// against stale state. Nothing to run here.
	timeouts, err := m.effectiveUpTimeouts(migration)
	if err != nil {
		return err
	}
	restoreTimeouts, err := m.applyTimeoutsWithRestore(ctx, txConn, timeouts, timeoutScopeTransaction)
	if err != nil {
		return fmt.Errorf("failed to apply timeouts for migration %d: %w", m.versionText(migration.Version), err)
	}
	executionCtx := scoped.withPostgresIndexObservation(ctx, txConn)
	executionCtx = withStatementBound(executionCtx, txConn, timeouts)
	addedBack, err := m.readAddedBack(ctx, txConn, migration)
	if err != nil {
		err = m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
		return err
	}
	if err := migration.executeUp(executionCtx, txConn, migrationExecutionTransactional); err != nil {
		err = m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
		return fmt.Errorf("failed to apply migration %d: %w", m.versionText(migration.Version), err)
	}
	if err := m.restoreTimeouts(ctx, migration.Version, restoreTimeouts); err != nil {
		return err
	}
	if err := addedBack.verify(ctx, txConn); err != nil {
		return err
	}
	if err := scoped.refuseUpCompletionOverUnsafeIndex(ctx, txConn, migration); err != nil {
		return err
	}
	m.logger.Info("Applied migration in tx-mode all", "version", m.logVersion(migration.Version), "description", migration.Description)
	return nil
}

func (m *Migrator) recordRolledBackBatchFailure(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	failure error,
	plan upRetryPlan,
) error {
	ctx = withMigrationResume(ctx, plan.resumeFrom)
	if beginErr := m.recordPendingMigrationRevisionOn(ctx, m.conn, migration, startedAt, plan); beginErr != nil {
		return fmt.Errorf("%w; additionally failed to record pending migration %d after tx-mode all rollback: %w",
			newFailedMigrationError(migration, failure), m.versionText(migration.Version), beginErr)
	}
	return m.failMigrationWithDirtyStateWithMode(
		ctx,
		migration,
		startedAt,
		failure,
		"",
		MigrationTxModeAll,
		MigrationDirectionUp,
	)
}

// recordAppliedMigrationOn writes migration's revision row on conn after its
// body ran, as tx-mode all does inside the batch transaction.
func (m *Migrator) recordAppliedMigrationOn(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	plan.recordsAfterBody = true
	if err := m.recordPendingMigrationRevisionOn(ctx, conn, migration, startedAt, plan); err != nil {
		return fmt.Errorf("failed to record pending migration %d: %w", m.versionText(migration.Version), err)
	}
	if err := m.completeMigrationRevisionOn(ctx, conn, migration, startedAt); err != nil {
		return fmt.Errorf("failed to record migration %d: %w", m.versionText(migration.Version), err)
	}
	return nil
}

func (m *Migrator) applyUpMigrationTransactional(ctx context.Context, migration *Migration, startedAt time.Time) error {
	return m.applyUpMigrationTransactionalOnSession(ctx, migration, startedAt)
}

func (m *Migrator) applyUpMigrationTransactionalWithPlan(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	return m.withTransactionalMigrationSession(
		ctx,
		migration,
		MigrationDirectionUp,
		func(scoped *Migrator) error {
			if err := scoped.recordPendingMigrationRevisionOn(ctx, scoped.conn, migration, startedAt, plan); err != nil {
				return fmt.Errorf("failed to record pending migration %d: %w", m.versionText(migration.Version), err)
			}
			if plan.resumeFrom > 1 {
				scoped.logger.Info(
					"Resuming migration after a partially applied attempt",
					"version", m.logVersion(migration.Version),
					"resumeFromStatement", plan.resumeFrom,
				)
			}
			return scoped.applyUpMigrationTransactionalOnSession(ctx, migration, startedAt)
		},
	)
}

func (m *Migrator) applyUpMigrationTransactionalOnSession(ctx context.Context, migration *Migration, startedAt time.Time) error {
	timeouts, err := m.effectiveUpTimeouts(migration)
	if err != nil {
		return err
	}
	// Read in the transaction before the body runs and checked in it after,
	// so a constraint that came back elsewhere rolls the body back.
	var addedBack addedBackCheck
	return m.runTransactionalMigration(ctx, migration, startedAt, transactionMigration{
		direction: MigrationDirectionUp, timeouts: timeouts,
		execute: func(ctx context.Context, conn *dbschema.DatabaseConnection, mode migrationExecutionMode) error {
			var err error
			if addedBack, err = m.readAddedBack(ctx, conn, migration); err != nil {
				return err
			}
			return migration.executeUp(ctx, conn, mode)
		},
		verify: func(scoped *Migrator, ctx context.Context, conn *dbschema.DatabaseConnection, migration *Migration) error {
			if err := addedBack.verify(ctx, conn); err != nil {
				return err
			}
			return scoped.refuseUpCompletionOverUnsafeIndex(ctx, conn, migration)
		},
		record: func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
			return m.completeMigrationRevisionOn(ctx, conn, migration, startedAt)
		},
		bodyFailure: "failed to apply migration", verifyFailure: "failed to verify migration",
		recordFailure: "failed to record migration", success: "Applied migration",
	})
}

func (m *Migrator) withTransactionalMigrationSession(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
	use func(*Migrator) error,
) error {
	return m.withBodySession(ctx, func(conn *dbschema.DatabaseConnection) error {
		scoped := *m
		scoped.conn = conn
		if scoped.migrationsSchema == "" {
			scoped.migrationsSchema = scoped.connectionMetadataSchema()
		}
		if err := scoped.refuseMySQLTemporaryMetadataShadow(ctx); err != nil {
			return err
		}
		if err := scoped.restoreNoTransactionSessionPrefix(
			ctx,
			migration,
			direction,
			migrationResumeFrom(ctx),
		); err != nil {
			return fmt.Errorf("failed to restore session state for migration %d: %w", m.versionText(migration.Version), err)
		}
		if err := scoped.requireTransactionalTargetEngines(ctx); err != nil {
			return err
		}
		if err := scoped.requireTransactionalTargetIsolation(ctx, migration, direction); err != nil {
			return err
		}
		return use(&scoped)
	})
}

// commitMigrationTransaction attempts cleanup after a failed commit. Provider
// transactions may remain active after a lost RPC. Cleanup preserves the commit
// error and does not turn a possibly committed transaction into a rolled-back
// one: some SQL writers return nil when asked to roll back a closed handle.
//
// body is the body whose statements the run document counts beside a failed
// commit.
func (m *Migrator) commitMigrationTransaction(tx catalog.SchemaTransaction, body migrationsplit.Body) error {
	if err := tx.Commit(); err != nil {
		return errors.Join(&failedCommitError{statements: m.migrationStatementCount(body), err: err}, tx.Rollback())
	}
	return nil
}

// failedCommitError is the failure of a commit, so the run document can tell it
// from a failed statement and read the code the server answered it with, which a
// rollback's failure beside it must not replace. It adds nothing to the message.
type failedCommitError struct {
	statements int
	err        error
}

func (e *failedCommitError) Error() string { return e.err.Error() }

func (e *failedCommitError) Unwrap() error { return e.err }

type migrationTransactionRolledBackError struct {
	version int64
	cause   error
}

func (e *migrationTransactionRolledBackError) Error() string {
	return e.cause.Error()
}

func (e *migrationTransactionRolledBackError) Unwrap() error {
	return e.cause
}

func migrationFailureAfterRollback(version int64, failure, rollbackErr error, tx catalog.SchemaTransaction) error {
	if rollbackErr != nil && !cancellationEndedTheTransaction(failure, rollbackErr, tx) {
		return fmt.Errorf("%w; additionally failed to roll back migration transaction: %w", failure, rollbackErr)
	}
	return &migrationTransactionRolledBackError{version: version, cause: failure}
}

// migrationFailureAfterCommit marks a failed commit as a rolled-back migration
// when the transaction's owner confirms that the commit rolled the transaction
// back (see [catalog.CommitRollback]). The failure is then recorded as a
// migration that applied nothing, as a rollback after a failed statement is,
// instead of keeping the mark of a statement whose outcome is unknown.
// Explicit uncertainty in the failure, which the cleanup rollback joins to it,
// keeps the mark.
func migrationFailureAfterCommit(version int64, failure error, tx catalog.SchemaTransaction) error {
	evidence, ok := tx.(catalog.CommitRollback)
	if !ok || !evidence.RolledBackAtCommit() || errors.Is(failure, ptaherr.ErrOutcomeUnknown) {
		return failure
	}
	return &migrationTransactionRolledBackError{version: version, cause: failure}
}

// cancellationEndedTheTransaction reports whether a failed rollback still
// leaves the migration transaction rolled back.
//
// Cancellation is evidence only when the transaction's owner confirms that
// its begin context ended the transaction. A canceled statement or provider
// RPC can leave the transaction alive. Explicit uncertainty overrides this
// evidence, and implicit-commit progress is handled separately by the caller.
func cancellationEndedTheTransaction(failure, rollbackErr error, tx catalog.SchemaTransaction) bool {
	evidence, ok := tx.(catalog.CancellationRollback)
	return ok && evidence.RolledBackByCancellation() &&
		!errors.Is(failure, ptaherr.ErrOutcomeUnknown) && !errors.Is(rollbackErr, ptaherr.ErrOutcomeUnknown)
}

func migrationTransactionRollbackVersion(err error) (int64, bool) {
	var target *migrationTransactionRolledBackError
	if !errors.As(err, &target) {
		return 0, false
	}
	return target.version, true
}

func (m *Migrator) applyUpMigrationNoTransaction(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	plan upRetryPlan,
) error {
	timeouts, err := m.effectiveUpTimeouts(migration)
	if err != nil {
		return err
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		boundedCtx, restoreTimeouts, err := scoped.applySessionTimeouts(ctx, migration, timeouts)
		if err != nil {
			return err
		}
		if err := scoped.restoreNoTransactionSessionPrefix(
			ctx,
			migration,
			MigrationDirectionUp,
			plan.resumeFrom,
		); err != nil {
			failure := fmt.Errorf("failed to restore session state for migration %d: %w", m.versionText(migration.Version), err)
			return scoped.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, failure)
		}
		if err := scoped.recordPendingMigrationRevisionOn(ctx, scoped.conn, migration, startedAt, plan); err != nil {
			failure := fmt.Errorf("failed to record pending migration %d: %w", m.versionText(migration.Version), err)
			return scoped.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, failure)
		}
		if plan.resumeFrom > 1 {
			scoped.logger.Info(
				"Resuming migration after a partially applied attempt",
				"version", m.logVersion(migration.Version),
				"resumeFromStatement", plan.resumeFrom,
			)
		}
		executionCtx := withMigrationResume(boundedCtx, plan.resumeFrom)
		return scoped.applyUpMigrationNoTransactionOnSession(executionCtx, migration, startedAt, restoreTimeouts)
	})
}

func (m *Migrator) applyUpMigrationNoTransactionOnSession(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	restoreTimeouts restoreTimeoutsFunc,
) error {
	executionConn := m.noTransactionConnection()
	// Pre-migration checks already ran in runPreMigrationChecks, before this
	// migration had any revision row.
	ledger := m.newStatementLedger(migration, startedAt, MigrationDirectionUp)
	executionCtx := m.withRecordedStatementProgress(ctx, ledger, migration, startedAt, MigrationDirectionUp)
	executionCtx = m.withPostgresIndexObservation(executionCtx, executionConn)
	if err := ledger.close(ctx, migration.executeUp(executionCtx, executionConn, migrationExecutionNoTransaction)); err != nil {
		failure := m.failMigrationWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			err,
			fmt.Sprintf("failed to apply migration %d", m.versionText(migration.Version)),
			MigrationTxModeNone,
			MigrationDirectionUp,
		)
		return m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, failure)
	}
	if err := m.restoreTimeouts(ctx, migration.Version, restoreTimeouts); err != nil {
		// Every statement committed before the session's timeouts could not
		// be put back, so a retry has none of them to run again.
		committed := &committedProgressFailure{err: err, applied: m.migrationStatementCount(migration.body(MigrationDirectionUp))}
		return m.failMigrationWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			committed,
			"",
			MigrationTxModeNone,
			MigrationDirectionUp,
		)
	}
	if err := m.refuseUpCompletionOverUnsafeIndex(ctx, executionConn, migration); err != nil {
		return m.failMigrationWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			completedMigrationIndexObservationError(migration, m.connectionDialect(), MigrationDirectionUp, err),
			fmt.Sprintf("failed to verify migration %d", m.versionText(migration.Version)),
			MigrationTxModeNone,
			MigrationDirectionUp,
		)
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	if err := m.completeMigrationRevision(recordCtx, migration, startedAt); err != nil {
		return fmt.Errorf("failed to record migration %d: %w", m.versionText(migration.Version), err)
	}
	m.logger.Info("Applied non-transactional migration", "version", m.logVersion(migration.Version), "description", migration.Description)
	return nil
}

// rollbackMigration rolls one migration back and reports whether its
// postconditions were deferred rather than evaluated.
func (m *Migrator) rollbackMigration(
	ctx context.Context,
	migration *Migration,
	deleteSQL string,
	index int,
) (bool, error) {
	// The rollback is the reason this log exists: it deletes the revision row,
	// so without a record here a database that was on this version yesterday
	// reads exactly like one that never reached it.
	m.logMigrationEvent(ctx, "down", migration, MigrationLogStarted, nil)
	if err := m.rollbackMigrationObserved(ctx, migration, deleteSQL, index); err != nil {
		m.logMigrationEvent(ctx, "down", migration, MigrationLogFailed, err)
		return false, err
	}
	m.logMigrationEvent(ctx, "down", migration, MigrationLogRolledBack, nil)
	// Outside the observed span on purpose: the rollback ran and is recorded,
	// and a postcondition that does not hold must not turn that into a
	// rollback the metrics report as failed.
	return m.runPostMigrationChecks(ctx, migration, MigrationDirectionDown)
}

// reportDeferredDownChecks says which rollbacks' postconditions a dry run
// validated but did not evaluate.
//
// The down path has no options struct to hand an observer, so the report goes
// to the run's logger rather than to a caller. What must not happen is
// silence: a preview that answered fewer questions than it was asked, and said
// so on the up path only, tells an operator the rollback was previewed in full
// (stokaro/ptah#3405).
func (m *Migrator) reportDeferredDownChecks(versions []int64) {
	if len(versions) == 0 {
		return
	}
	m.logger.Warn(
		"Deferred post-migration checks: a dry run does not produce the state they assert on",
		"versions", m.logVersions(versions),
	)
}

func (m *Migrator) rollbackMigrationObserved(ctx context.Context, migration *Migration, deleteSQL string, index int) (err error) {
	observer := m.migrationObserver()
	ctx, span := observer.StartSpan(ctx, "ptah.migrate.rollback", m.migrationAttributes(MigrationDirectionDown, migration)...)
	startedAt := time.Now()
	defer func() {
		duration := time.Since(startedAt)
		span.End(err)
		metricAttrs := m.migrationMetricAttributes(MigrationDirectionDown, migration)
		observer.RecordDuration(ctx, "ptah_migration_duration_seconds", duration, metricAttrs...)
		if err != nil {
			observer.AddCounter(ctx, "ptah_migrations_failed_total", 1, metricAttrs...)
			return
		}
		observer.AddCounter(ctx, "ptah_migrations_rolled_back_total", 1, metricAttrs...)
	}()

	m.logger.Info("Rolling back migration", "version", m.logVersion(migration.Version), "description", migration.Description)
	// A check in the down body runs before the rollback, for the same reason
	// one in the up body runs before the migration: it is a precondition, and
	// the statement it guards is about to run. Until this existed the directive
	// was parsed by nothing and the rollback simply proceeded
	// (stokaro/ptah#1715).
	deferred, err := m.runPreMigrationChecks(ctx, migration, MigrationDirectionDown, index == 0)
	if err != nil {
		return err
	}
	if deferred {
		m.logger.Warn("Deferred pre-migration checks because a dry run leaves earlier rollbacks unapplied", "version", m.logVersion(migration.Version))
	}
	ctx, err = m.withValueLossGuard(ctx, migration, MigrationDirectionDown)
	if err != nil {
		return err
	}
	txMode, err := m.resolveDownMigrationTxMode(migration)
	if err != nil {
		return err
	}
	// A down file of a directory whose runner wraps no file runs the way that
	// runner sends it, as its up file does; see [WithOwnTransactions].
	own, err := m.ownTransactionMode(migration, txMode, MigrationDirectionDown)
	if err != nil {
		return err
	}
	if err := m.refuseBodyForItsMode(migration, MigrationDirectionDown, own); err != nil {
		return err
	}
	if !own.blocks.Empty() {
		return m.rollbackMigrationOwnTransactions(ctx, migration, startedAt, deleteSQL, own)
	}
	txMode = own.mode
	if txMode == MigrationTxModeNone {
		return m.rollbackMigrationNoTransaction(ctx, migration, startedAt, deleteSQL)
	}
	usesWitness := usesTransactionalProgressWitness(m.connectionDialect(), txMode)
	if usesWitness {
		if err := m.requireTransactionalTargetEngines(ctx); err != nil {
			return err
		}
		if err := m.requireTransactionalTargetIsolation(ctx, migration, MigrationDirectionDown); err != nil {
			return err
		}
	}
	if !usesWitness || m.conn.Writer().IsDryRun() {
		if err := m.beginRollbackRevision(ctx, migration, startedAt); err != nil {
			return fmt.Errorf("failed to record pending rollback %d: %w", m.versionText(migration.Version), err)
		}
	}
	return m.rollbackMigrationTransactional(ctx, migration, startedAt, deleteSQL)
}

func (m *Migrator) operationAttributes(direction MigrationDirection) []ObservationAttribute {
	attrs := []ObservationAttribute{
		attr("db.system", m.connectionDialect()),
	}
	if direction != "" {
		attrs = append(attrs, attr("migration.direction", string(direction)))
	}
	return attrs
}

func (m *Migrator) migrationAttributes(direction MigrationDirection, migration *Migration) []ObservationAttribute {
	return []ObservationAttribute{
		attr("db.system", m.connectionDialect()),
		attr("migration.direction", string(direction)),
		m.VersionAttribute("migration.version", migration.Version),
		attr("migration.description", migration.Description),
	}
}

func (m *Migrator) migrationMetricAttributes(direction MigrationDirection, migration *Migration) []ObservationAttribute {
	return []ObservationAttribute{
		attr("db.system", m.connectionDialect()),
		attr("migration.direction", string(direction)),
		m.VersionAttribute("migration.version", migration.Version),
	}
}

func (m *Migrator) rollbackMigrationTransactional(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	deleteSQL string,
) error {
	if usesTransactionalProgressWitness(m.connectionDialect(), MigrationTxModeFile) && !m.conn.Writer().IsDryRun() {
		return m.withTransactionalMigrationSession(
			ctx,
			migration,
			MigrationDirectionDown,
			func(scoped *Migrator) error {
				if err := scoped.beginRollbackRevision(ctx, migration, startedAt); err != nil {
					return fmt.Errorf("failed to record pending rollback %d: %w", m.versionText(migration.Version), err)
				}
				return scoped.rollbackMigrationTransactionalOnSession(ctx, migration, startedAt, deleteSQL)
			},
		)
	}
	// What a rollback leaves can depend on what the server says of the body's
	// session, and only a pinned session can be asked.
	if m.services().RollbackSurvivors != nil && !m.conn.Writer().IsDryRun() {
		return m.withBodySession(ctx, func(session *dbschema.DatabaseConnection) error {
			return m.inRunSession(session).rollbackMigrationTransactionalOnSession(ctx, migration, startedAt, deleteSQL)
		})
	}
	return m.rollbackMigrationTransactionalOnSession(ctx, migration, startedAt, deleteSQL)
}

func (m *Migrator) rollbackMigrationTransactionalOnSession(ctx context.Context, migration *Migration, startedAt time.Time, deleteSQL string) error {
	timeouts, err := m.effectiveDownTimeouts(migration)
	if err != nil {
		return err
	}
	return m.runTransactionalMigration(ctx, migration, startedAt, transactionMigration{
		direction: MigrationDirectionDown, timeouts: timeouts, execute: migration.executeDown,
		verify: (*Migrator).refuseRollbackCompletionOverUnsafeIndexOn,
		record: func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
			return m.deleteMigrationRevisionOn(ctx, conn, migration, deleteSQL)
		},
		bodyFailure: "failed to revert migration", verifyFailure: "failed to verify rollback of migration",
		recordFailure: "failed to record migration reversion", success: "Rolled back migration",
	})
}

func (m *Migrator) rollbackMigrationNoTransaction(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	deleteSQL string,
) error {
	timeouts, err := m.effectiveDownTimeouts(migration)
	if err != nil {
		return err
	}
	return m.withNoTransactionSession(ctx, func(scoped *Migrator) error {
		boundedCtx, restoreTimeouts, err := scoped.applySessionTimeouts(ctx, migration, timeouts)
		if err != nil {
			return err
		}
		if err := scoped.beginRollbackRevision(ctx, migration, startedAt); err != nil {
			failure := fmt.Errorf("failed to record pending rollback %d: %w", m.versionText(migration.Version), err)
			return scoped.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, failure)
		}
		return scoped.rollbackMigrationNoTransactionOnSession(boundedCtx, migration, startedAt, deleteSQL, restoreTimeouts)
	})
}

func (m *Migrator) rollbackMigrationNoTransactionOnSession(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	deleteSQL string,
	restoreTimeouts restoreTimeoutsFunc,
) error {
	executionConn := m.noTransactionConnection()
	m.startPostgresIndexObservation()
	ledger := m.newStatementLedger(migration, startedAt, MigrationDirectionDown)
	executionCtx := m.withRecordedStatementProgress(ctx, ledger, migration, startedAt, MigrationDirectionDown)
	executionCtx = m.withPostgresIndexObservation(executionCtx, executionConn)
	if err := ledger.close(ctx, migration.executeDown(executionCtx, executionConn, migrationExecutionNoTransaction)); err != nil {
		failure := m.failRollbackWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			err,
			fmt.Sprintf("failed to revert migration %d", m.versionText(migration.Version)),
			MigrationTxModeNone,
		)
		return m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, failure)
	}
	if err := m.restoreTimeouts(ctx, migration.Version, restoreTimeouts); err != nil {
		// Every down statement committed before the session's timeouts could
		// not be put back. The error names no statement, and a count of zero
		// would say that the migration is still applied.
		committed := &committedProgressFailure{err: err, applied: m.migrationStatementCount(migration.body(MigrationDirectionDown))}
		return m.failRollbackWithDirtyStateWithMode(ctx, migration, startedAt, committed, "", MigrationTxModeNone)
	}
	if err := m.refuseRollbackCompletionOverUnsafeIndexOn(ctx, executionConn, migration); err != nil {
		return m.failRollbackWithDirtyStateWithMode(
			ctx,
			migration,
			startedAt,
			completedMigrationIndexObservationError(migration, m.connectionDialect(), MigrationDirectionDown, err),
			fmt.Sprintf("failed to verify rollback of migration %d", m.versionText(migration.Version)),
			MigrationTxModeNone,
		)
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	if err := m.deleteMigrationRevisionOn(recordCtx, m.conn, migration, deleteSQL); err != nil {
		return fmt.Errorf("failed to record migration reversion %d: %w", m.versionText(migration.Version), err)
	}
	m.logger.Info("Rolled back non-transactional migration", "version", m.logVersion(migration.Version), "description", migration.Description)
	return nil
}

// failRollbackWithDirtyStateWithMode records a failed rollback as dirty state.
// Ptah keeps the Atlas revision-table schema compatible but does not hide a
// partially applied rollback behind a clean row.
func (m *Migrator) failRollbackWithDirtyStateWithMode(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	failure error,
	prefix string,
	txMode MigrationTxMode,
) error {
	return m.failMigrationWithDirtyStateWithMode(
		ctx,
		migration,
		startedAt,
		failure,
		prefix,
		txMode,
		MigrationDirectionDown,
	)
}

// FailedMigrationError names the migration a failed run stopped at.
//
// It adds nothing to the message: Error returns the text of Err. A caller reads
// it with [errors.As] to learn which migration failed without parsing the
// message. When a statement of that migration is what failed, a
// [MigrationExecutionError] is further down the chain.
//
// [NewRunResult] reads it to fill [RunResult.Failure]. A failure that names no
// migration, such as a lock that could not be taken, carries none.
type FailedMigrationError struct {
	// Version is the version of the migration that failed.
	Version int64
	// VersionKey is that migration's exact revision identity,
	// [Migration.RevisionVersion], spelled as [RunFailure.VersionKey] spells
	// it.
	VersionKey string
	// Err is the failure.
	Err error
}

// Error returns the text of e.Err.
func (e *FailedMigrationError) Error() string { return e.Err.Error() }

// Unwrap returns e.Err.
func (e *FailedMigrationError) Unwrap() error { return e.Err }

// newFailedMigrationError names migration as the one failure belongs to.
func newFailedMigrationError(migration *Migration, failure error) *FailedMigrationError {
	return &FailedMigrationError{Version: migration.Version, VersionKey: migration.RevisionVersion(), Err: failure}
}

func (m *Migrator) failMigrationWithDirtyStateWithMode(
	ctx context.Context,
	migration *Migration,
	startedAt time.Time,
	failure error,
	prefix string,
	txMode MigrationTxMode,
	direction MigrationDirection,
) error {
	revisionErr := m.failMigrationRevisionWithMode(ctx, migration, startedAt, failure, txMode, direction)
	failure = newFailedMigrationError(migration, failure)
	if revisionErr != nil {
		if prefix == "" {
			return fmt.Errorf("%w; additionally failed to record dirty migration state: %w", failure, revisionErr)
		}
		return fmt.Errorf("%s: %w; additionally failed to record dirty migration state: %w", prefix, failure, revisionErr)
	}
	if prefix == "" {
		return failure
	}
	return fmt.Errorf("%s: %w", prefix, failure)
}

// migrationsToApply decides which pending migrations an up run may apply under
// the execution order in force, up to targetVersion.
//
// It reports what it left behind as well as what it chose. A caller that has to
// explain why a version was not applied cannot tell an out-of-order migration
// the order declined from one the recorded history covers, and deriving the
// skipped set a second time from the pending list is how one verdict becomes
// two that disagree.
func (m *Migrator) migrationsToApply(
	migrations []*Migration,
	applied []int64,
	appliedIdentities migrationIdentitySet,
	targetVersion int64,
) (upSelection, error) {
	currentVersion := maxAppliedVersion(applied)
	bootstrap := checkpointBootstrap(migrations, applied, targetVersion)
	floor := checkpointFloor(migrations, applied, bootstrap)
	pendingMigrationList := pendingMigrationsFloored(migrations, appliedIdentities, bootstrap, floor, targetVersion)
	pendingVersions := migrationVersions(pendingMigrationList)
	// Two comparisons, one verdict. The numeric one asks whether a pending
	// version sorts below the mark; the source one asks whether the tool this
	// directory belongs to would call the same file out of order. They
	// disagree on real directories, so both are asked and the exemption is
	// applied to the union rather than to either half — see
	// [Migrator.WithSourceVersions].
	ordered := outOfOrderMigrationVersions(pendingVersions, currentVersion)
	if m.readsAtlasRevisionOrder(migrations) {
		ordered = migrationVersions(atlasRevisionOutOfOrder(migrations, pendingMigrationList, appliedIdentities))
	}
	outOfOrderVersions := outOfOrderExempt(
		mergeOutOfOrderVersions(
			ordered,
			outOfOrderSourceVersions(
				pendingVersions,
				applied,
				appliedIdentities.revisionKeys(),
				m.sourceVersions,
			),
		),
		m.outOfOrderExempt,
	)
	execOrder := normalizeExecOrder(m.execOrder)

	if execOrder == ExecOrderLinear && len(outOfOrderVersions) > 0 {
		err := newOutOfOrderSourceError(currentVersion, outOfOrderVersions, m.sourceVersions)
		err.labels = m.numberlessLabels()
		if currentSource, ok := m.retiredCurrentSourceVersion(currentVersion, applied, appliedIdentities); ok {
			err.currentSourceVersion = currentSource
			err.currentSourceVersionSet = true
		}
		return upSelection{}, err
	}

	selection := upSelection{
		apply:     make([]*Migration, 0, len(pendingMigrationList)),
		execOrder: execOrder,
	}
	var currentLabel any
	if execOrder == ExecOrderLinearSkip && len(outOfOrderVersions) > 0 {
		currentLabel = m.currentSourceVersionLabel(currentVersion, applied, appliedIdentities)
	}
	for _, migration := range pendingMigrationList {
		// linear-skip leaves unapplied exactly what linear refuses, so it reads
		// the verdict computed above instead of re-deriving it. Re-deriving is
		// what let a converted directory skip nothing under linear-skip while
		// linear refused, and execute a migration the source tool leaves
		// pending.
		if execOrder == ExecOrderLinearSkip && slices.Contains(outOfOrderVersions, migration.Version) {
			m.logger.Warn("Skipping out-of-order migration",
				"version", m.logVersion(migration.Version),
				"currentVersion", currentLabel,
			)
			selection.skipped = append(selection.skipped, migration.Version)
			continue
		}
		selection.apply = append(selection.apply, migration)
	}

	return selection, nil
}

// checkpointBootstrap returns the newest checkpoint the migrator runs to
// bootstrap a fresh database, or nil. A checkpoint only bootstraps a database
// with no applied migrations; an already-migrated database never runs one.
func checkpointBootstrap(migrations []*Migration, applied []int64, targetVersion int64) *Migration {
	if len(applied) != 0 {
		return nil
	}
	var best *Migration
	for _, migration := range migrations {
		if !migration.IsCheckpoint {
			continue
		}
		if targetVersion > 0 && migration.Version > targetVersion {
			continue
		}
		if best == nil || migration.Version > best.Version {
			best = migration
		}
	}
	return best
}

// checkpointFloor returns the version below which migrations are squashed by a
// checkpoint and must not be applied individually: the bootstrap checkpoint's
// version on a fresh database, otherwise the highest applied checkpoint's
// version (0 when no checkpoint applies).
func checkpointFloor(migrations []*Migration, applied []int64, bootstrap *Migration) int64 {
	if bootstrap != nil {
		return bootstrap.Version
	}
	appliedSet := versionSet(applied)
	var floor int64
	for _, migration := range migrations {
		if !migration.IsCheckpoint {
			continue
		}
		if _, ok := appliedSet[migration.Version]; ok && migration.Version > floor {
			floor = migration.Version
		}
	}
	return floor
}

// checkpointRunnable reports whether a migration is eligible to run given the
// checkpoint bootstrap decision. Only the bootstrap checkpoint runs; other
// checkpoints never do, and ordinary migrations below the squash floor are
// covered by the checkpoint and skipped.
func checkpointRunnable(migration, bootstrap *Migration, floor int64) bool {
	if migration.IsCheckpoint {
		return migration == bootstrap
	}
	return migration.Version >= floor
}

// checkpointRollbackBoundary returns the applied checkpoint version that blocks
// a rollback to targetVersion, or 0 when the rollback is allowed. A checkpoint
// squashes the history below its version into a single snapshot, so rolling
// back to a version between 1 and that boundary cannot reconstruct the
// intermediate pre-checkpoint state. Rolling back to the checkpoint version
// itself, or all the way to 0 (drop everything), stays allowed.
func checkpointRollbackBoundary(migrations []*Migration, applied []int64, targetVersion int64) int64 {
	if targetVersion <= 0 {
		return 0
	}
	boundary := checkpointFloor(migrations, applied, nil)
	if boundary > 0 && targetVersion < boundary {
		return boundary
	}
	return 0
}

func pendingMigrationVersions(migrations []*Migration, applied []int64) []int64 {
	bootstrap := checkpointBootstrap(migrations, applied, 0)
	floor := checkpointFloor(migrations, applied, bootstrap)
	return migrationVersions(pendingMigrationsFloored(
		migrations,
		newMigrationIdentitySet(applied, nil),
		bootstrap,
		floor,
		0,
	))
}

// pendingMigrationsFloored computes the migrations that would be applied
// next given a checkpoint bootstrap decision: the bootstrap checkpoint (on a
// fresh database) plus any ordinary migration at or above the squash floor that
// is not yet applied. Squashed history and non-bootstrap checkpoints are not
// pending.
func pendingMigrationsFloored(
	migrations []*Migration,
	applied migrationIdentitySet,
	bootstrap *Migration,
	floor,
	targetVersion int64,
) []*Migration {
	pending := make([]*Migration, 0, len(migrations))
	for _, migration := range migrations {
		if !checkpointRunnable(migration, bootstrap, floor) {
			continue
		}
		if applied.containsMigration(migration) {
			continue
		}
		if targetVersion > 0 && migration.Version > targetVersion {
			continue
		}
		pending = append(pending, migration)
	}
	return pending
}

func outOfOrderMigrationVersions(pending []int64, currentVersion int64) []int64 {
	outOfOrder := make([]int64, 0)
	for _, version := range pending {
		if version < currentVersion {
			outOfOrder = append(outOfOrder, version)
		}
	}
	return outOfOrder
}

func outOfOrderMigrationKeys(pending []*Migration, currentVersion int64) []string {
	outOfOrder := make([]string, 0)
	for _, migration := range pending {
		if migration.Version < currentVersion {
			outOfOrder = append(outOfOrder, migration.RevisionVersion())
		}
	}
	return outOfOrder
}

func maxAppliedVersion(applied []int64) int64 {
	if len(applied) == 0 {
		return 0
	}
	return slices.Max(applied)
}

func versionSet(versions []int64) map[int64]struct{} {
	set := make(map[int64]struct{}, len(versions))
	for _, version := range versions {
		set[version] = struct{}{}
	}
	return set
}

func migrationsByVersion(migrations []*Migration) map[int64]*Migration {
	result := make(map[int64]*Migration, len(migrations))
	for _, migration := range migrations {
		result[migration.Version] = migration
	}
	return result
}

func migrationsToRollback(migrationsByVersion map[int64]*Migration, applied []int64, targetVersion int64) ([]*Migration, error) {
	rollbackVersions := make([]int64, 0, len(applied))
	for _, version := range applied {
		if version > targetVersion {
			rollbackVersions = append(rollbackVersions, version)
		}
	}
	sort.Slice(rollbackVersions, func(i, j int) bool { return rollbackVersions[i] > rollbackVersions[j] })

	rollbackMigrations := make([]*Migration, 0, len(rollbackVersions))
	for _, version := range rollbackVersions {
		migration, ok := migrationsByVersion[version]
		if !ok {
			return nil, fmt.Errorf("applied migration %d is above target version %d but is missing from the migration provider", version, targetVersion)
		}
		rollbackMigrations = append(rollbackMigrations, migration)
	}
	return rollbackMigrations, nil
}

// refuseEmptyNativeRollbacks refuses the first migration of a native format
// whose down file is empty, or holds white space alone: that is a file nobody
// wrote. A down file of a native format states that the migration has no
// rollback by holding something its provider splits into no units, as a file
// `ptah migrations generate` writes for a plan with no reverse change does.
//
// It runs before the provider is asked to split the down files, whose answer
// to an empty body is about the format rather than the missing rollback. A
// file the provider cannot split is refused by that answer, before anything
// changes.
func (m *Migrator) refuseEmptyNativeRollbacks(migrations []*Migration) error {
	for _, migration := range migrations {
		if migration.nativeFormat == "" || migration.downSQLFunc == nil || strings.TrimSpace(migration.nativeDown) != "" {
			continue
		}
		return &EmptyRollbackError{
			Version: migration.Version, Description: migration.Description, Path: migration.downSourcePath,
			versionLabel: m.versionText(migration.Version).label, format: migration.nativeFormat,
		}
	}
	return nil
}

// refuseEmptyRollback refuses a down body of SQL that holds no statements and does
// not say so on purpose, and one that says so and holds statements. A down written
// as a Go function has no SQL to read and answers for itself, and a down file of
// a native format is judged by [Migrator.refuseEmptyNativeRollbacks].
func (m *Migrator) refuseEmptyRollback(migration *Migration) error {
	if migration.downSQLFunc == nil || migration.nativeFormat != "" {
		return nil
	}
	statements := m.migrationStatementCount(migration.body(MigrationDirectionDown))
	declared, err := migrationfile.DeclaresEmptyRollback(migration.DownSQL, m.connectionDialect())
	if err != nil {
		return fmt.Errorf("migration %d: %w", m.versionText(migration.Version), err)
	}
	switch {
	case statements == 0 && !declared:
		return &EmptyRollbackError{
			Version: migration.Version, Description: migration.Description, Path: migration.downSourcePath,
			versionLabel: m.versionText(migration.Version).label,
		}
	case statements > 0 && declared:
		return &EmptyRollbackConflictError{
			Version: migration.Version, Path: migration.downSourcePath, Statements: statements,
			versionLabel: m.versionText(migration.Version).label,
		}
	}
	return nil
}

func (m *Migrator) validateDownMigrations(ctx context.Context, migrations []*Migration) error {
	if err := m.reportMisplacedDirectives(migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.refuseEmptyNativeRollbacks(migrations); err != nil {
		return err
	}
	if err := m.refuseUnsplittableMigrations(ctx, migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.refuseDefinersTheAccountCannotName(ctx, migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.refuseMaskedSecrets(migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.refuseUnsetCollectionValues(ctx, migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.refuseWorkloadDropsThatOrphan(ctx, migrations, MigrationDirectionDown); err != nil {
		return err
	}
	if err := m.validateOwnTransactions(migrations, MigrationDirectionDown); err != nil {
		return err
	}
	for _, migration := range migrations {
		timeouts, err := m.effectiveDownTimeouts(migration)
		if err != nil {
			return err
		}
		if err := m.refuseTimeoutsTheTargetCannotCarry(migration, timeouts); err != nil {
			return err
		}
		if migration.downUnavailable {
			return &AtlasDownMissingError{
				Version:         migration.Version,
				revisionVersion: migration.versionText().label,
				Description:     migration.Description,
			}
		}
		if err := m.refuseEmptyRollback(migration); err != nil {
			return err
		}
		mode, err := m.resolveDownMigrationTxMode(migration)
		if err != nil {
			return err
		}
		if err := m.refusePlacement(migration, MigrationDirectionDown, mode); err != nil {
			return err
		}
		if err := m.refuseWhatAFileRefuses(ctx, migration, MigrationDirectionDown, mode); err != nil {
			return err
		}
	}
	return nil
}

// refuseWhatAFileRefuses asks of a file of direction, run in mode, every
// refusal the step that runs it makes from the file's text and the run's
// options alone, in the order that step asks them: a section nothing runs
// ([Migrator.refuseStrayDownSection]), a check nothing could evaluate
// ([Migrator.refuseInvalidChecks]), what the way the file runs
// cannot carry ([Migrator.refuseBodyForItsMode]), what the hooks installed for
// it reject ([refuseWhatTheHooksRefuse]), and what the transaction around it
// would refuse ([Migrator.refuseWhatATransactionRefuses]). A run asks it of
// every file before the first of them runs: [Migrator.validateUpTransactionMode]
// for an up run and [Migrator.validateDownMigrations] for a rollback. It also
// asks what the run's validator rejects
// ([Migrator.refuseWhatTheValidatorRefuses]), which only this pass asks.
//
// Without it a run reaches the refusal once the files before the refused one
// have run, and an invalid directive or a refused statement comes after the
// run marked the file's revision pending, so it leaves the file failed with
// nothing applied. Each refusal keeps its own predicate; this only asks them
// earlier. What needs the database's answer, such as whether a check holds or
// the storage engines the MySQL-family witness verifies, is asked when the
// file runs, of the database the files before it left.
func (m *Migrator) refuseWhatAFileRefuses(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
	mode MigrationTxMode,
) error {
	if err := m.refuseStrayDownSection(migration, direction); err != nil {
		return err
	}
	if err := m.refuseInvalidChecks(ctx, migration, direction); err != nil {
		return err
	}
	own, err := m.ownTransactionMode(migration, mode, direction)
	if err != nil {
		return err
	}
	if err := m.refuseBodyForItsMode(migration, direction, own); err != nil {
		return err
	}
	if refuse := migration.refuseByHooks(direction); refuse != nil {
		if err := refuse(m.conn); err != nil {
			return err
		}
	}
	if err := m.refuseWhatTheValidatorRefuses(migration, direction, own); err != nil {
		return err
	}
	return m.refuseWhatATransactionRefuses(migration, direction, own)
}

// refuseStrayDownSection refuses a migration with a down.sql section that
// nothing runs. An up run asks it of both files, because both can still change.
// A rollback refuses its own file, and warns about the section of the .up.sql
// file: that file is applied, so its text has to stay.
func (m *Migrator) refuseStrayDownSection(migration *Migration, direction MigrationDirection) error {
	if migration.downStrayDown != "" {
		return &StrayDownSectionError{Path: migration.downStrayDown}
	}
	if migration.upStrayDown == "" {
		return nil
	}
	if direction == MigrationDirectionUp {
		return &StrayDownSectionError{Path: migration.upStrayDown}
	}
	m.logger.Warn("The rollback runs the .down.sql file and does not run the down.sql section of the .up.sql file",
		"version", m.logVersion(migration.Version), "file", migration.upStrayDown)
	return nil
}

// refuseWhatATransactionRefuses refuses a file of direction, run in own, that
// holds a statement the engine refuses inside the transaction the run opens
// around the file, such as a lone CREATE or DROP INDEX CONCURRENTLY under the
// per-file transaction, or anywhere under tx-mode all. It is the refusal
// [executeMigrationFileSQL] makes before the file's first statement, asked of
// every file of the run before the first of them runs by
// [Migrator.refuseWhatAFileRefuses].
//
// Without it the refusal comes once the run has marked the file's revision
// pending, so it leaves the migration failed with nothing applied, and the
// files before it in the run have already run. A file that runs without a
// transaction around it, by its directive, by the run's transaction mode, or
// because the runner sends it as it is (see [Migrator.ownTransactionMode]), is
// not asked.
func (m *Migrator) refuseWhatATransactionRefuses(
	migration *Migration,
	direction MigrationDirection,
	own ownTransactionRun,
) error {
	refuse := migration.refuseInsideTransaction(direction)
	if refuse == nil || !own.blocks.Empty() || own.mode == MigrationTxModeNone {
		return nil
	}
	return refuse(m.conn)
}

// Copies within one run share log readiness. A different history table
// needs its own creation attempt and refusal report.
func (m *Migrator) resetLogIfMoved(base *Migrator) {
	if m.migrationsTable != base.migrationsTable || m.migrationsSchema != base.migrationsSchema {
		m.migrationLogReady = new(atomic.Bool)
		m.migrationLogRefused = new(atomic.Bool)
	}
}
