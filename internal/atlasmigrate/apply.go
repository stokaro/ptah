package atlasmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/revisiontable"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

type ApplyOptions struct {
	AfterBegin, BeforeCommit []string
	CheckSQL                 func([]string, []string) error
	// AtlasEnv selects the SQL template branch for this project.
	AtlasEnv string
	// Dir is the resolved migration directory path used for diagnostics.
	Dir string
	// FS is the already captured migration filesystem to execute.
	FS        fs.FS
	DryRun    bool
	ExecOrder migrator.ExecOrder
	// OutOfOrderExempt lists converted versions whose position below the
	// current high-water mark is an artifact of the layout projection rather
	// than a claim about authoring order. Only the Flyway converted path sets
	// it; see atlasmigrateimport.FlywaySurvivingBaseline.
	OutOfOrderExempt []int64
	// SourceVersions maps each converted version to the source tool's own
	// version token, so the linear guard can ask "was this added out of order"
	// on the operand that tool decides it with. Only the Flyway converted path
	// sets it; see atlasmigrateimport.FlywaySourceVersions.
	SourceVersions map[int64]string
	// RevisionVersions maps converted numeric order keys to exact source
	// identities. It includes squashed baseline inputs so existing revision rows
	// can still be interpreted and preserve their high-water mark. Only entries
	// that survive in FS become provider migrations and own revision rows.
	RevisionVersions map[int64]string

	// Identity ties the revision rows of a converted directory to its source
	// files; see [ConvertedApplySource.Identity].
	Identity SourceIdentity
	// RevisionTypes carries source-format revision metadata aligned with the
	// converted execution keys. A surviving Flyway baseline uses the baseline
	// type so a later run can distinguish it from a versioned migration sharing
	// the same exact token.
	RevisionTypes map[int64]migrator.AtlasRevisionType
	// RepeatableVersions marks converted order keys whose source files are
	// repeatables even though their converted Atlas filenames are numeric.
	RepeatableVersions []int64
	TxMode             migrator.MigrationTxMode
	// RevisionsSchema is the schema of the revision table as the caller gave
	// it. Empty places Atlas's table where Atlas keeps it, and the migrator
	// refuses a history in another schema that it would read past; see
	// [migrator.Migrator.WithMigrationsTable].
	RevisionsSchema string
	// MigrationsEngine names the storage engine the revision table is created
	// with. It is threaded through this package for the same reason SkipChecks
	// is: the compatibility path builds its own migrator, so an option the
	// native path applies is silently dropped here unless it is carried
	// explicitly (stokaro/ptah#2234).
	MigrationsEngine     string
	MigrationLockTimeout time.Duration
	// MigrationLockName overrides the session advisory lock name the migration
	// run coordinates on. Empty keeps the migrator default. It carries Atlas's
	// `migrate apply --lock-name`.
	MigrationLockName string
	// SkipMigrationLock runs without the session advisory lock entirely. It
	// carries Atlas's `migrate apply --skip-lock`, and is the only way this
	// path executes migrations without serializing against another runner.
	SkipMigrationLock bool
	Amount            uint64
	// ToVersion bounds the apply at a migration version: every pending
	// migration up to and including it runs, and nothing above it does. Zero
	// means unbounded. It is the version bound Atlas spells --to-version, and
	// it is enforced by the migrator inside the migration lock rather than by
	// the preview below, so a run that races another writer applies the
	// versions the bound names rather than a count computed before the lock.
	ToVersion  int64
	AllowDirty bool
	// DiscardRolledBackFailure mirrors Atlas's handling of a failed
	// transactional migration whose body was fully rolled back.
	DiscardRolledBackFailure bool
	BaselineVersion          int64
	// SkipChecks bypasses pre-migration check evaluation. Atlas registers no
	// flag for this on `migrate apply` (measured on CE v1.2.0 and on
	// Atlas's own help surface), so the compat command resolves it from
	// PTAH_SKIP_CHECKS rather than from the Atlas flag surface.
	SkipChecks bool
	// ValueRounding is how the run treats the pre-migration checks of kind
	// [migrator.CheckKindRoundedValues]; see [migrator.Migrator.WithValueRounding].
	// Atlas has no such check, so the compat command resolves the waiver from
	// PTAH_ALLOW_VALUE_ROUNDING rather than from a flag.
	ValueRounding migrator.ValueRounding
	// OwnTransactions applies the directory the way a runner that opens no
	// transaction around a file applies it, as golang-migrate does; see
	// [migrator.WithOwnTransactions]. The converted layout carries
	// no trace of the runner, so the caller that read the source layout says.
	OwnTransactions bool
	// Repeatables reads a top-level R__<identity>.sql of a directory in the
	// Atlas layout as a repeatable migration rather than as the version R; see
	// [migrator.WithAtlasRepeatableMigrations]. The caller sets it only for a
	// directory it reads in that layout.
	Repeatables bool
	// NoRepeatableRecord makes the run keep no record of repeatable
	// migrations and never read one, as the community binary, which has none:
	// a table of the record's name is any other table. The strict policy sets
	// it; see [migrator.Migrator.WithoutRepeatableRecord].
	NoRepeatableRecord bool
	// StringLinearity decides whether a pending file was added out of order
	// by its name and version string, as the community binary does; see
	// [migrator.Migrator.WithAtlasStringLinearity].
	StringLinearity bool
}

// ApplyPlan is the selected Atlas migrate apply work prepared from the
// migration directory and current revision state.
type ApplyPlan struct {
	Status           *migrator.MigrationStatus
	Revisions        []migrator.MigrationRevision
	Migrations       []*migrator.Migration
	SelectedVersions []int64
	SelectedKeys     []string
	CurrentVersion   int64
	CurrentKey       string
	CurrentKeySet    bool
	// RevisionsTableIdentifier is the dialect-quoted metadata table identifier
	// prepared by the migrator. Diagnostics that print executable SQL use this
	// value instead of reconstructing quoting from request fields.
	RevisionsTableIdentifier string
	DryRun                   bool
	StartedAt                time.Time

	mig                    *migrator.Migrator
	dialect                string
	opts                   ApplyOptions
	assumedAppliedVersions []int64
	assumedAppliedKeys     []string
	planGuard              migrator.MigrationPlanGuard
}

// ApplyResult contains execution metadata needed by CLI output and Atlas
// template rendering.
type ApplyResult struct {
	Inputs           []migrator.MigrationInput
	Status           *migrator.MigrationStatus
	FinalStatus      *migrator.MigrationStatus
	Migrations       []*migrator.Migration
	SelectedVersions []int64
	SelectedKeys     []string
	CurrentVersion   int64
	CurrentKey       string
	CurrentKeySet    bool
	Applied          bool
	DryRun           bool
	StartedAt        time.Time
	EndedAt          time.Time
	ErrorText        string
	ApplyError       error
	// Executed reports that the run reached the selected migrations: it ran
	// them, or a dry run went through them without writing. Applied holds
	// only for the first, and neither holds for a run refused before its
	// first migration.
	Executed bool
	// ChecksSkipped reports that the run bypassed every pre-migration check,
	// as [ApplyOptions.SkipChecks] asked.
	ChecksSkipped bool
	// ValueRounding is [ApplyOptions.ValueRounding], which says the checks
	// the run skipped by their kind.
	ValueRounding migrator.ValueRounding
	// ChecksDeferred lists versions whose checks were parsed and statically
	// validated but not evaluated, because a dry run cannot produce the state
	// they assert on. Empty outside a dry run.
	ChecksDeferred []int64
	// ChecksDeferredKeys are exact revision identities aligned with
	// ChecksDeferred. A present empty key is the migration identity.
	ChecksDeferredKeys []string
	// Repeatables is the repeatable work the run selected under the migration
	// lock, in execution order, and AppliedRepeatables the identities of the
	// ones whose content applied. Both are empty unless
	// [ApplyOptions.Repeatables] is set.
	Repeatables        []migrator.RepeatableWork
	AppliedRepeatables []string
}

// PrepareApply builds the Atlas-format migrator, applies real baseline
// metadata when requested, and selects the pending migrations to execute.
func PrepareApply(ctx context.Context, conn *dbschema.DatabaseConnection, opts ApplyOptions) (ApplyPlan, error) {
	if err := validateApplyOptions(conn, opts); err != nil {
		return ApplyPlan{}, err
	}
	startedAt := time.Now()

	conn.SchemaWriter().SetDryRun(opts.DryRun)
	mig, err := newApplyMigrator(conn, opts.FS, applyMigratorOptions{
		atlasEnv:             opts.AtlasEnv,
		execOrder:            opts.ExecOrder,
		outOfOrderExempt:     opts.OutOfOrderExempt,
		sourceVersions:       opts.SourceVersions,
		revisionVersions:     opts.RevisionVersions,
		identity:             opts.Identity,
		revisionTypes:        opts.RevisionTypes,
		repeatableVersions:   opts.RepeatableVersions,
		txMode:               opts.TxMode,
		revisionsSchema:      opts.RevisionsSchema,
		migrationsEngine:     opts.MigrationsEngine,
		migrationLockTimeout: opts.MigrationLockTimeout,
		migrationLockName:    opts.MigrationLockName,
		skipMigrationLock:    opts.SkipMigrationLock,
		skipChecks:           opts.SkipChecks,
		valueRounding:        opts.ValueRounding,
		ownTransactions:      opts.OwnTransactions,
		repeatables:          opts.Repeatables,
		noRepeatableRecord:   opts.NoRepeatableRecord,
		stringLinearity:      opts.StringLinearity,
	})
	if err != nil {
		return ApplyPlan{}, err
	}

	mig = mig.WithTransactionSQL(opts.AfterBegin, opts.BeforeCommit).WithPlannedSQLCheck(opts.CheckSQL)
	var assumedAppliedVersions []int64
	var assumedAppliedKeys []string
	if opts.BaselineVersion > 0 && !opts.DryRun {
		if err := mig.BaselineIfEmpty(ctx, opts.BaselineVersion); err != nil {
			return ApplyPlan{}, fmt.Errorf("error baselining migrations: %w", err)
		}
	}

	snapshot, err := mig.GetMigrationStatusSnapshot(ctx)
	if err != nil {
		return ApplyPlan{}, fmt.Errorf("error getting migration status: %w", err)
	}
	if opts.BaselineVersion > 0 && opts.DryRun && len(snapshot.Revisions) == 0 {
		assumedAppliedVersions, assumedAppliedKeys, err = applyBaselineVersions(mig, opts.BaselineVersion)
		if err != nil {
			return ApplyPlan{}, err
		}
	}
	status := snapshot.Status
	plannedCurrentVersion := statusCurrentAfterAssumedApplied(status.CurrentVersion, assumedAppliedVersions)
	plannedCurrentKey, plannedCurrentKeySet := statusCurrentKeyAfterAssumedApplied(
		status.CurrentVersionKey,
		status.CurrentVersionKeySet,
		status.CurrentVersion,
		plannedCurrentVersion,
		assumedAppliedVersions,
		assumedAppliedKeys,
	)
	pending := status.PendingMigrations
	pendingKeys := status.PendingMigrationKeys
	if len(assumedAppliedVersions) > 0 {
		pending, pendingKeys = pendingAfterAssumedApplied(
			status.PendingMigrations,
			status.PendingMigrationKeys,
			assumedAppliedVersions,
		)
	}

	return ApplyPlan{
		Status:                   status,
		Revisions:                snapshot.Revisions,
		Migrations:               mig.MigrationProvider().Migrations(),
		SelectedVersions:         selectedApplyVersions(pending, opts.Amount, opts.ToVersion),
		SelectedKeys:             selectedApplyVersionKeys(pending, pendingKeys, opts.Amount, opts.ToVersion),
		CurrentVersion:           plannedCurrentVersion,
		CurrentKey:               plannedCurrentKey,
		CurrentKeySet:            plannedCurrentKeySet,
		RevisionsTableIdentifier: mig.MigrationsTableIdentifier(),
		DryRun:                   opts.DryRun,
		StartedAt:                startedAt,
		mig:                      mig,
		dialect:                  conn.Info().Dialect,
		opts:                     opts,
		assumedAppliedVersions:   assumedAppliedVersions,
		assumedAppliedKeys:       assumedAppliedKeys,
	}, nil
}

// Noop reports whether the selected plan has no migrations to execute and no
// dirty revision requiring recovery.
func (p ApplyPlan) Noop() bool {
	return len(p.SelectedVersions) == 0 && p.Status != nil && p.Status.DirtyRevision == nil
}

// MigrationLockName reports the advisory lock name the prepared migrator will
// acquire, read back from the migrator rather than from the request, so a
// caller reporting the lock names what the machinery resolved.
func (p ApplyPlan) MigrationLockName() string {
	if p.mig == nil {
		return ""
	}
	return p.mig.MigrationLockName()
}

// MigrationLockSkipped reports whether the prepared migrator will run without
// the advisory lock.
func (p ApplyPlan) MigrationLockSkipped() bool {
	return p.mig != nil && p.mig.MigrationLockSkipped()
}

// RevisionCount reports how many rows this run's revision table holds.
//
// The operand is the row count rather than Status.AppliedMigrations, which is
// intersected with the directory: a database whose migration directory has been
// rotated reports no applied migrations while its revision table is full, and a
// caller asking "has any migration ever been recorded here" must not read that
// as a database nothing has been applied to.
//
// A run that has not created the revision table yet — a dry run — reports zero
// rather than failing, because the migrator answers an absent table with an
// empty result.
func (p ApplyPlan) RevisionCount(ctx context.Context) (int, error) {
	if p.mig == nil {
		return 0, errors.New("migrate apply revision count requires a prepared plan")
	}
	revisions, err := p.mig.GetRevisions(ctx)
	if err != nil {
		return 0, fmt.Errorf("error reading migration revisions: %w", err)
	}
	return len(revisions), nil
}

// HoldsRepeatableRecord reports whether the database holds the record of
// repeatable migrations, as [migrator.Migrator.HoldsRepeatableRecord] answers
// for this run's migrator. A table of the record's name that is not the record
// reads false.
func (p ApplyPlan) HoldsRepeatableRecord(ctx context.Context) (bool, error) {
	if p.mig == nil {
		return false, errors.New("migrate apply repeatable record requires a prepared plan")
	}
	return p.mig.HoldsRepeatableRecord(ctx)
}

// RevisionTable reports where this run records revisions: the schema, empty
// when the connection's own schema is used, and the unqualified table name.
//
// The table name is the Atlas default rather than a value read back from the
// migrator because newApplyMigrator pins RevisionTableFormatAtlas and passes no
// table-name override, so this path has exactly one answer. The schema is the
// caller's --revisions-schema, which is the only part a run can move.
func (p ApplyPlan) RevisionTable() (schema, table string) {
	return p.opts.RevisionsSchema, revisiontable.Atlas
}

// WithPlanGuard returns the plan with guard set to decide, under the migration
// lock and before any change, whether the selection may run; see
// [migrator.MigrateUpOptions.PlanGuard]. A nil guard decides nothing. The
// result's StartedAt is when the guard let the plan through, so the time the
// guard takes is not reported as migration time.
func (p ApplyPlan) WithPlanGuard(guard migrator.MigrationPlanGuard) ApplyPlan {
	p.planGuard = guard
	return p
}

// AppliedHistory reads the history the target's revision table records, as
// [migrator.Migrator.AppliedHistory] does for the migrator the plan runs.
func (p ApplyPlan) AppliedHistory(ctx context.Context) (migrator.AppliedHistory, error) {
	return p.mig.AppliedHistory(ctx)
}

// Execute applies the selected plan. Dry-run and no-op plans return metadata
// without modifying schema state.
func (p ApplyPlan) Execute(ctx context.Context) (ApplyResult, error) {
	return p.execute(ctx, nil)
}

// ExecuteWithPreflight applies the selected plan after running hook inside the
// migration lock, after transaction-mode validation and before execution.
func (p ApplyPlan) ExecuteWithPreflight(
	ctx context.Context,
	hook migrator.PreMigrationHook,
) (ApplyResult, error) {
	return p.execute(ctx, hook)
}

// timedPlanGuard is the plan guard the run was given, which restarts the
// run's clock in result when it lets the plan through. The report times each
// migration from that clock, so the guard's own work, such as the replay of a
// drift check, is not charged to the first migration.
func (p ApplyPlan) timedPlanGuard(result *ApplyResult) migrator.MigrationPlanGuard {
	if p.planGuard == nil {
		return nil
	}
	return func(ctx context.Context, plan migrator.MigrationPlan) error {
		if err := p.planGuard(ctx, plan); err != nil {
			return err
		}
		result.StartedAt = time.Now()
		return nil
	}
}

func (p ApplyPlan) execute(ctx context.Context, hook migrator.PreMigrationHook) (ApplyResult, error) {
	result := ApplyResult{
		Status:           p.Status,
		Migrations:       p.Migrations,
		SelectedVersions: p.SelectedVersions,
		SelectedKeys:     p.SelectedKeys,
		CurrentVersion:   p.CurrentVersion,
		CurrentKey:       p.CurrentKey,
		CurrentKeySet:    p.CurrentKeySet,
		DryRun:           p.DryRun,
		StartedAt:        p.StartedAt,
		ChecksSkipped:    p.opts.SkipChecks,
		ValueRounding:    p.opts.ValueRounding,
	}
	executionStarted := false
	lockedPlanObserved := false
	err := p.mig.MigrateUpWithOptions(ctx, migrator.MigrateUpOptions{
		Amount:                    p.opts.Amount,
		TargetVersion:             p.opts.ToVersion,
		AllowDirty:                p.opts.AllowDirty,
		DiscardRolledBackFailure:  p.opts.DiscardRolledBackFailure,
		AssumedAppliedVersions:    p.assumedAppliedVersions,
		AssumedAppliedVersionKeys: p.assumedAppliedKeys,
		PlanObserver: func(_ context.Context, plan migrator.MigrationPlan) {
			result.Inputs = plan.Inputs
			result.Repeatables = slices.Clone(plan.Repeatables)
			lockedPlanObserved = true
			result.SelectedVersions = slices.Clone(plan.Versions)
			result.SelectedKeys = slices.Clone(plan.VersionKeys)
			result.CurrentVersion = plan.CurrentVersion
			result.CurrentKey = plan.CurrentVersionKey
			result.CurrentKeySet = plan.CurrentVersionKeySet
		},
		Preflight: func(ctx context.Context, plan migrator.MigrationPlan) error {
			if err := runApplyPreflight(ctx, hook, plan); err != nil {
				return err
			}
			executionStarted = len(plan.Versions) > 0 || len(plan.Repeatables) > 0
			return nil
		},
		ChecksDeferredObserver: func(_ context.Context, versions []int64) {
			result.ChecksDeferred = versions
			result.ChecksDeferredKeys = revisionKeysForVersions(p.Migrations, versions)
		},
		PlanGuard: p.timedPlanGuard(&result),
	})
	result.EndedAt = time.Now()
	result.Executed = executionStarted
	if err != nil {
		result.Applied = executionStarted && !p.DryRun
		result.ApplyError = err
		result.ErrorText = err.Error()
		if txModeErr, ok := errors.AsType[*migrationfile.AtlasTxModeDirectiveError](err); ok {
			return result, txModeErr
		}
		// A statement the database answered is reported in the community
		// binary's one line, which names it as the file spells it and the
		// version it belongs to; every other failure keeps Ptah's chain.
		if executed := atlasreport.NewApplyStatementError(err, p.Migrations, p.dialect); executed != nil {
			result.ApplyError = executed
			result.ErrorText = executed.Error()
			return result, executed
		}
		return result, fmt.Errorf("error applying migrations: %w", err)
	}
	if !executionStarted {
		finalStatus, statusErr := p.mig.GetMigrationStatus(ctx)
		if statusErr != nil {
			result.ErrorText = statusErr.Error()
			return result, fmt.Errorf("error getting final migration status: %w", statusErr)
		}
		result.FinalStatus = finalStatus
		result.CurrentVersion = finalStatus.CurrentVersion
		result.CurrentKey = finalStatus.CurrentVersionKey
		result.CurrentKeySet = finalStatus.CurrentVersionKeySet
		if !lockedPlanObserved {
			result.SelectedVersions = nil
			result.SelectedKeys = nil
		}
		return result, nil
	}
	if p.DryRun {
		return result, nil
	}

	finalStatus, err := p.mig.GetMigrationStatus(ctx)
	if err != nil {
		result.Applied = true
		result.ErrorText = err.Error()
		return result, fmt.Errorf("error getting final migration status: %w", err)
	}
	result.FinalStatus = finalStatus
	result.Applied = true
	result.AppliedRepeatables = appliedRepeatables(result.Repeatables, finalStatus)
	return result, nil
}

// appliedRepeatables names the selected repeatable work whose content the
// status after the run records as applied, read the way a native run document
// reads it.
func appliedRepeatables(work []migrator.RepeatableWork, after *migrator.MigrationStatus) []string {
	if len(work) == 0 {
		return nil
	}
	return migrator.NewRunResult(migrator.RunEvidence{
		Plan:  &migrator.MigrationPlan{Repeatables: work},
		After: after,
	}).AppliedRepeatables
}

func runApplyPreflight(
	ctx context.Context,
	hook migrator.PreMigrationHook,
	plan migrator.MigrationPlan,
) error {
	if hook == nil {
		return nil
	}
	return hook(ctx, plan)
}

// ParseApplyAmount parses the optional amount argument of `migrate apply`:
// how many pending migrations the run applies. It returns 0, which applies
// every pending migration, when args is empty.
//
// The argument is read the way the pinned community binary v1.3.0 reads it,
// measured on SQLite: a base-10 integer that fits in 64 bits, with an optional
// sign and no surrounding space. `+1` and `01` apply one migration, while
// ` 1`, `1.5` and `0x1` are refused, and so is an amount below one: `0`,
// `-0` and `-1` would otherwise apply every pending migration where the
// binary applies none. The refusals are worded as the binary words them.
func ParseApplyAmount(args []string) (uint64, error) {
	return parseAmount(args, "apply")
}

// ParseDownAmount parses the optional amount argument of `migrate down`: how
// many applied migrations the run reverts, counting back from the last one,
// documented at https://atlasgo.io/versioned/down. It returns 0 when args is
// empty, and the caller decides what an absent amount reverts; see
// [DownStop.Limit].
//
// The pinned community binary has no `migrate down` to measure, so the
// argument is read as [ParseApplyAmount] reads the amount of `migrate apply`
// and refused in the same words, with the verb `revert` in place of `apply`.
func ParseDownAmount(args []string) (uint64, error) {
	return parseAmount(args, "revert")
}

// parseAmount is the one reading of the amount argument both verbs take.
// verb is the word the refusal of an amount below one names.
func parseAmount(args []string, verb string) (uint64, error) {
	if len(args) == 0 {
		return 0, nil
	}
	if len(args) > 1 {
		return 0, fmt.Errorf("accepts at most 1 arg(s), received %d", len(args))
	}
	amount, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		reason := err
		if numErr, ok := errors.AsType[*strconv.NumError](err); ok {
			reason = numErr.Err
		}
		return 0, fmt.Errorf("invalid amount argument %q (%v). Omit the argument or pass a valid integer instead", args[0], reason)
	}
	if amount < 1 {
		return 0, fmt.Errorf("cannot %s '%d' migration files", verb, amount)
	}
	return uint64(amount), nil
}

// ResolveApplyBaseline resolves the `--baseline` operand of `migrate apply`
// against fsys, a directory in the Atlas layout, to the order key the migrator
// runs the file under ([migrationfile.File.OrderKey]), so a version that is not
// a number, such as the v1 of v1_x.sql, names its file too. An empty operand
// selects no baseline and resolves to 0.
//
// The operand names a file by the version its name spells. A number also names
// the one file whose version has that value, as it does for `--to-version` and
// `migrate set`: an import writes 02_b.sql for version 2 of the source, and `2`
// names it.
//
// The community binary v1.4.0 matches the spelling alone, measured on SQLite: on a
// directory holding `1_a.sql`, `1` names that file and `01`, `+1` and ` 1` do not.
// An exact operand does the same.
//
// An operand that names no file is refused with the binary's line, such as
// `baseline version "7" not found`, and with the versions the directory holds.
func ResolveApplyBaseline(fsys fs.FS, operand BaselineOperand) (int64, error) {
	if operand.Value == "" {
		return 0, nil
	}
	discovered, err := migrationfile.Discover(fsys, migrationfile.DirFormatAtlas)
	if err != nil {
		return 0, fmt.Errorf("discover Atlas migration files: %w", err)
	}
	var versions []string
	var sameNumber []int64
	for _, file := range discovered {
		if file.Direction != "up" {
			continue
		}
		version := file.RevisionVersion()
		if version == operand.Value {
			return file.OrderKey, nil
		}
		versions = append(versions, version)
		if sameDecimalNumber(version, operand.Value) {
			sameNumber = append(sameNumber, file.OrderKey)
		}
	}
	if operand.Exact {
		return 0, BaselineNotFoundError{Value: operand.Value}
	}
	if len(sameNumber) == 1 {
		return sameNumber[0], nil
	}
	return 0, BaselineNotFoundError{Value: operand.Value, Versions: versions}
}

// BaselineOperand is the version `migrate apply --baseline` names.
type BaselineOperand struct {
	Value string
	// Exact matches the spelling alone, as the community binary does.
	Exact bool
}

// BaselineNotFoundError reports a --baseline that names no file.
type BaselineNotFoundError struct {
	Value string
	// Versions are the versions of the directory in the order they run.
	Versions []string
}

func (e BaselineNotFoundError) Error() string {
	refusal := fmt.Sprintf("baseline version %q not found", e.Value)
	switch len(e.Versions) {
	case 0:
		return refusal
	case 1:
		return fmt.Sprintf("%s; the file name in the directory spells the version %q", refusal, e.Versions[0])
	default:
		return fmt.Sprintf("%s; the file names in the directory spell its versions, from %q to %q",
			refusal, e.Versions[0], e.Versions[len(e.Versions)-1])
	}
}

// sameDecimalNumber reports whether a and b are the same number in decimal digits.
func sameDecimalNumber(a, b string) bool {
	decimal := func(value string) bool { return value != "" && strings.Trim(value, "0123456789") == "" }
	return decimal(a) && decimal(b) && strings.TrimLeft(a, "0") == strings.TrimLeft(b, "0")
}

// ParseMigrationVersionFlag parses positive Atlas migration version flags such
// as --to-version.
func ParseMigrationVersionFlag(name, value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("--%s %q is not a valid migration version: %w", name, value, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("--%s must be greater than zero", name)
	}
	return parsed, nil
}

func validateApplyOptions(conn *dbschema.DatabaseConnection, opts ApplyOptions) error {
	if conn == nil {
		return errors.New("migrate apply requires database connection")
	}
	if strings.TrimSpace(opts.Dir) == "" {
		return errors.New("migrate apply requires migration directory")
	}
	if opts.FS == nil {
		return errors.New("migrate apply requires migration filesystem")
	}
	if opts.BaselineVersion < 0 {
		return errors.New("migrate apply baseline version must be greater than or equal to zero")
	}
	if opts.ToVersion < 0 {
		return errors.New("migrate apply target version must be greater than or equal to zero")
	}
	// Refused here rather than left to the migrator, which raises the same
	// conflict only once it holds the migration lock. The two bounds select
	// different prefixes and there is no defensible precedence between them, so
	// the run must not start.
	if opts.ToVersion > 0 && opts.Amount > 0 {
		return errors.New("--to-version and the amount argument cannot both be set")
	}
	// The two opt-outs of the not-clean gate are not composable, and the pinned
	// community binary v1.3.0 says so before it records anything: measured on
	// PostgreSQL 17, MySQL 9.7 and SQLite, `--allow-dirty --baseline <v>`
	// together exits 1 with this text and leaves the revision table empty,
	// while either alone exits 0. They select different histories — a baseline
	// records a version as applied and skips it, allow-dirty records nothing
	// and runs everything — so there is no defensible precedence between them.
	//
	// This is checked before the baseline is recorded rather than after, so a
	// refused invocation cannot leave a baseline row behind.
	if opts.AllowDirty && opts.BaselineVersion > 0 {
		return errors.New("sql/migrate: baseline and allow-dirty are mutually exclusive")
	}
	return nil
}

type applyMigratorOptions struct {
	atlasEnv             string
	execOrder            migrator.ExecOrder
	outOfOrderExempt     []int64
	sourceVersions       map[int64]string
	revisionVersions     map[int64]string
	identity             SourceIdentity
	revisionTypes        map[int64]migrator.AtlasRevisionType
	repeatableVersions   []int64
	txMode               migrator.MigrationTxMode
	revisionsSchema      string
	migrationsEngine     string
	migrationLockTimeout time.Duration
	migrationLockName    string
	skipMigrationLock    bool
	skipChecks           bool
	valueRounding        migrator.ValueRounding
	ownTransactions      bool
	repeatables          bool
	noRepeatableRecord   bool
	stringLinearity      bool
}

func newApplyMigrator(
	conn *dbschema.DatabaseConnection,
	fsys fs.FS,
	opts applyMigratorOptions,
) (*migrator.Migrator, error) {
	providerOptions := []migrator.FSProviderOption{
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.atlasEnv}),
		migrator.WithAtlasRevisionVersions(opts.revisionVersions),
		migrator.WithAtlasRevisionTypes(opts.revisionTypes),
		migrator.WithAtlasRepeatableVersions(opts.repeatableVersions),
		// The revision rows read the same to the community binary.
		migrator.WithAtlasVerbatimDescriptions(),
	}
	providerOptions = append(providerOptions, opts.identity.providerOptions()...)
	if opts.ownTransactions {
		providerOptions = append(providerOptions, migrator.WithOwnTransactions())
	}
	if opts.repeatables {
		providerOptions = append(providerOptions, migrator.WithAtlasRepeatableMigrations())
	}
	mig, err := migrator.NewFSMigrator(conn, fsys, providerOptions...)
	if err != nil {
		return nil, fmt.Errorf("error registering migrations: %w", err)
	}
	mig = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).
		WithMigrationsTable(opts.revisionsSchema, "").
		WithMigrationsEngine(opts.migrationsEngine).
		WithExecOrder(opts.execOrder).
		WithOutOfOrderExempt(opts.outOfOrderExempt).
		WithSourceVersions(opts.sourceVersions).
		WithTransactionMode(opts.txMode).
		WithMigrationLockTimeout(opts.migrationLockTimeout).
		WithMigrationLockName(opts.migrationLockName).
		WithSkipChecks(opts.skipChecks).
		WithValueRounding(opts.valueRounding).
		WithLogger(compatMigratorLogger())
	if opts.stringLinearity {
		mig = mig.WithAtlasStringLinearity()
	}
	if opts.skipMigrationLock {
		mig = mig.WithoutMigrationLock()
	}
	if opts.noRepeatableRecord {
		mig = mig.WithoutRepeatableRecord()
	}
	return mig, nil
}

func applyBaselineVersions(mig *migrator.Migrator, baselineVersion int64) ([]int64, []string, error) {
	versions := make([]int64, 0)
	keys := make([]string, 0)
	found := false
	for _, migration := range mig.MigrationProvider().Migrations() {
		if migration.Version <= baselineVersion {
			versions = append(versions, migration.Version)
			keys = append(keys, migration.RevisionVersion())
		}
		if migration.Version == baselineVersion {
			found = true
		}
	}
	if !found {
		return nil, nil, fmt.Errorf("baseline version %q not found", strconv.FormatInt(baselineVersion, 10))
	}
	return versions, keys, nil
}

func pendingAfterAssumedApplied(pending []int64, keys []string, assumedApplied []int64) ([]int64, []string) {
	assumed := make(map[int64]struct{}, len(assumedApplied))
	for _, version := range assumedApplied {
		assumed[version] = struct{}{}
	}
	filtered := make([]int64, 0, len(pending))
	filteredKeys := make([]string, 0, len(keys))
	for index, version := range pending {
		if _, ok := assumed[version]; !ok {
			filtered = append(filtered, version)
			filteredKeys = append(filteredKeys, applyVersionKeyAt(keys, pending, index))
		}
	}
	return filtered, filteredKeys
}

// selectedApplyVersions previews the versions an apply will run, before the
// migration lock is taken.
//
// The toVersion bound skips over a version above the bound rather than
// stopping at it, because that is what the migrator does inside the lock
// (migrationsToApply continues past an out-of-bound version). Stopping instead
// would make the preview disagree with the execution on a directory whose
// pending versions are not monotonically ordered.
func selectedApplyVersions(pending []int64, amount uint64, toVersion int64) []int64 {
	selected := make([]int64, 0, len(pending))
	for _, version := range pending {
		if toVersion > 0 && version > toVersion {
			continue
		}
		selected = append(selected, version)
		if amount > 0 && uint64(len(selected)) == amount {
			break
		}
	}
	return selected
}

func selectedApplyVersionKeys(pending []int64, keys []string, amount uint64, toVersion int64) []string {
	selected := make([]string, 0, len(pending))
	for index, version := range pending {
		if toVersion > 0 && version > toVersion {
			continue
		}
		selected = append(selected, applyVersionKeyAt(keys, pending, index))
		if amount > 0 && uint64(len(selected)) == amount {
			break
		}
	}
	return selected
}

func applyVersionKeyAt(keys []string, versions []int64, index int) string {
	if index < len(keys) {
		return keys[index]
	}
	return strconv.FormatInt(versions[index], 10)
}

func statusCurrentAfterAssumedApplied(current int64, assumedApplied []int64) int64 {
	for _, version := range assumedApplied {
		if version > current {
			current = version
		}
	}
	return current
}

func statusCurrentKeyAfterAssumedApplied(
	currentKey string,
	currentKeySet bool,
	current,
	assumedCurrent int64,
	assumedVersions []int64,
	assumedKeys []string,
) (string, bool) {
	if assumedCurrent > current {
		return revisionKeyForVersion(assumedVersions, assumedKeys, assumedCurrent), true
	}
	return currentKey, currentKeySet
}

func revisionKeysForVersions(migrations []*migrator.Migration, versions []int64) []string {
	keysByVersion := make(map[int64]string, len(migrations))
	for _, migration := range migrations {
		keysByVersion[migration.Version] = migration.RevisionVersion()
	}
	keys := make([]string, len(versions))
	for index, version := range versions {
		key, ok := keysByVersion[version]
		if !ok {
			key = strconv.FormatInt(version, 10)
		}
		keys[index] = key
	}
	return keys
}

func revisionKeyForVersion(versions []int64, keys []string, target int64) string {
	for index, version := range versions {
		if version == target {
			return applyVersionKeyAt(keys, versions, index)
		}
	}
	return strconv.FormatInt(target, 10)
}
