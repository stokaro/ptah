package dbtest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/internal/profiling"
	"ptah.run/migration/internal/profiling/collectors"
	"ptah.run/migration/internal/scratchdb"
)

// DefaultProfileInterval is the lock sampling interval a profile uses when
// [ProfileOptions.Interval] is zero.
const DefaultProfileInterval = 10 * time.Millisecond

// ErrProfileRefused is returned, wrapped, when a profiled run cannot be
// profiled as asked. The run is refused before any database is provisioned, so
// a refused run never executes a step without measuring it.
var ErrProfileRefused = errors.New("cannot profile this run")

// ProfileOptions turns on profiling for a run.
//
// Profiling measures the steps a case marks with [Step.Profile], once, as the
// ordinary runner executes them, and records every other step as data
// preparation. Each case runs in a database the run creates on the server
// DBURL names and drops afterwards, one case at a time, and the collector
// installs its instrumentation only there; the database DBURL names is never
// instrumented. The run is refused with [ErrProfileRefused] when DBURL is
// empty, names an engine without a collector (PostgreSQL, MySQL, MariaDB and SQL
// Server have one), or names a server older than PostgreSQL 13 or one where the
// run's role cannot create a database, and when no case marks a step. When a case's database
// cannot be dropped, the case keeps its result and [CaseResult.Warnings]
// names the database.
type ProfileOptions struct {
	// Interval is the time between two lock samples. Zero selects
	// [DefaultProfileInterval]. A lock held for less than an interval can be
	// missed, and the report says so.
	Interval time.Duration
	// Require lists the metrics a profiled step must measure. A required
	// metric in any state other than [MetricMeasured] fails the case. A
	// metric a limit reads is required whether or not it is listed.
	Require []ProfileMetric
	// Limits fail a case whose profiled step exceeds them.
	Limits ProfileLimits
	// Baseline is a prior JSON test report that supplies profiles to compare
	// by case name. A comparison requires equal prepared data and sampling
	// settings. A nil baseline leaves comparison disabled.
	Baseline *Report
}

// withImpliedProfile returns the options a run is profiled under and the cases
// it runs: the caller's, or, when the caller asked for no profile, those of the
// steps that carry limits of their own. A step that is only marked waits for a
// caller to ask, so the returned cases do not mark it then.
func withImpliedProfile(profile *ProfileOptions, cases []Case) (*ProfileOptions, []Case) {
	if profile != nil {
		return profile, cases
	}
	unmarked := slices.Clone(cases)
	for i := range unmarked {
		unmarked[i].Steps = slices.Clone(cases[i].Steps)
		for j := range unmarked[i].Steps {
			unmarked[i].Steps[j].Profile = false
		}
	}
	if !slices.ContainsFunc(unmarked, Case.measured) {
		return nil, cases
	}
	return &ProfileOptions{}, unmarked
}

// measured reports whether a profiled run measures the step.
func (s Step) measured() bool { return s.Profile || s.limited() }

// limited reports whether the step carries limits, which have every run measure
// it.
func (s Step) limited() bool { return s.ProfileLimits != nil }

// measured reports whether a profiled run measures a step of the case. A skipped
// case runs nothing, so it marks nothing.
func (c Case) measured() bool { return !c.Skip && slices.ContainsFunc(c.Steps, Step.measured) }

// ProfileLimits are the thresholds a CI job fails on. A nil field sets no
// limit.
type ProfileLimits struct {
	// MaxBlocking fails a step that held or waited for a write-blocking lock
	// -- SHARE mode or stronger -- on a relation that existed before the step
	// for longer than this, by the observed lower bound. A waiting lock
	// counts: PostgreSQL queues later lock requests behind it, so every
	// writer that arrives while it waits waits too. Zero fails on any
	// observed write-blocking lock. The locks of the step's [Workload] do not
	// count.
	MaxBlocking *time.Duration `yaml:"max_blocking"`
	// FailOnRewrite fails a step during which the server announced a table
	// rewrite through its table_rewrite event: ALTER TABLE that changes a
	// column type, adds a column with a volatile default, or changes the
	// persistence or access method. CLUSTER, VACUUM FULL, TRUNCATE, REINDEX
	// and SET TABLESPACE copy storage without that event, and only
	// FailOnStorageChange catches them.
	FailOnRewrite bool `yaml:"fail_on_rewrite"`
	// FailOnStorageChange fails a step that gave a table, its TOAST relation
	// or an index that existed before the step new storage. It catches every
	// rewrite and the storage copies that announce none.
	FailOnStorageChange bool `yaml:"fail_on_storage_change"`
	// MaxGrowthBytes fails a step whose stored size grew by more bytes than
	// this, summed over every table, index and TOAST relation. The server does
	// not say which session wrote a byte, so what the step's [Workload] writes
	// beside it counts too.
	MaxGrowthBytes *int64 `yaml:"max_growth_bytes"`
}

// merge returns the limits that hold both l and other, where the lower of two
// bounds wins. A nil side sets none.
func (l *ProfileLimits) merge(other *ProfileLimits) *ProfileLimits {
	switch {
	case l == nil:
		return other
	case other == nil:
		return l
	}
	return &ProfileLimits{
		MaxBlocking:         lower(l.MaxBlocking, other.MaxBlocking),
		FailOnRewrite:       l.FailOnRewrite || other.FailOnRewrite,
		FailOnStorageChange: l.FailOnStorageChange || other.FailOnStorageChange,
		MaxGrowthBytes:      lower(l.MaxGrowthBytes, other.MaxGrowthBytes),
	}
}

// lower returns the lower of two bounds, where nil is no bound.
func lower[T cmp.Ordered](a, b *T) *T {
	if a == nil || b != nil && *b < *a {
		return b
	}
	return a
}

// validate refuses a limit no measurement can satisfy or break.
func (l *ProfileLimits) validate() error {
	if l.MaxBlocking != nil && *l.MaxBlocking < 0 {
		return fmt.Errorf("the blocking limit %s is negative", *l.MaxBlocking)
	}
	if l.MaxGrowthBytes != nil && *l.MaxGrowthBytes < 0 {
		return fmt.Errorf("the growth limit %d is negative", *l.MaxGrowthBytes)
	}
	return nil
}

// ProfileMetric names a measurement a profile reports a state for.
type ProfileMetric string

const (
	// MetricLocks is the sampled lock trace.
	MetricLocks ProfileMetric = "locks"
	// MetricRewrites is the server's record of table rewrites.
	MetricRewrites ProfileMetric = "rewrites"
	// MetricStorage is the storage identity of every table, TOAST relation
	// and index that existed before the step, compared after it.
	MetricStorage ProfileMetric = "storage"
	// MetricSizes is the stored size of every relation before and after the
	// step.
	MetricSizes ProfileMetric = "sizes"
	// MetricPeakSpace is the highest sampled size of the case database.
	MetricPeakSpace ProfileMetric = "peak-space"
	// MetricTemporarySpace is the highest sampled size of attributable temporary files.
	MetricTemporarySpace ProfileMetric = "temporary-space"
	// MetricWAL is the volume of log records that the measured step generated.
	MetricWAL ProfileMetric = "wal"
)

// ProfileMetrics returns every metric a profile reports, in report order.
func ProfileMetrics() []ProfileMetric {
	return []ProfileMetric{MetricLocks, MetricRewrites, MetricStorage, MetricSizes, MetricPeakSpace, MetricTemporarySpace, MetricWAL}
}

// MetricState says how much of a metric a profile measured. Only
// [MetricMeasured] carries a complete measurement; every other state carries a
// reason, and none of them reads as a measured zero.
type MetricState string

const (
	// MetricMeasured is a complete measurement.
	MetricMeasured MetricState = "measured"
	// MetricPartial is a measurement with a known gap the reason names: a
	// sample that failed, a step that was canceled, a rewrite whose
	// transaction rolled back before it could be identified.
	MetricPartial MetricState = "partial"
	// MetricUnavailable is a measurement this run could not take, such as
	// rewrite recording on a role that cannot create an event trigger.
	MetricUnavailable MetricState = "unavailable"
	// MetricUnsupported is a measurement the collector has no way to take on
	// this server.
	MetricUnsupported MetricState = "unsupported"
	// MetricFailed is a measurement that was attempted and returned an error.
	MetricFailed MetricState = "failed"
)

// CaseProfile is what profiling recorded for one case.
type CaseProfile struct {
	// Environment describes the server.
	Environment ProfileEnvironment `json:"environment"`
	// Preparation describes the data the profiled steps ran against.
	Preparation ProfilePreparation `json:"preparation"`
	// Steps holds one entry per profiled step that ran, in execution order.
	Steps []StepProfile `json:"steps"`
	// Violations lists every limit and requirement the case broke. A case
	// with any violation fails.
	Violations []ProfileViolation `json:"violations,omitempty"`
	// Comparison describes the difference from a saved profile of this case.
	Comparison *ProfileComparison `json:"comparison,omitempty"`
}

// ProfileEnvironment describes the server a profile was taken on and how it
// was sampled.
type ProfileEnvironment struct {
	// Engine is the canonical dialect name of the server, such as postgres.
	Engine string `json:"engine"`
	// ServerVersion is the version the server reports, as it reports it.
	ServerVersion string `json:"server_version"`
	// Settings are the server settings that change how a schema change
	// performs, as the server renders them.
	Settings map[string]string `json:"settings"`
	// IntervalNS is the lock sampling interval in nanoseconds.
	IntervalNS int64 `json:"interval_ns"`
	// Instrumentation names what the collector installed in the case's
	// database, and is empty when it installed nothing.
	Instrumentation []string `json:"instrumentation,omitempty"`
}

// ProfilePreparation records the data a case prepared before its first
// profiled step, so two runs can be compared knowing whether they measured the
// same rows.
type ProfilePreparation struct {
	// Steps lists every step that ran before the first profiled step, or
	// before the case stopped when it stopped earlier.
	Steps []PreparationStep `json:"steps"`
	// Baseline is the target of the last migrate_to step before the first
	// profiled step, and is empty when there was none.
	Baseline string `json:"baseline,omitempty"`
	// Tables holds the row count and fingerprint of every table, read after
	// the preparation and before the first profiled step.
	Tables []TableFingerprint `json:"tables"`
	// ExcludedTables are the tables the fingerprint leaves out: the revision
	// history a migrate_to step writes, whose rows record when each migration
	// was applied and so differ on every run. A table is listed only when it
	// exists.
	ExcludedTables []string `json:"excluded_tables,omitempty"`
	// TablesState is the state of the fingerprint read. It is
	// [MetricUnavailable] when the case stopped before its first profiled
	// step, and TablesReason then says so.
	TablesState  MetricState `json:"tables_state"`
	TablesReason string      `json:"tables_reason,omitempty"`
}

// PreparationStep identifies one step that prepared data.
type PreparationStep struct {
	// Index is the step's 1-based position in the case.
	Index int    `json:"index"`
	Name  string `json:"name,omitempty"`
	Kind  string `json:"kind"`
	// SHA256 identifies an exec step's SQL or a migrate_to step's target.
	SHA256 string `json:"sha256,omitempty"`
	// Env and Files identify a seed step: the environment and every file in
	// the directory that the environment selects, with its digest.
	Env   string        `json:"env,omitempty"`
	Files []FixtureFile `json:"files,omitempty"`
	// RowsAffected is what the server reported for an exec step, when the
	// driver reports it.
	RowsAffected *int64 `json:"rows_affected,omitempty"`
	// Dataset identifies what a dataset step loaded, and is nil for every
	// other step and for a dataset step that failed.
	Dataset *DatasetRecord `json:"dataset,omitempty"`
	// Passed reports whether the step passed.
	Passed bool `json:"passed"`
}

// FixtureFile is one seed file a preparation step read.
type FixtureFile struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

// TableFingerprint identifies the rows of one table.
type TableFingerprint struct {
	Table string `json:"table"`
	Rows  int64  `json:"rows"`
	// Fingerprint is a digest of the rows that does not depend on their
	// physical order. Two runs that prepared the same rows agree on it.
	Fingerprint string `json:"fingerprint"`
}

// StepProfile is what one profiled step measured.
type StepProfile struct {
	// Index is the step's 1-based position in the case.
	Index int    `json:"index"`
	Name  string `json:"name,omitempty"`
	Kind  string `json:"kind"`
	// Outcome is "passed", "failed" or "canceled".
	Outcome string `json:"outcome"`
	// ElapsedNS is the step's wall-clock time in nanoseconds, measured by the
	// client around the step.
	ElapsedNS int64 `json:"elapsed_ns"`
	// Statements lists the migration statements the step executed, in order,
	// when it ran migrations.
	Statements     []StatementProfile `json:"statements,omitempty"`
	Locks          LockProfile        `json:"locks"`
	Rewrites       RewriteProfile     `json:"rewrites"`
	Storage        StorageProfile     `json:"storage"`
	Sizes          SizeProfile        `json:"sizes"`
	PeakSpace      *ByteProfile       `json:"peak_space,omitempty"`
	TemporarySpace *ByteProfile       `json:"temporary_space,omitempty"`
	WAL            *ByteProfile       `json:"wal,omitempty"`
}

// ByteProfile reports an attributable byte count or the reason it is missing.
// Sampled peaks are lower bounds on the peak reached between samples.
type ByteProfile struct {
	State  MetricState `json:"state"`
	Reason string      `json:"reason,omitempty"`
	Bytes  *int64      `json:"bytes,omitempty"`
}

// StatementProfile is one migration statement a profiled step executed.
type StatementProfile struct {
	// Label is the statement's attribution label, File#Index.
	Label     string `json:"label"`
	File      string `json:"file"`
	Index     int    `json:"index"`
	Total     int    `json:"total"`
	Statement string `json:"statement"`
	ElapsedNS int64  `json:"elapsed_ns"`
	Error     string `json:"error,omitempty"`
}

// LockProfile is the sampled lock trace of one step.
//
// It is a sample, not a log. Each lock is reported with bounds: the time
// between the first and last samples that saw it is a lower bound on how long
// it was held, and the time between the samples that bracket it, when there
// are such samples, is an upper bound. A lock held for less than the interval
// can be missed entirely, so the absence of a lock is never a claim.
type LockProfile struct {
	State  MetricState `json:"state"`
	Reason string      `json:"reason,omitempty"`
	// Samples is the number of samples taken, and FailedSamples the number
	// that returned an error. Both are present only when State is
	// [MetricMeasured] or [MetricPartial].
	Samples       *int `json:"samples,omitempty"`
	FailedSamples *int `json:"failed_samples,omitempty"`
	// Locks lists each observed lock span. When State is [MetricMeasured]
	// or [MetricPartial] it is non-nil, and JSON carries it as a list, empty
	// when no lock was seen. Otherwise it is nil and absent from JSON.
	Locks []ObservedLock `json:"locks,omitzero"`
}

// ObservedLock is one continuous run of samples in which a session held or
// waited for one lock.
type ObservedLock struct {
	// PID is the server process ID of the session that held or awaited the
	// lock.
	PID      int    `json:"pid"`
	LockType string `json:"lock_type"`
	Relation string `json:"relation,omitempty"`
	Mode     string `json:"mode"`
	Granted  bool   `json:"granted"`
	Samples  int    `json:"samples"`
	// AtLeastNS is the observed lower bound on how long the lock was held or
	// awaited. AtMostNS is the upper bound, absent when the span reaches the
	// first or the last sample of the step and is unbounded on that side.
	AtLeastNS int64  `json:"at_least_ns"`
	AtMostNS  *int64 `json:"at_most_ns,omitempty"`
	// BlocksWrites reports a mode that conflicts with INSERT, UPDATE and
	// DELETE on the relation.
	BlocksWrites bool `json:"blocks_writes,omitempty"`
	// Preexisting reports a relation that existed before the step, which is
	// a relation application traffic would have been using.
	Preexisting bool `json:"preexisting,omitempty"`
	// Workload reports a lock of the step's [Workload] rather than of the
	// step. [ProfileLimits.MaxBlocking] and a comparison with a baseline leave
	// it out.
	Workload bool `json:"workload,omitempty"`
	// HeldAfterStatement reports a lock seen after the statement that ran
	// last had completed, while its transaction had not: either the server
	// showed the session idle in its transaction, or a sample was sent and
	// answered between two statements of a migration file.
	HeldAfterStatement bool `json:"held_after_statement,omitempty"`
	// BlockedBy lists the sessions a waiting session waited for.
	BlockedBy []int `json:"blocked_by,omitempty"`
	// SeenDuring lists the statements, by label, or the step, during which a
	// sample saw the lock.
	SeenDuring []string `json:"seen_during,omitempty"`
}

// RewriteProfile is the rewrite evidence of one step.
type RewriteProfile struct {
	State  MetricState `json:"state"`
	Reason string      `json:"reason,omitempty"`
	// Count is every table rewrite the server announced during the step,
	// including one in a transaction that rolled back. It is present only
	// when State is [MetricMeasured] or [MetricPartial].
	Count *int64 `json:"count,omitempty"`
	// Tables lists the rewrites the server identified. When State is
	// [MetricMeasured] or [MetricPartial] it is non-nil, and JSON carries it
	// as a list, empty when the server identified none. Otherwise it is nil
	// and absent from JSON.
	Tables []RewrittenTable `json:"tables,omitzero"`
}

// StorageProfile lists the tables, TOAST relations and indexes that existed
// before a step and have new storage after it. New storage is evidence that
// the step copied the relation, with or without a rewrite event: a rewrite,
// CLUSTER, VACUUM FULL, TRUNCATE, REINDEX and SET TABLESPACE all produce it.
// A relation the step created or dropped is not listed.
type StorageProfile struct {
	State  MetricState `json:"state"`
	Reason string      `json:"reason,omitempty"`
	// Changed lists the relations by qualified name; a TOAST relation is
	// named after its table. When State is [MetricMeasured] it is non-nil,
	// and JSON carries it as a list, empty when nothing got new storage.
	// Otherwise it is nil and absent from JSON.
	Changed []string `json:"changed,omitzero"`
}

// RewrittenTable is one table the server rewrote.
type RewrittenTable struct {
	Table     string   `json:"table"`
	Reasons   []string `json:"reasons"`
	Statement string   `json:"statement,omitempty"`
}

// SizeProfile is the stored size of every relation before and after one
// step. A delta is stored-size growth. It is not the peak disk space the step
// needed: a rewrite holds the old and new copies at once and then frees one.
type SizeProfile struct {
	State  MetricState `json:"state"`
	Reason string      `json:"reason,omitempty"`
	// Tables lists every table that existed before or after the step. When
	// State is [MetricMeasured] it is non-nil, and JSON carries it as a
	// list. Otherwise it is nil and absent from JSON.
	Tables []TableSize `json:"tables,omitzero"`
	// BeforeBytes and AfterBytes sum every relation's stored size, and
	// GrowthBytes is their difference. All three are present only when State
	// is [MetricMeasured].
	BeforeBytes *int64 `json:"before_bytes,omitempty"`
	AfterBytes  *int64 `json:"after_bytes,omitempty"`
	GrowthBytes *int64 `json:"growth_bytes,omitempty"`
}

// TableSize is one table's stored size before and after a step. A table
// created by the step has no Before, and one it dropped has no After.
type TableSize struct {
	Table       string         `json:"table"`
	Before      *RelationBytes `json:"before,omitempty"`
	After       *RelationBytes `json:"after,omitempty"`
	GrowthBytes int64          `json:"growth_bytes"`
}

// RelationBytes splits a table's stored size by where it is kept.
type RelationBytes struct {
	Heap    int64 `json:"heap"`
	Indexes int64 `json:"indexes"`
	TOAST   int64 `json:"toast"`
	Total   int64 `json:"total"`
}

// ProfileViolation is a limit or requirement a case broke.
type ProfileViolation struct {
	Step  string `json:"step"`
	Rule  string `json:"rule"`
	Cause string `json:"cause"`
}

// validate refuses options that cannot be acted on.
func (o *ProfileOptions) validate() error {
	if o.Interval < 0 {
		return fmt.Errorf("%w: the sampling interval %s is negative", ErrProfileRefused, o.Interval)
	}
	for _, metric := range o.Require {
		if !slices.Contains(ProfileMetrics(), metric) {
			return fmt.Errorf("%w: unknown metric %q: want %s", ErrProfileRefused, metric, metricList())
		}
	}
	if err := o.Limits.validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrProfileRefused, err)
	}
	return nil
}

func metricList() string {
	names := make([]string, 0, len(ProfileMetrics()))
	for _, metric := range ProfileMetrics() {
		names = append(names, string(metric))
	}
	return strings.Join(names, ", ")
}

// interval is the sampling interval the options select.
func (o *ProfileOptions) interval() time.Duration {
	if o.Interval == 0 {
		return DefaultProfileInterval
	}
	return o.Interval
}

// reads reports whether one of the limits needs metric to be measured.
func (l *ProfileLimits) reads(metric ProfileMetric) bool {
	switch metric {
	case MetricLocks:
		return l.MaxBlocking != nil
	case MetricRewrites:
		return l.FailOnRewrite
	case MetricStorage:
		return l.FailOnStorageChange
	case MetricSizes:
		return l.MaxGrowthBytes != nil
	default:
		return false
	}
}

// Check reports, without connecting, whether a run of cases against dbURL can
// be profiled as o asks. A docker:// URL is read for the engine it would
// start. The runners call it before they provision anything; a command calls
// it earlier still, before it starts a container for the run.
//
// Each refusal, wrapping [ErrProfileRefused], is a run that would otherwise
// execute without measuring what it was asked to measure: the ephemeral SQLite
// default and every engine without a collector have nothing to sample, and a
// run in which no case marks a step has nothing to sample during.
func (o *ProfileOptions) Check(dbURL string, cases []Case) error {
	if err := o.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(dbURL) == "" {
		return fmt.Errorf(
			"%w: profiling needs a server with a collector to create each case's database on, "+
				"and the default ephemeral test database is SQLite", ErrProfileRefused)
	}
	// The dialect reader names the URL it reads --dev-url, which is not the
	// flag a test run takes, so its refusal is restated here.
	dialect, err := atlasurl.DialectFromURL(dbURL)
	if err != nil {
		return fmt.Errorf("%w: profiling has no collector, and the test database URL %s names no engine Ptah knows",
			ErrProfileRefused, dburldisplay.Format(dbURL))
	}
	if _, found := collectors.Lookup(dialect); !found {
		return fmt.Errorf("%w: profiling has no collector for %s",
			ErrProfileRefused, dialect)
	}
	if !slices.ContainsFunc(cases, Case.measured) {
		return fmt.Errorf("%w: no selected case marks a step with profile: true, so nothing would be measured",
			ErrProfileRefused)
	}
	return nil
}

// refuseUnprofilableRun refuses a profiled run before anything is
// provisioned. Beyond [ProfileOptions.Check], it refuses a server where the run
// cannot create a database, which leaves only the caller's database, and
// profiling never instruments that one. It connects to ask the server, so a
// role without the privilege is refused by name before the first case rather
// than failing when the first case's database is created.
func refuseUnprofilableRun(ctx context.Context, profile *ProfileOptions, dbURL string, cases []Case) error {
	if profile == nil {
		return nil
	}
	if err := profile.Check(dbURL, cases); err != nil {
		return err
	}
	if err := scratchdb.CanIsolate(ctx, dbURL); err != nil {
		return fmt.Errorf("%w: %w", ErrProfileRefused, err)
	}
	dialect, err := atlasurl.DialectFromURL(dbURL)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrProfileRefused, err)
	}
	service, _ := collectors.Lookup(dialect)
	err = service.CheckServer(ctx, dbURL)
	var refusal *profiling.Refusal
	switch {
	case errors.As(err, &refusal):
		return fmt.Errorf("%w: %w", ErrProfileRefused, err)
	case err != nil:
		return fmt.Errorf("check the profiling server: %w", err)
	}
	return nil
}
