package dbtest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"ptah.run/internal/atlasurl"
	"ptah.run/migration/internal/profiling"
	"ptah.run/migration/internal/profiling/collectors"
	"ptah.run/migration/internal/profiling/pgprofile"
	"ptah.run/migration/internal/stmttrace"
	"ptah.run/migration/seeder"
)

// sampleTimeout bounds one lock sample, so a server that stops answering
// cannot hold a step's measurement open forever.
const sampleTimeout = 10 * time.Second

// caseProfiler measures the profiled steps of one case through a collector
// session of its own.
//
// It is created for a case that marks a step and closed before the case's
// database is dropped, because a session still connected to a database keeps
// the server from dropping it.
type caseProfiler struct {
	walObserver profiling.WALObserver
	walState    measurementState
	options     *ProfileOptions
	collector   profiling.Collector
	profile     CaseProfile

	// rewriteState and rewriteReason are what the recorder install decided
	// for every step of the case.
	rewriteState  MetricState
	rewriteReason string

	// prepared is set once the first profiled step is about to run; steps
	// before it are preparation and steps after it are neither.
	prepared bool
	// revisionTables are the revision history tables the preparation's
	// migrate_to steps wrote, which the fingerprint leaves out.
	revisionTables []string
}

// openCaseProfiler connects the observer to the case's database and installs
// the rewrite recorder there.
func openCaseProfiler(ctx context.Context, options *ProfileOptions, url string) (*caseProfiler, error) {
	dialect, err := atlasurl.DialectFromURL(url)
	if err != nil {
		return nil, fmt.Errorf("profile: %w", err)
	}
	service, found := collectors.Lookup(dialect)
	if !found {
		return nil, fmt.Errorf("%w: profiling has no collector for %s",
			ErrProfileRefused, dialect)
	}
	collector, err := service.Open(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("profile: %w", err)
	}
	environment, err := collector.Environment(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("profile: %w", err), collector.Close())
	}
	p := &caseProfiler{
		options:   options,
		collector: collector,
		profile: CaseProfile{
			Environment: ProfileEnvironment{
				Engine:        environment.Engine,
				ServerVersion: environment.ServerVersion,
				Settings:      environment.Settings,
				IntervalNS:    int64(options.interval()),
			},
			Preparation: ProfilePreparation{Steps: make([]PreparationStep, 0), Tables: make([]TableFingerprint, 0)},
			Steps:       make([]StepProfile, 0),
		},
		rewriteState: MetricMeasured,
	}
	if err := collector.InstallRewriteRecorder(ctx); err != nil {
		p.rewriteState, p.rewriteReason = MetricUnavailable, err.Error()
		if errors.Is(err, profiling.ErrUnsupported) {
			p.rewriteState = MetricUnsupported
		}
	} else {
		p.profile.Environment.Instrumentation = []string{
			"schema " + pgprofile.Schema,
			"event trigger ptah_profile_table_rewrite",
		}
	}
	p.enableWAL(ctx)
	return p, nil
}

// finish applies the profile's limits to result, attaches the profile, and
// releases the observer session. The measurement is complete before the
// observer closes, so a failed close is a warning beside the case rather
// than an error in place of the report.
func (p *caseProfiler) finish(result *CaseResult) {
	p.finishUnprofiled()
	p.profile.Violations = p.evaluate()
	if p.options.Baseline != nil {
		baseline := findBaselineProfile(p.options.Baseline, result.Name)
		comparison, err := compareProfiles(baseline, &p.profile)
		if err != nil {
			p.profile.Violations = append(p.profile.Violations, ProfileViolation{Rule: "compare profile", Cause: err.Error()})
		} else {
			p.profile.Comparison = comparison
		}
	}
	if len(p.profile.Violations) > 0 {
		result.Passed = false
		result.ProfileFailed = true
	}
	result.Profile = &p.profile
	if err := p.close(); err != nil {
		result.Warnings = append(result.Warnings, "close the profile observer: "+err.Error())
	}
}

// close releases the observer session.
func (p *caseProfiler) close() error {
	if p == nil {
		return nil
	}
	return p.collector.Close()
}

// recordPreparation records a step that ran before the first profiled step.
func (p *caseProfiler) recordPreparation(index int, step Step, passed bool, r *runner) {
	if p.prepared {
		return
	}
	kind := stepKindName(step)
	prepared := PreparationStep{Index: index, Name: step.Name, Kind: kind, Passed: passed}
	switch {
	case step.Exec != "":
		prepared.SHA256 = digest(step.Exec)
		prepared.RowsAffected = r.lastRowsAffected
	case step.Seed != nil:
		prepared.Env = step.Seed.Env
		prepared.Files = fixtureFiles(r.lastSeed)
	case step.Dataset != nil:
		prepared.Dataset = r.lastDataset
	case step.MigrateTo != "":
		p.profile.Preparation.Baseline = strings.TrimSpace(step.MigrateTo)
		p.revisionTables = r.revisionTables
	}
	p.profile.Preparation.Steps = append(p.profile.Preparation.Steps, prepared)
}

// fixtureFiles lists the seed files a seed step applied.
func fixtureFiles(result *seeder.Result) []FixtureFile {
	if result == nil {
		return nil
	}
	files := make([]FixtureFile, 0, len(result.Applied))
	for _, seed := range result.Applied {
		files = append(files, FixtureFile{Name: seed.Path, SHA256: seed.Checksum})
	}
	return files
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// finishPreparation fingerprints the prepared rows, once, before the first
// profiled step. The read is not part of any step's measurement.
func (p *caseProfiler) finishPreparation(ctx context.Context) {
	if p.prepared {
		return
	}
	p.prepared = true
	fingerprints, err := p.collector.Fingerprint(ctx, p.revisionTables)
	if err != nil {
		p.profile.Preparation.TablesState = MetricFailed
		p.profile.Preparation.TablesReason = err.Error()
		return
	}
	p.profile.Preparation.TablesState = MetricMeasured
	p.profile.Preparation.ExcludedTables = fingerprints.Excluded
	for _, table := range fingerprints.Tables {
		p.profile.Preparation.Tables = append(p.profile.Preparation.Tables, TableFingerprint{
			Table: table.Table, Rows: table.Rows, Fingerprint: table.Fingerprint,
		})
	}
}

// finishUnprofiled records a case that stopped before its first profiled
// step: nothing was fingerprinted, because the rows the step would have run
// against were never complete.
func (p *caseProfiler) finishUnprofiled() {
	if p.prepared {
		return
	}
	p.prepared = true
	p.profile.Preparation.TablesState = MetricUnavailable
	p.profile.Preparation.TablesReason = noProfiledStep
}

// phaseBoundary joins the two phases of a sample that straddles a statement
// boundary.
const phaseBoundary = " .. "

// lockSample is one lock sample and what the runner was doing around it.
type lockSample struct {
	space, temporary byteSample
	sent, received   time.Time
	// during is the statement or step the sample was taken in. A sample
	// whose request and response straddle a statement boundary names both.
	during string
	locks  []profiling.Lock
	err    error
}

// stepTrace follows one profiled step: it is the statement tracer the
// migrator reports to, and it holds the label every sample reads.
type stepTrace struct {
	phase atomic.Pointer[string]

	mu         sync.Mutex
	statements []StatementProfile
	started    time.Time
}

func (t *stepTrace) setPhase(label string) { t.phase.Store(&label) }

func (t *stepTrace) currentPhase() string { return *t.phase.Load() }

// Started implements stmttrace.Tracer.
func (t *stepTrace) Started(stmt stmttrace.Statement) {
	t.mu.Lock()
	t.started = time.Now()
	t.mu.Unlock()
	t.setPhase(statementLabel(stmt))
}

// Finished implements stmttrace.Tracer.
func (t *stepTrace) Finished(stmt stmttrace.Statement, err error) {
	label := statementLabel(stmt)
	t.setPhase("after " + label)
	t.mu.Lock()
	defer t.mu.Unlock()
	profile := StatementProfile{
		Label: label, File: stmt.File, Index: stmt.Index, Total: stmt.Total,
		Statement: stmt.Text, ElapsedNS: int64(time.Since(t.started)),
	}
	if err != nil {
		profile.Error = err.Error()
	}
	t.statements = append(t.statements, profile)
}

func statementLabel(stmt stmttrace.Statement) string {
	return stmt.File + "#" + strconv.Itoa(stmt.Index)
}

// measure runs one profiled step, exactly once, and records what it did.
func (p *caseProfiler) measure(
	ctx context.Context,
	index int,
	step Step,
	run func(context.Context) (bool, string),
) (passed bool, detail string) {
	p.finishPreparation(ctx)
	stepProfile := StepProfile{Index: index, Name: step.Name, Kind: stepKindName(step)}
	stepLabel := "step " + strconv.Itoa(index)

	before, beforeErr := p.collector.Relations(ctx)
	mark, markErr := p.rewriteMark(ctx)
	walStart, walErr := p.readWAL(ctx)

	trace := &stepTrace{}
	trace.setPhase(stepLabel)
	samples := []lockSample{p.sample(ctx, trace)}
	stop := make(chan struct{})
	collected := make(chan []lockSample, 1)
	go func() { collected <- p.sampleUntil(ctx, trace, stop) }()

	started := time.Now()
	passed, detail = run(stmttrace.With(ctx, trace))
	stepProfile.ElapsedNS = int64(time.Since(started))

	close(stop)
	samples = append(samples, <-collected...)
	trace.setPhase("after " + stepLabel)
	samples = append(samples, p.sample(ctx, trace))

	// The step may have ended because the run was canceled. The rest of the
	// measurement reads the catalog, which is how the observer leaves the
	// database the way it found it, so it runs on a context the
	// cancellation does not reach, bounded the way cleanup is.
	finishCtx := ctx
	if ctx.Err() != nil {
		detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupGrace)
		defer cancel()
		finishCtx = detached
	}
	after, afterErr := p.collector.Relations(finishCtx)

	stepProfile.Outcome = "passed"
	switch {
	case ctx.Err() != nil:
		stepProfile.Outcome = "canceled"
	case !passed:
		stepProfile.Outcome = "failed"
	}
	trace.mu.Lock()
	stepProfile.Statements = trace.statements
	trace.mu.Unlock()

	sizesErr := errors.Join(beforeErr, afterErr)
	stepProfile.Locks = lockProfile(samples, before, ctx.Err())
	stepProfile.Sizes = sizeProfile(before, after, sizesErr)
	stepProfile.Storage = storageProfile(before, after, sizesErr)
	if evidence, ok := p.collector.(profiling.RelationEvidence); ok {
		if !evidence.RelationStorage() {
			stepProfile.Storage = StorageProfile{State: MetricUnsupported, Reason: "the engine does not expose a stable storage identity"}
		}
		if !evidence.RelationSizes() {
			stepProfile.Sizes = SizeProfile{State: MetricUnsupported, Reason: "the engine reports size estimates"}
		}
	}
	stepProfile.Rewrites = p.rewriteProfile(finishCtx, mark, markErr, before, after)
	stepProfile.PeakSpace = sampledPeak(samples, func(sample lockSample) byteSample { return sample.space }, ctx.Err())
	stepProfile.TemporarySpace = sampledPeak(samples, func(sample lockSample) byteSample { return sample.temporary }, ctx.Err())
	stepProfile.WAL = p.walProfile(finishCtx, walStart, walErr, stepProfile.Outcome)
	p.profile.Steps = append(p.profile.Steps, stepProfile)
	return passed, detail
}

// rewriteMark reads the recorder's position, when the recorder is installed.
func (p *caseProfiler) rewriteMark(ctx context.Context) (int64, error) {
	if p.rewriteState != MetricMeasured {
		return 0, nil
	}
	return p.collector.RewriteMark(ctx)
}

// sample takes one lock sample on a context the run's cancellation does not
// reach: a sample interrupted halfway leaves the observer session in a state
// the next sample cannot trust.
func (p *caseProfiler) sample(ctx context.Context, trace *stepTrace) lockSample {
	sample := lockSample{}
	sample.space, sample.temporary = p.sampleSpace(ctx)
	sampleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sampleTimeout)
	defer cancel()
	sample.sent = time.Now()
	phaseBefore := trace.currentPhase()
	sample.locks, sample.err = p.collector.Locks(sampleCtx)
	sample.received = time.Now()
	sample.during = phaseBefore
	if phaseAfter := trace.currentPhase(); phaseAfter != phaseBefore {
		sample.during = phaseBefore + phaseBoundary + phaseAfter
	}
	return sample
}

func (p *caseProfiler) sampleSpace(ctx context.Context) (peak, temporary byteSample) {
	observer, ok := p.collector.(profiling.SpaceObserver)
	if !ok {
		unsupported := byteSample{err: profiling.ErrUnsupported}
		return unsupported, unsupported
	}
	sampleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sampleTimeout)
	defer cancel()
	peak.bytes, peak.err = observer.DatabaseBytes(sampleCtx)
	temporary.bytes, temporary.err = observer.TemporaryBytes(sampleCtx)
	return peak, temporary
}

// sampleUntil samples at the configured interval until stop closes. A sample
// in flight when stop closes completes; none starts after it.
func (p *caseProfiler) sampleUntil(ctx context.Context, trace *stepTrace, stop <-chan struct{}) []lockSample {
	ticker := time.NewTicker(p.options.interval())
	defer ticker.Stop()
	var samples []lockSample
	for {
		select {
		case <-stop:
			return samples
		case <-ticker.C:
			samples = append(samples, p.sample(ctx, trace))
		}
	}
}

// lockKey identifies one lock across samples.
type lockKey struct {
	pid      int
	lockType string
	relation uint32
	object   string
	mode     string
	granted  bool
}

func keyOf(lock profiling.Lock) lockKey {
	return lockKey{lock.PID, lock.LockType, lock.Relation, lock.Object, lock.Mode, lock.Granted}
}

// lockProfile turns samples into lock spans with the bounds the samples
// support and nothing more.
func lockProfile(samples []lockSample, before []profiling.Relation, interrupted error) LockProfile {
	profile := LockProfile{Locks: make([]ObservedLock, 0)}
	var firstErr error
	var order []lockKey
	var taken, failed int
	seen := make(map[lockKey]bool)
	for _, sample := range samples {
		taken++
		if sample.err != nil {
			failed++
			if firstErr == nil {
				firstErr = sample.err
			}
			continue
		}
		for _, lock := range sample.locks {
			if key := keyOf(lock); !seen[key] {
				seen[key] = true
				order = append(order, key)
			}
		}
	}
	relationIDs := make(map[uint32]bool)
	relationNames := make(map[string]bool)
	for _, relation := range before {
		relationIDs[relation.ID] = true
		relationNames[relation.Name] = true
	}
	for _, key := range order {
		profile.Locks = append(profile.Locks, lockSpans(samples, key, relationIDs, relationNames)...)
	}

	profile.State = MetricMeasured
	switch {
	case failed == taken:
		return LockProfile{
			State:  MetricFailed,
			Reason: fmt.Sprintf("every one of %d samples failed: %v", taken, firstErr),
		}
	case interrupted != nil:
		profile.State = MetricPartial
		profile.Reason = "the run was canceled during the step, and sampling stopped with it"
	case failed > 0:
		profile.State = MetricPartial
		profile.Reason = fmt.Sprintf("%d of %d samples failed: %v", failed, taken, firstErr)
	}
	profile.Samples, profile.FailedSamples = new(taken), new(failed)
	return profile
}

// afterStatement reports whether a sample was sent and answered while the
// runner had finished a statement and not started the next one. A lock seen
// then outlived the statement that ran last; the server's own view of that is
// a session idle in its transaction, which a sample can only catch when the
// migrator happens to be idle too.
func afterStatement(during string) bool {
	return strings.HasPrefix(during, "after ") && !strings.Contains(during, phaseBoundary)
}

// lockSpans finds the continuous runs of samples that saw key.
func lockSpans(samples []lockSample, key lockKey, existed map[uint32]bool, names map[string]bool) []ObservedLock {
	var spans []ObservedLock
	var open *ObservedLock
	first, last, previousAbsent := -1, -1, -1
	closeSpan := func(nextAbsent int) {
		open.AtLeastNS = max(0, int64(samples[last].sent.Sub(samples[first].received)))
		if previousAbsent >= 0 && nextAbsent >= 0 {
			open.AtMostNS = new(int64(samples[nextAbsent].received.Sub(samples[previousAbsent].sent)))
		}
		spans = append(spans, *open)
		open = nil
	}
	for i, sample := range samples {
		if sample.err != nil {
			continue
		}
		index := slices.IndexFunc(sample.locks, func(lock profiling.Lock) bool { return keyOf(lock) == key })
		if index < 0 {
			if open != nil {
				closeSpan(i)
			}
			previousAbsent = i
			continue
		}
		lock := sample.locks[index]
		if open == nil {
			open = &ObservedLock{
				PID: lock.PID, LockType: lock.LockType, Relation: lock.RelationName, Mode: lock.Mode,
				Granted: lock.Granted, BlocksWrites: lock.BlocksWrites,
				Preexisting: lock.Relation != 0 && existed[lock.Relation] || lock.Relation == 0 && names[lock.RelationName],
			}
			first = i
		}
		last = i
		open.Samples++
		if lock.SessionState == profiling.SessionIdleInTransaction || afterStatement(sample.during) {
			open.HeldAfterStatement = true
		}
		for _, pid := range lock.BlockedBy {
			if !slices.Contains(open.BlockedBy, pid) {
				open.BlockedBy = append(open.BlockedBy, pid)
			}
		}
		if !slices.Contains(open.SeenDuring, sample.during) {
			open.SeenDuring = append(open.SeenDuring, sample.during)
		}
	}
	if open != nil {
		closeSpan(-1)
	}
	return spans
}

// rewriteProfile reports the rewrites recorded during the step.
func (p *caseProfiler) rewriteProfile(
	ctx context.Context,
	mark int64,
	markErr error,
	before, after []profiling.Relation,
) RewriteProfile {
	profile := RewriteProfile{State: p.rewriteState, Reason: p.rewriteReason}
	if p.rewriteState != MetricMeasured {
		return profile
	}
	if markErr != nil {
		return RewriteProfile{State: MetricFailed, Reason: markErr.Error()}
	}
	rewrites, err := p.collector.RewritesSince(ctx, mark)
	if err != nil {
		return RewriteProfile{State: MetricFailed, Reason: err.Error()}
	}
	names := relationNames(before, after)
	profile.Count = new(rewrites.Count)
	profile.Tables = make([]RewrittenTable, 0, len(rewrites.Events))
	for _, event := range rewrites.Events {
		name, found := names[event.Relation]
		if !found {
			name = "relation " + strconv.FormatUint(uint64(event.Relation), 10)
		}
		profile.Tables = append(profile.Tables, RewrittenTable{
			Table: name, Reasons: event.Reasons, Statement: event.Statement,
		})
	}
	if identified := int64(len(rewrites.Events)); rewrites.Count > identified {
		profile.State = MetricPartial
		profile.Reason = fmt.Sprintf(
			"%d of %d rewrites ran in a transaction that rolled back, so the server identified no table for them",
			rewrites.Count-identified, rewrites.Count)
	}
	return profile
}

// relationNames maps relation IDs to names, preferring the name after the
// step.
func relationNames(before, after []profiling.Relation) map[uint32]string {
	names := make(map[uint32]string)
	for _, relation := range slices.Concat(before, after) {
		names[relation.ID] = displayName(relation)
	}
	return names
}

func displayName(relation profiling.Relation) string {
	switch relation.Kind {
	case profiling.RelationTOAST:
		return relation.Table + " (TOAST)"
	case profiling.RelationIndex:
		return relation.Name + " (index)"
	default:
		return relation.Name
	}
}

// storageChanged lists the relations present before and after the step whose
// storage identity differs, matched by [storageKey].
func storageChanged(before, after []profiling.Relation) []string {
	prior := make(map[string]profiling.Relation)
	for _, relation := range before {
		prior[storageKey(relation)] = relation
	}
	changed := make([]string, 0)
	for _, relation := range after {
		old, found := prior[storageKey(relation)]
		if found && (old.Storage != relation.Storage || old.ID != relation.ID) {
			changed = append(changed, displayName(relation))
		}
	}
	return changed
}

// storageKey identifies a relation across a step. A table keeps its ID
// through a rewrite. A TOAST relation is replaced with the table's new
// storage, so it is matched by its table's ID. An index can be replaced under
// its name -- REINDEX CONCURRENTLY, or a rebuild after a column type change --
// so it is matched by its table's ID and its qualified name. The table is
// matched by ID rather than name: a table renamed away, or dropped, and a new
// one created under its name, copies no relation.
func storageKey(relation profiling.Relation) string {
	table := strconv.FormatUint(uint64(relation.TableID), 10)
	switch relation.Kind {
	case profiling.RelationTOAST:
		return "toast of " + table
	case profiling.RelationIndex:
		return "index of " + table + " " + relation.Name
	default:
		return strconv.FormatUint(uint64(relation.ID), 10)
	}
}

// storageProfile reports the relations the step gave new storage, read from
// the same snapshots as the sizes.
func storageProfile(before, after []profiling.Relation, err error) StorageProfile {
	if err != nil {
		return StorageProfile{State: MetricFailed, Reason: err.Error()}
	}
	return StorageProfile{State: MetricMeasured, Changed: storageChanged(before, after)}
}

// sizeProfile compares two snapshots table by table.
func sizeProfile(before, after []profiling.Relation, err error) SizeProfile {
	if err != nil {
		return SizeProfile{State: MetricFailed, Reason: err.Error()}
	}
	profile := SizeProfile{State: MetricMeasured, Tables: make([]TableSize, 0)}
	beforeTables, beforeOrder := tableBytes(before)
	afterTables, afterOrder := tableBytes(after)
	names := relationNames(before, after)
	ids := slices.Concat(beforeOrder, afterOrder)
	slices.Sort(ids)
	for _, id := range slices.Compact(ids) {
		size := TableSize{Table: names[id]}
		if bytes, found := beforeTables[id]; found {
			size.Before = &bytes
			size.GrowthBytes -= bytes.Total
		}
		if bytes, found := afterTables[id]; found {
			size.After = &bytes
			size.GrowthBytes += bytes.Total
		}
		profile.Tables = append(profile.Tables, size)
	}
	// Ordered by name rather than by ID, so two runs list the same tables in
	// the same order although the server numbers them differently.
	slices.SortStableFunc(profile.Tables, func(a, b TableSize) int { return strings.Compare(a.Table, b.Table) })
	var beforeBytes, afterBytes int64
	for _, relation := range before {
		beforeBytes += relation.Bytes
	}
	for _, relation := range after {
		afterBytes += relation.Bytes
	}
	profile.BeforeBytes, profile.AfterBytes = new(beforeBytes), new(afterBytes)
	profile.GrowthBytes = new(afterBytes - beforeBytes)
	return profile
}

// tableBytes sums one snapshot per table, keyed by table ID, and returns the
// table IDs.
func tableBytes(relations []profiling.Relation) (map[uint32]RelationBytes, []uint32) {
	tables := make(map[uint32]RelationBytes)
	var order []uint32
	for _, relation := range relations {
		if relation.Kind == profiling.RelationTable {
			tables[relation.ID] = RelationBytes{Heap: relation.Bytes, Total: relation.Bytes}
			order = append(order, relation.ID)
		}
	}
	for _, relation := range relations {
		bytes, found := tables[relation.TableID]
		if relation.Kind == profiling.RelationTable || !found {
			continue
		}
		switch relation.Kind {
		case profiling.RelationIndex:
			bytes.Indexes += relation.Bytes
		case profiling.RelationTOAST:
			bytes.TOAST += relation.Bytes
		}
		bytes.Total += relation.Bytes
		tables[relation.TableID] = bytes
	}
	return tables, order
}

// evaluate checks every profiled step against the limits and requirements,
// and returns what the case broke.
func (p *caseProfiler) evaluate() []ProfileViolation {
	var violations []ProfileViolation
	for _, step := range p.profile.Steps {
		label := "step " + strconv.Itoa(step.Index)
		if step.Name != "" {
			label += " " + strconv.Quote(step.Name)
		}
		states := map[ProfileMetric]measurementState{
			MetricLocks:          {step.Locks.State, step.Locks.Reason},
			MetricRewrites:       {step.Rewrites.State, step.Rewrites.Reason},
			MetricStorage:        {step.Storage.State, step.Storage.Reason},
			MetricSizes:          {step.Sizes.State, step.Sizes.Reason},
			MetricPeakSpace:      byteProfileState(step.PeakSpace),
			MetricTemporarySpace: byteProfileState(step.TemporarySpace),
			MetricWAL:            byteProfileState(step.WAL),
		}
		for _, metric := range ProfileMetrics() {
			if got := states[metric]; p.options.required(metric) && got.state != MetricMeasured {
				violations = append(violations, ProfileViolation{
					Step: label, Rule: "require " + string(metric),
					Cause: fmt.Sprintf("%s is %s: %s", metric, got.state, got.reason),
				})
			}
		}
		violations = append(violations, p.limitViolations(label, step)...)
	}
	return violations
}

func (p *caseProfiler) limitViolations(label string, step StepProfile) []ProfileViolation {
	var violations []ProfileViolation
	limits := p.options.Limits
	if limit := limits.MaxBlocking; limit != nil {
		for _, lock := range step.Locks.Locks {
			// A waiting request blocks writers too: PostgreSQL queues every
			// later conflicting request behind it.
			if !lock.BlocksWrites || !lock.Preexisting {
				continue
			}
			if *limit > 0 && time.Duration(lock.AtLeastNS) <= *limit {
				continue
			}
			state := "held"
			if !lock.Granted {
				state = "awaited"
			}
			violations = append(violations, ProfileViolation{
				Step: label, Rule: "max blocking " + limit.String(),
				Cause: fmt.Sprintf("%s on %s was observed %s for at least %s", lock.Mode, lock.Relation, state,
					durationText(lock.AtLeastNS)),
			})
		}
	}
	if count := step.Rewrites.Count; limits.FailOnRewrite && count != nil && *count > 0 {
		tables := make([]string, 0, len(step.Rewrites.Tables))
		for _, table := range step.Rewrites.Tables {
			tables = append(tables, table.Table)
		}
		cause := fmt.Sprintf("%d table rewrite(s)", *count)
		if len(tables) > 0 {
			cause += ": " + strings.Join(tables, ", ")
		}
		violations = append(violations, ProfileViolation{Step: label, Rule: "fail on rewrite", Cause: cause})
	}
	if changed := step.Storage.Changed; limits.FailOnStorageChange && len(changed) > 0 {
		violations = append(violations, ProfileViolation{
			Step: label, Rule: "fail on storage change",
			Cause: "new storage for " + strings.Join(changed, ", "),
		})
	}
	if limit, growth := limits.MaxGrowthBytes, step.Sizes.GrowthBytes; limit != nil && growth != nil && *growth > *limit {
		violations = append(violations, ProfileViolation{
			Step: label, Rule: "max growth " + formatBytes(*limit),
			Cause: "stored size grew by " + formatBytes(*growth),
		})
	}
	return violations
}

// stepKindName is the YAML key of the action a step performs.
func stepKindName(step Step) string {
	kind, _ := step.kind()
	names := map[stepKind]string{
		stepKindMigrateTo:       "migrate_to",
		stepKindApplySchema:     "apply_schema",
		stepKindExec:            "exec",
		stepKindSeed:            "seed",
		stepKindDataset:         "dataset",
		stepKindAssert:          "assert",
		stepKindEstablishSchema: "establish_schema",
		stepKindApplyPlan:       "apply_plan",
		stepKindExternal:        "external",
		stepKindScript:          "script",
		stepKindLog:             "log",
	}
	return names[kind]
}
