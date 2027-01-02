// Package embedengine runs a backfill: it reads the source, canonicalizes what
// it read, asks the provider, and commits the vectors with the checkpoint that
// records them.
//
// Every part it composes already exists and is tested on its own. What this
// package adds is the ORDER, and the order is where a resumable migration is
// won or lost -- a checkpoint written before the vectors it claims produces a
// resumed run that skips them, and nothing about the resumed run looks wrong
// (stokaro/ptah#2068).
package embedengine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedprovider"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// Source is where the rows come from.
type Source interface {
	// Scan returns the rows after a cursor, in key order, and the cursor to
	// resume from.
	//
	// Keyset rather than offset: an offset over a table that changes during a
	// scan taking hours silently skips and repeats rows, and neither shows up
	// in a count.
	Scan(ctx context.Context, after []string, limit int) (Page, error)
}

// Page is one keyset page.
type Page struct {
	// Rows are the source rows, in key order.
	Rows []embedgen.Row
	// Versions are the rows' source versions, positionally, and may be empty
	// under a strategy that establishes none.
	Versions []string
	// Cursor is the key to resume after, and is what the next Scan is given.
	Cursor []string
	// Done reports that the scan reached the end of the snapshot. It is
	// separate from an empty page because a filtered scan can answer with no
	// rows and still have more to read.
	Done bool
}

// Target is where the vectors go.
type Target interface {
	// Commit writes a batch's target writes AND the run that checkpoints them,
	// in one transaction, refusing a stale fencing token.
	//
	// One method rather than two, because two is the bug: a caller given
	// separate Write and Checkpoint calls will eventually make them separate
	// transactions, and the resumed run then skips whichever half did not land.
	// The signature is the guarantee, and it is why the engine never saves a
	// checkpoint through the store -- a second write would be a second
	// transaction, which is the thing this interface exists to prevent.
	//
	// It returns an error satisfying errors.Is(err, embedstore.ErrConflict)
	// when another worker has taken the run over. That check belongs here
	// rather than in the engine because it has to happen inside the same
	// transaction: a token read before the write is a token that can go stale
	// before the write lands.
	Commit(ctx context.Context, writes []embedrun.TargetWrite, run embedrun.Run) error
}

// Errors a caller distinguishes.
var (
	// ErrAborted is a run that stopped because its context was canceled.
	//
	// The spelling is the repository's American English, and it matters more
	// here than in a comment: this string is what an operator reads after every
	// Ctrl-C now that an interrupt reports itself rather than whichever
	// subsystem was mid-request (stokaro/ptah#2649).
	ErrAborted = errors.New("the run was canceled")
	// ErrFenced is a run another worker took over.
	ErrFenced = errors.New("the run was taken over by another worker")
	// ErrStalled is a source whose cursor does not move.
	//
	// It is a contract violation rather than an unlucky page: a scan that
	// answers from the same position forever makes the engine embed one page
	// of rows until somebody notices the provider bill, and every count in the
	// run keeps rising while the corpus does not grow.
	ErrStalled = errors.New("the source did not advance past the cursor it was given")
)

// Engine drives one run.
type Engine struct {
	// Spec is what is being built.
	Spec embedgen.Spec
	// Source, Provider, Target and Store are what it works through.
	Source   Source
	Provider embedprovider.Provider
	Target   Target
	Store    embedstore.Store
	// Bounds limit what one batch may hold.
	Bounds embedrun.BatchBounds
	// Worker names this process in the lease and in the audit trail.
	Worker string
}

// now answers the current time.
// claimLease is how long a claim is good for.
//
// The lease says who SHOULD be working; the fencing token the claim issues says
// who may still commit. A lease that expires does not stop the holder -- only a
// later claim does, by moving the token past it.
//
// Long enough that an ordinary batch does not outlive it, short enough that a
// worker which died leaves a lease somebody can see has lapsed. It bounds
// nothing on its own: what stops a lapsed holder committing is a later claim
// moving the fencing token, not the clock.
const claimLease = 15 * time.Minute

// claim takes the run for this worker and persists the token that fences the
// last holder.
//
// Before any work rather than after it. The fencing token is enforced in the
// store's own WHERE clause, so a worker whose token is behind is refused at the
// moment it commits -- but only if somebody moved the token, and until
// stokaro/ptah#2474 nobody did: `prepare` wrote 1 into the run and every verb
// read it back unchanged. The mechanism was real and the event that exercises
// it did not occur.
//
// The claim is saved before the loop starts, because a claim this process holds
// and the store does not is a claim that fences nobody.
func (e *Engine) claim(ctx context.Context, runID string) (embedrun.Run, int64, error) {
	// Claim advances the fencing token. A mismatched invocation must
	// leave the worker that holds the run in control.
	existing, err := e.Store.Run(ctx, runID)
	if err != nil {
		return embedrun.Run{}, 0, err
	}
	if err := existing.DescribesGeneration(e.Spec.Identity().Digest); err != nil {
		return embedrun.Run{}, 0, err
	}
	run, token, err := e.runs().Claim(ctx, runID)
	if err != nil {
		return embedrun.Run{}, 0, err
	}
	// The one place both facts are in hand, and every loop this engine runs
	// passes through it. A backfill handed a specification for a generation the
	// run was not prepared for either resumed a finished run and embedded
	// nothing, or wrote a foreign generation's identity into this run's column
	// (stokaro/ptah#2637).
	if err := run.CheckPause(); err != nil {
		return embedrun.Run{}, 0, err
	}
	if err := run.DescribesGeneration(e.Spec.Identity().Digest); err != nil {
		return embedrun.Run{}, 0, err
	}
	return run, token, nil
}

// runs is the store-only half of this engine, which is also what the pause and
// resume verbs hold. One claim implementation rather than two, because a second
// one that forgot to save would fence nobody and look identical from here.
func (e *Engine) runs() Runs {
	return Runs{Store: e.Store, Worker: e.Worker}
}

// Backfill runs the scan-embed-commit loop until the source is exhausted.
//
// It returns the run as the store last accepted it, so a caller that stopped
// early can see exactly how far the work got rather than how far this process
// believed it got.
func (e *Engine) Backfill(ctx context.Context, runID string) (embedrun.Run, embedrun.Progress, error) {
	run, token, err := e.claim(ctx, runID)
	if err != nil {
		return embedrun.Run{}, embedrun.Progress{}, err
	}
	// What THIS invocation did, which is not what the run has done. The run's
	// counters are cumulative and a verb printing them as its own work told an
	// operator that a catch-up which processed nothing had processed the
	// backfill's rows -- so the documented completion signal, "0 changed
	// rows", was unreachable on any run whose backfill scanned anything
	// (stokaro/ptah#2645).
	started := run.Progress
	final, err := e.backfillLoop(ctx, runID, run, token)
	return final, progressSince(started, final.Progress), err
}

// backfillLoop is the scan-embed-commit loop itself.
//
// Separated from [Engine.Backfill] so that every way out of it -- an abort, a
// failure, a stall, exhaustion -- passes through one place that can subtract
// what the run had done before from what it has done now. Seven returns, and a
// per-return subtraction would be seven chances to forget one.
func (e *Engine) backfillLoop(
	ctx context.Context, runID string, run embedrun.Run, token int64,
) (embedrun.Run, error) {
	for {
		if err := ctx.Err(); err != nil {
			// Stopping is not failing. The run is durable at its last
			// checkpoint and another process can pick it up, so this returns
			// what is on disk rather than marking the run failed.
			return e.reload(context.WithoutCancel(ctx), runID, errors.Join(ErrAborted, err))
		}
		page, err := e.Source.Scan(ctx, run.Cursor, e.Bounds.MaxRows)
		if err != nil {
			return e.fail(ctx, run, token, "source", err)
		}
		if stalled(run.Cursor, page) {
			// Checked before the page is embedded rather than after, because
			// after is a page of provider spend later and the answer is
			// already knowable: a scan told to start past a key must not hand
			// that key back.
			return e.fail(ctx, run, token, "source", fmt.Errorf("%w: %v", ErrStalled, run.Cursor))
		}
		run, err = e.advancePast(ctx, run, token, page)
		if err != nil {
			return run, err
		}
		run, err = e.recordWalkEnd(ctx, run, page)
		if err != nil {
			return run, err
		}
		if page.Done {
			return run, nil
		}
	}
}

// recordWalkEnd writes whether this page was the last one.
//
// The fact is the backfill's alone: nothing else in the lifecycle can see a
// scan run off the end of the source, and every attempt to derive it from the
// phase was wrong in one direction or the other (stokaro/ptah#2649 finding 3).
// It follows the page in both directions, so a completed walk given more to do
// clears it on the first page that is not the last.
//
// Written outside the checkpoint transaction, which is safe here and is not
// safe for a checkpoint. A checkpoint and the vectors it accounts for must land
// together or a resumed run repeats or skips work; this records nothing a
// resume needs -- the cursor already says where to start -- so a process that
// dies between the last checkpoint and this write leaves the flag false, which
// is the conservative answer. Verification then reports an incomplete snapshot
// for a walk that had finished, and the next backfill sets it: an operator is
// told to do something harmless rather than told nothing.
func (e *Engine) recordWalkEnd(
	ctx context.Context, run embedrun.Run, page Page,
) (embedrun.Run, error) {
	if run.SnapshotDone == page.Done {
		return run, nil
	}
	run.SnapshotDone = page.Done
	run.UpdatedAt = time.Now()
	err := e.Store.SaveRun(ctx, run)
	if errors.Is(err, embedstore.ErrConflict) {
		// A worker took the run over between the last checkpoint and this
		// write. That is a handoff rather than a fault, and it is reported the
		// way every other write in this engine reports it -- reloading the
		// store's copy and answering ErrFenced. Left as a generic error, a
		// healthy takeover surfaced as a failed backfill naming a bookkeeping
		// call, which is neither what happened nor something an operator can
		// act on.
		return e.refused(ctx, run.ID, run.FencingToken)
	}
	if err != nil {
		return run, fmt.Errorf("record the end of the walk: %w", err)
	}
	return run, nil
}

// stalled reports whether a page failed to move past the cursor it was given.
//
// A scan asked to start after a key that answers with that key has not moved,
// and the loop cannot tell that from progress: the rows are real, the batch
// embeds, the counts rise. Only the cursor it was handed says otherwise.
func stalled(after []string, page Page) bool {
	if page.Done {
		return false
	}
	if len(page.Rows) == 0 {
		// A page with no rows has to say where it got to, and it has to be
		// somewhere new. One that says nothing, or says the position it was
		// handed, leaves the next scan asking the same question.
		return len(page.Cursor) == 0 || slices.Equal(page.Cursor, after)
	}
	return slices.ContainsFunc(page.Rows, func(row embedgen.Row) bool {
		return slices.Equal(row.Key, after)
	})
}

// advancePast handles one page, whether or not it has rows in it.
//
// A page with no rows is not the end of the scan: a filter that matches nothing
// for a stretch answers exactly that, and the position it reached still has to
// become durable or the next scan reads the same stretch again.
func (e *Engine) advancePast(
	ctx context.Context, run embedrun.Run, token int64, page Page,
) (embedrun.Run, error) {
	if len(page.Rows) > 0 {
		return e.processPage(ctx, run, token, page)
	}
	if page.Done {
		return run, nil
	}
	// A page that is not done and has no cursor was refused above, so what
	// reaches here always has somewhere to record.
	return e.commitProgress(ctx, run, token, nil, embedrun.BatchOutcome{
		Cursor: page.Cursor, TargetCommitted: true, DeletesCommitted: true,
	})
}

// processPage embeds one page request by request, and commits the source rows
// each request completes.
//
// A batch is what one request holds, so the chunks of one source row can span
// several. They are committed together, once the last of them is embedded. The
// target decides per source row whether a write is new, and reads the second
// part of a row as the work it already stored. So a row committed in parts
// keeps the first part only, and the checkpoint of that commit would send a
// resumed run past it.
func (e *Engine) processPage(
	ctx context.Context, run embedrun.Run, token int64, page Page,
) (embedrun.Run, error) {
	rows, err := e.prepare(page)
	if err != nil {
		return e.fail(ctx, run, token, "canonicalization", err)
	}
	batches, err := embedrun.Assemble(rows, e.Bounds)
	if err != nil {
		return e.fail(ctx, run, token, "batching", err)
	}
	var held []embedrun.TargetWrite
	var spent embedrun.BatchOutcome
	for index, batch := range batches {
		writes, outcome, err := e.embed(ctx, batch, &run.ResolvedModel)
		addProviderUsage(&spent, outcome)
		if err != nil {
			return e.failAfter(ctx, run, token, "provider", err, spent)
		}
		held = append(held, writes...)

		complete := len(held)
		if index+1 < len(batches) {
			complete = completeWrites(held, batches[index+1].Rows[0].Key)
		}
		if complete == 0 {
			continue
		}
		run, err = e.commitProgress(ctx, run, token, held[:complete], commitOutcome(held[:complete], spent))
		if err != nil {
			return run, err
		}
		held, spent = held[complete:], embedrun.BatchOutcome{}
	}
	return run, nil
}

// completeWrites counts the leading writes whose source row holds no chunk in
// the next request, which starts at the key next.
func completeWrites(writes []embedrun.TargetWrite, next []string) int {
	complete := len(writes)
	for complete > 0 && slices.Equal(writes[complete-1].Key, next) {
		complete--
	}
	return complete
}

// commitOutcome describes one commit of the backfill: the rows it writes, and
// the tokens spent since the previous commit. The cursor is the key of its
// last source row, which is stored whole.
func commitOutcome(writes []embedrun.TargetWrite, spent embedrun.BatchOutcome) embedrun.BatchOutcome {
	outcome := embedrun.BatchOutcome{
		Cursor: writes[len(writes)-1].Key,

		PromptTokens:     spent.PromptTokens,
		TotalTokens:      spent.TotalTokens,
		UsageReported:    spent.UsageReported,
		TargetCommitted:  true,
		DeletesCommitted: true,
	}
	countSourceRows(&outcome, writes)
	return outcome
}

// A commit contains whole source rows. Each row has one ordinal zero,
// including a skip, regardless of how many provider requests it spans.
func countSourceRows(outcome *embedrun.BatchOutcome, writes []embedrun.TargetWrite) {
	for _, write := range writes {
		if write.Ordinal != 0 {
			continue
		}
		outcome.RowsScanned++
		if write.Kind == embedrun.WriteSkip {
			outcome.RowsSkipped++
		} else {
			outcome.RowsEmbedded++
		}
	}
}

// prepare canonicalizes a page's rows and hashes their inputs.
//
// One source row can produce several batch rows, one per chunk, and they all
// carry the SAME input hash -- the hash of the whole canonical input rather
// than of the piece. That is what makes "this row's work has already been
// done" a question about the row, which is the only level the write path
// decides at (ADR 0017 section 3.2).
func (e *Engine) prepare(page Page) ([]embedrun.BatchRow, error) {
	// A provider verification page cannot split a key. Check its limit
	// before either backfill or catch-up pays for the first chunk.
	var limit int
	if bounded, ok := e.Target.(interface{ MaxChunksPerKey() int }); ok {
		limit = bounded.MaxChunksPerKey()
	}
	rows := make([]embedrun.BatchRow, 0, len(page.Rows))
	for index, row := range page.Rows {
		set, err := e.Spec.CanonicalInputs(row)
		if err != nil {
			return nil, fmt.Errorf("canonicalize row %v: %w", row.Key, err)
		}
		if limit > 0 && len(set.Chunks) > limit {
			return nil, fmt.Errorf("key %v needs %d chunks, provider verification limit is %d: increase max_input_bytes or reduce overlap_bytes", row.Key, len(set.Chunks), limit)
		}
		hash := e.Spec.SourceInputHash(set.Whole)
		version := versionAt(page.Versions, index)
		for _, chunk := range set.Chunks {
			rows = append(rows, embedrun.BatchRow{
				Key:        row.Key,
				Input:      chunk.Text,
				Ordinal:    chunk.Ordinal,
				Version:    version,
				InputHash:  hash,
				Skipped:    set.Whole.Skipped,
				SkipReason: set.Whole.SkipReason,
			})
		}
	}
	return rows, nil
}

// versionAt reads a row's version, tolerating a strategy that establishes none.
func versionAt(versions []string, index int) string {
	if index >= len(versions) {
		return ""
	}
	return versions[index]
}

// commitProgress writes what the provider answered and the checkpoint that
// records it, in that one transaction, and then says so in the trail.
//
// The order is the whole point of the package: embed, then write the vectors
// and the checkpoint together, then record the event. A checkpoint that moved
// first would leave a resumed run past rows nothing embedded.
func (e *Engine) commitProgress(
	ctx context.Context,
	run embedrun.Run,
	token int64,
	writes []embedrun.TargetWrite,
	outcome embedrun.BatchOutcome,
) (embedrun.Run, error) {
	if err := run.Checkpoint(token, outcome); err != nil {
		return run, fmt.Errorf("checkpoint: %w", err)
	}
	run.UpdatedAt = time.Now()

	if err := e.Target.Commit(ctx, writes, run); err != nil {
		if errors.Is(err, embedstore.ErrConflict) {
			// Another worker holds the run. This one's transaction did not
			// land, and what it must not do is keep going.
			return e.refused(ctx, run.ID, token)
		}
		// The vectors and the checkpoint were one transaction, so neither
		// landed. The in-memory run has already advanced past them, which is
		// why the store's copy is what gets reloaded rather than trusted here.
		// The tokens are spent all the same.
		return e.failAfter(ctx, run, token, "target", err, outcome)
	}
	// The transaction this records has already committed, so the event is
	// written on a context neither the caller's cancellation nor its deadline
	// can reach. `context.WithoutCancel` drops both -- measured on Go 1.27:
	// the returned context reports no deadline, its Done channel is nil, and
	// its Err stays nil after the parent's deadline has passed.
	//
	// An interrupt arriving here otherwise printed `append event: context
	// canceled` about a checkpoint that landed, and left the trail missing the
	// one entry that says it did.
	if err := e.Store.AppendEvent(context.WithoutCancel(ctx),
		embedrun.NewEvent(&run, embedrun.EventCheckpoint, e.Worker, "")); err != nil {
		return run, fmt.Errorf("the batch is committed, and its audit event was not written: %w", err)
	}
	return run, nil
}

// embed asks the provider for one batch and turns the answer into writes. The
// outcome holds what the request embedded and spent; the caller decides what
// one commit covers, and states its cursor.
func (e *Engine) embed(
	ctx context.Context, batch embedrun.Batch, resolved *string,
) ([]embedrun.TargetWrite, embedrun.BatchOutcome, error) {
	inputs := embeddableInputs(batch)
	var outcome embedrun.BatchOutcome
	var result embedprovider.Result
	if len(inputs) > 0 {
		answered, err := e.Provider.Embed(ctx, inputs)
		if err != nil {
			return nil, embedrun.BatchOutcome{}, err
		}
		cosine := e.Spec.Target.Metric == embedgen.MetricCosine
		want := embedprovider.VectorRequirements{Dimension: e.Spec.Model.ReportedDimension, Cosine: cosine}
		if err := embedprovider.ValidateResult(answered, len(inputs), want); err != nil {
			return nil, embedrun.BatchOutcome{}, err
		}
		// Even a reply from the wrong model can incur a charge.
		outcome.PromptTokens = int64(answered.Usage.PromptTokens)
		outcome.TotalTokens = int64(answered.Usage.TotalTokens)
		outcome.UsageReported = answered.Usage.Reported
		if answered.ResolvedModel != "" {
			if *resolved != "" && *resolved != answered.ResolvedModel {
				return nil, outcome, fmt.Errorf("%w: the provider changed models within the generation", embedprovider.ErrInvalidResponse)
			}
			*resolved = answered.ResolvedModel
		}
		result = answered
	}

	writes := make([]embedrun.TargetWrite, 0, len(batch.Rows))
	generation := e.Spec.Identity().Digest
	position := 0
	for _, row := range batch.Rows {
		write := embedrun.TargetWrite{
			Key: row.Key, Generation: generation, InputHash: row.InputHash, Version: row.Version,
			Ordinal: row.Ordinal,
		}
		if row.Skipped {
			write.Kind = embedrun.WriteSkip
			write.SkipReason = row.SkipReason
			writes = append(writes, write)
			continue
		}
		write.Kind = embedrun.WriteUpsert
		write.Vector = result.Vectors[position]
		position++
		writes = append(writes, write)
	}

	return writes, outcome, nil
}

// embeddableInputs collects the texts a provider is actually asked about.
//
// A skipped row is not sent. It still travels in the batch and still produces a
// write, because verification reads a skip as a deliberate gap rather than as
// missing coverage -- dropping it here would make it indistinguishable from a
// row nobody got to.
func embeddableInputs(batch embedrun.Batch) []string {
	inputs := make([]string, 0, len(batch.Rows))
	for _, row := range batch.Rows {
		if row.Skipped {
			continue
		}
		inputs = append(inputs, row.Input)
	}
	return inputs
}

// fail records why a run stopped and returns what the store holds.
func (e *Engine) fail(
	ctx context.Context, run embedrun.Run, token int64, class string, cause error,
) (embedrun.Run, error) {
	return e.failAfter(ctx, run, token, class, cause, embedrun.BatchOutcome{})
}

// failAfter is [Engine.fail] for a run that spent tokens since its last
// checkpoint. The chunks embedded with them are not stored, because another
// chunk of their source row failed or the commit did. What the provider counted
// for them is.
func (e *Engine) failAfter(
	ctx context.Context, run embedrun.Run, token int64, class string, cause error, spent embedrun.BatchOutcome,
) (embedrun.Run, error) {
	// An interrupt is not a failure of whichever subsystem happened to be
	// mid-request when it arrived. Ctrl-C during a provider call reported
	// `embedding endpoint unreachable`, during a target write `write [229]`,
	// during a store write `save run`: twelve interrupts, six different causes,
	// none of them the cause. The loop head already answers this correctly --
	// stopping is not failing, the run is durable at its last checkpoint -- and
	// this is the same answer for an interrupt that lands between two of its
	// passes (stokaro/ptah#2649).
	//
	// The parent context is the discriminator rather than `errors.Is(cause,
	// context.Canceled)`, because `--provider-timeout` is an
	// `http.Client.Timeout` and surfaces as a deadline on the request alone. A
	// request that timed out is a provider problem and must keep saying so.
	if interrupted := ctx.Err(); interrupted != nil {
		return e.abort(context.WithoutCancel(ctx), run.ID, token, errors.Join(ErrAborted, interrupted), spent)
	}

	// Everything below records what happened, on a context the caller's
	// cancellation cannot reach.
	//
	// The check above already turns a canceled context into an abort, so what
	// this guards is the narrower case: a DEADLINE that expires between here
	// and the last of the three store calls. Bookkeeping abandoned that way
	// leaves the run `running` with no failure class -- the state this whole
	// function exists to prevent -- and the caller is handed a second error
	// line about a reload nobody asked for.
	//
	// The deadline is genuinely gone rather than merely uncancelled:
	// `context.WithoutCancel` reports no deadline and a nil Done channel, and
	// its Err stays nil after the parent's has passed. Measured on Go 1.27.
	//
	// No test covers it, and none can through `embedstore.Memory`, which
	// ignores the context it is given. Reaching it needs a store that honors
	// one and a deadline landing inside a three-call window, which is a race
	// rather than a fixture. Said here rather than left to look covered.
	recording := context.WithoutCancel(ctx)

	// The run in hand may have advanced past what was committed, so the failure
	// is recorded against a fresh copy: marking the in-memory one failed and
	// saving it would persist a cursor whose work never landed.
	stored, err := e.Store.Run(recording, run.ID)
	if err != nil {
		return run, errors.Join(cause, fmt.Errorf("reload run %s: %w", run.ID, err))
	}
	if err := stored.Fail(token, class, cause.Error()); err != nil {
		return stored, errors.Join(cause, err, e.recordRefusal(recording, stored, token))
	}
	stored.AddUsage(spent)
	stored.UpdatedAt = time.Now()
	if err := e.Store.SaveRun(recording, stored); err != nil {
		return stored, errors.Join(cause, err)
	}
	if err := e.Store.AppendEvent(recording,
		embedrun.NewEvent(&stored, embedrun.EventFailed, e.Worker, cause.Error())); err != nil {
		return stored, errors.Join(cause, fmt.Errorf("the failure is recorded on the run, and its audit event was not written: %w", err))
	}
	return stored, fmt.Errorf("%s: %w", class, cause)
}

// abort stops a run that was interrupted. The run stays at its last checkpoint,
// and the tokens spent since then are counted. Where another worker has taken
// the run over, its counters are left alone.
func (e *Engine) abort(
	ctx context.Context, runID string, token int64, cause error, spent embedrun.BatchOutcome,
) (embedrun.Run, error) {
	stored, cause := e.reload(ctx, runID, cause)
	if !spent.UsageReported || stored.Fence(token) != nil {
		return stored, cause
	}
	stored.AddUsage(spent)
	stored.UpdatedAt = time.Now()
	if err := e.Store.SaveRun(ctx, stored); err != nil {
		return stored, errors.Join(cause, fmt.Errorf("count the tokens spent: %w", err))
	}
	return stored, cause
}

// refused answers a worker whose write the store did not accept, and records
// that it was turned away.
func (e *Engine) refused(ctx context.Context, runID string, token int64) (embedrun.Run, error) {
	stored, cause := e.reload(ctx, runID, ErrFenced)
	return stored, errors.Join(cause, e.recordRefusal(ctx, stored, token))
}

// recordRefusal writes the evidence that two workers believed they held one run:
// the token this one offered, and the one the run is at. It writes nothing when
// no later claim is the reason.
func (e *Engine) recordRefusal(ctx context.Context, stored embedrun.Run, token int64) error {
	if stored.FencingToken <= token {
		return nil
	}
	event := embedrun.NewEvent(&stored, embedrun.EventFenced, e.Worker, fmt.Sprintf(
		"a write under fencing token %d was refused, because the run is at %d", token, stored.FencingToken))
	event.FencingToken = token
	if err := e.Store.AppendEvent(context.WithoutCancel(ctx), event); err != nil {
		return fmt.Errorf("the refusal of this worker was not written to the audit trail: %w", err)
	}
	return nil
}

// reload returns what the store holds, with the reason the loop stopped.
func (e *Engine) reload(ctx context.Context, runID string, cause error) (embedrun.Run, error) {
	stored, err := e.Store.Run(ctx, runID)
	if err != nil {
		return embedrun.Run{}, errors.Join(cause, err)
	}
	return stored, cause
}

// progressSince is what happened between two readings of a run's counters.
//
// Subtraction rather than accumulation, and it is exact: the reading it starts
// from is the row the claim returned, and no other worker can commit against a
// run this one holds the token for. A worker that took the run over fences this
// one, and the loop stops.
//
// RetryCount is deliberately absent. It is per-batch rather than cumulative --
// a batch that finally committed says nothing about the next one -- so a
// difference between two readings of it is not a count of anything.
func progressSince(started, now embedrun.Progress) embedrun.Progress {
	return embedrun.Progress{
		RowsScanned:          now.RowsScanned - started.RowsScanned,
		RowsEmbedded:         now.RowsEmbedded - started.RowsEmbedded,
		RowsSkipped:          now.RowsSkipped - started.RowsSkipped,
		RowsDeleted:          now.RowsDeleted - started.RowsDeleted,
		BatchesCommitted:     now.BatchesCommitted - started.BatchesCommitted,
		ProviderPromptTokens: now.ProviderPromptTokens - started.ProviderPromptTokens,
		ProviderTotalTokens:  now.ProviderTotalTokens - started.ProviderTotalTokens,
	}
}

func addProviderUsage(spent *embedrun.BatchOutcome, batch embedrun.BatchOutcome) {
	spent.PromptTokens += batch.PromptTokens
	spent.TotalTokens += batch.TotalTokens
	spent.UsageReported = spent.UsageReported || batch.UsageReported
}
