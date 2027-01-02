// Package embedaudit writes the audit trail of an inference run.
//
// Its [Backend] stands in front of a real one and appends an event after each
// operation that takes a run, moves it to another phase, moves the pointer
// queries read, or ends the run. It sits at this boundary so that every command
// and every engine records the same things, and no command has to remember to.
// The worker's own events, a committed batch, a failure and a refused write, come
// from [ptah.run/internal/embedengine], which knows about them.
//
// An event is written after the state it describes has committed. A failure to
// write one is therefore a gap in the trail and never a failure of the step: the
// command reports the gap and goes on.
package embedaudit

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// Backend is an [embedbackend.Backend] that records what its operations do.
type Backend struct {
	embedbackend.Backend
	store *store
}

// Wrap returns backend with an audit trail. A cutover and a retirement record who
// approved them. actor is recorded for every operation that names nobody, and
// report receives each sentence about a missing event.
func Wrap(backend embedbackend.Backend, actor string, report func(sentence string)) *Backend {
	return &Backend{Backend: backend, store: &store{Store: backend.Store(), actor: actor, report: report}}
}

// Store is the run state, recording as the backend does.
func (b *Backend) Store() embedbackend.Store { return b.store }

// Close reports how many events are missing and releases the connection.
func (b *Backend) Close() error {
	b.store.summarize()
	return b.Backend.Close()
}

// PrepareRun creates the run, which takes it for the worker that prepares it.
func (b *Backend) PrepareRun(
	ctx context.Context, spec embedgen.Spec, generation embedstore.Generation,
	run embedrun.Run, mode embedcatchup.Mode,
) (embedbackend.PrepareResult, error) {
	result, err := b.Backend.PrepareRun(ctx, spec, generation, run, mode)
	if err != nil || !result.Created {
		return result, err
	}
	taken := result.Run
	taken.Phase = run.Phase
	b.store.record(ctx, claimed(taken),
		b.store.moved(embedrun.Transition{From: run.Phase, Run: result.Run}))
	return result, nil
}

// EnsureRunIndex builds the index and records the phase the run reached.
func (b *Backend) EnsureRunIndex(
	ctx context.Context, runID string, spec embedgen.Spec,
) (embedbackend.IndexOutcome, embedrun.Transition, error) {
	outcome, change, err := b.Backend.EnsureRunIndex(ctx, runID, spec)
	if err == nil && change.Moved() {
		b.store.record(ctx, b.store.moved(change))
	}
	return outcome, change, err
}

// RetireGeneration destroys a generation and records the end of its runs. An
// engine can complete the runs and then fail to drop the storage, so the runs it
// names are recorded with an error too.
func (b *Backend) RetireGeneration(
	ctx context.Context, identity string, expectedPointer embedstore.Pointer,
	expectedRows int, destruction embedbackend.RetirementDestruction,
) (embedbackend.Retirement, error) {
	retirement, err := b.Backend.RetireGeneration(ctx, identity, expectedPointer, expectedRows, destruction)
	actor := cmp.Or(destruction.ApprovedBy, b.store.actor)
	for _, change := range retirement.Runs {
		event := embedrun.NewTransitionEvent(change, embedrun.EventRetired, actor,
			"generation "+identity+" was retired")
		event.At = retirement.RetiredAt
		b.store.record(ctx, event)
	}
	return retirement, err
}

// store is the run state of a [Backend].
type store struct {
	embedbackend.Store
	actor  string
	report func(sentence string)

	mu     sync.Mutex
	missed int
}

// recordTimeout bounds one write to the trail. The step has finished by then, so
// the write must neither follow its canceled context nor hold the command up.
const recordTimeout = 10 * time.Second

// record appends events for a step that is done.
func (s *store) record(ctx context.Context, events ...embedrun.Event) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	for _, event := range events {
		if err := s.Store.AppendEvent(ctx, event); err != nil {
			s.miss(fmt.Sprintf("run %s: the audit event %q was not written, and the step it records is done: %v",
				event.RunID, event.Kind, err))
		}
	}
}

// miss counts an event that is not in the trail and reports the first. A trail
// that cannot be written fails for every batch of a backfill.
func (s *store) miss(sentence string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.missed++
	if s.missed == 1 {
		s.report(sentence)
	}
}

// summarize reports the events missed after the first.
func (s *store) summarize() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.missed > 1 {
		s.report(fmt.Sprintf("%d audit events of this command were not written", s.missed))
	}
	s.missed = 0
}

// AppendEvent writes an event of the worker. It returns no error, for the reason
// the package documentation gives.
func (s *store) AppendEvent(ctx context.Context, event embedrun.Event) error {
	s.record(ctx, event)
	return nil
}

// ClaimRun takes the run and records who did.
func (s *store) ClaimRun(
	ctx context.Context, id, worker string, leaseExpires time.Time,
) (embedrun.Run, int64, error) {
	run, token, err := s.Store.ClaimRun(ctx, id, worker, leaseExpires)
	if err == nil {
		s.record(ctx, claimed(run))
	}
	return run, token, err
}

// claimed is the event of a worker taking a run.
func claimed(run embedrun.Run) embedrun.Event {
	return embedrun.NewEvent(&run, embedrun.EventClaimed, run.LeaseOwner,
		"lease until "+run.LeaseExpires.UTC().Format(time.RFC3339))
}

// ReachPhase records the phase when the run moved to it.
func (s *store) ReachPhase(ctx context.Context, runID string, to embedrun.Phase) (embedrun.Transition, error) {
	change, err := s.Store.ReachPhase(ctx, runID, to)
	if err == nil && change.Moved() {
		s.record(ctx, s.moved(change))
	}
	return change, err
}

// moved is the event of a run entering a phase.
func (s *store) moved(change embedrun.Transition) embedrun.Event {
	return embedrun.NewTransitionEvent(change, embedrun.EventPhase, s.actor, "")
}

// SaveRun writes the run and records what the write changed: its phase, or that
// it was paused or resumed. The run is read first, and the store refuses the
// write when another worker took the run in between.
func (s *store) SaveRun(ctx context.Context, run embedrun.Run) error {
	before, readErr := s.Store.Run(ctx, run.ID)
	if err := s.Store.SaveRun(ctx, run); err != nil {
		return err
	}
	if readErr != nil {
		s.miss(fmt.Sprintf("run %s is saved, and the audit trail does not say what changed: %v", run.ID, readErr))
		return nil
	}
	if change := (embedrun.Transition{From: before.Phase, Run: run}); change.Moved() {
		s.record(ctx, s.moved(change))
	}
	switch {
	case before.Status != embedrun.StatusPaused && run.Status == embedrun.StatusPaused:
		s.record(ctx, embedrun.NewEvent(&run, embedrun.EventPaused, run.LeaseOwner, run.FailureDetail))
	case before.Status == embedrun.StatusPaused && run.Status == embedrun.StatusRunning:
		s.record(ctx, embedrun.NewEvent(&run, embedrun.EventResumed, run.LeaseOwner, ""))
	}
	return nil
}

// AbandonRun ends the run and records why. A repeated abandonment changes
// nothing and records nothing.
func (s *store) AbandonRun(ctx context.Context, id, reason string) (embedrun.Run, error) {
	before, readErr := s.Store.Run(ctx, id)
	run, err := s.Store.AbandonRun(ctx, id, reason)
	if err != nil {
		return run, err
	}
	if readErr != nil || before.Status != embedrun.StatusAbandoned {
		s.record(ctx, embedrun.NewEvent(&run, embedrun.EventAbandoned, s.actor, run.FailureDetail))
	}
	return run, nil
}

// MovePointerWithMaintenance cuts over and records it on the run that authorized
// the move and on the newest run of the generation it replaced.
func (s *store) MovePointerWithMaintenance(
	ctx context.Context, pointer embedstore.Pointer, expectedActive, requiredRunID string,
	stabilizeFor time.Duration,
) (embedstore.CutoverMove, error) {
	move, err := s.Store.MovePointerWithMaintenance(ctx, pointer, expectedActive, requiredRunID, stabilizeFor)
	if err != nil {
		return move, err
	}
	detail := "queries read generation " + pointer.Active
	if pointer.Previous != "" {
		detail += ", which replaced " + pointer.Previous
	}
	s.recordMove(ctx, pointer, move, embedrun.EventCutover, detail+" (plan "+pointer.PlanDigest+")", pointer.Previous)
	return move, nil
}

// MovePointerWithRollback goes back and records it on the runs it displaced and
// on the newest run of the generation queries read again.
func (s *store) MovePointerWithRollback(
	ctx context.Context, pointer embedstore.Pointer, expectedActive string,
	expectedMaintainedUntil, eligibilityNotAfter time.Time,
) (embedstore.CutoverMove, error) {
	move, err := s.Store.MovePointerWithRollback(ctx, pointer, expectedActive, expectedMaintainedUntil, eligibilityNotAfter)
	if err != nil {
		return move, err
	}
	s.recordMove(ctx, pointer, move, embedrun.EventRollback,
		"queries read generation "+pointer.Active+" again, which replaced "+expectedActive, pointer.Active)
	return move, nil
}

// recordMove writes one pointer move to the trail of each run it is about: the
// runs whose phase it recorded, and the newest run of other, the generation on
// the other side of the move. A generation can be registered without a run, and
// then its side of the move has no trail to go to.
func (s *store) recordMove(
	ctx context.Context, pointer embedstore.Pointer, move embedstore.CutoverMove,
	kind embedrun.EventKind, detail, other string,
) {
	actor := cmp.Or(pointer.CutOverBy, s.actor)
	changes := move.Runs
	if other != "" {
		runs, err := s.Store.RunsForGeneration(context.WithoutCancel(ctx), other)
		if err != nil {
			s.miss(fmt.Sprintf("the %s is done, and the trail of generation %s does not say so: %v", kind, other, err))
		}
		if len(runs) > 0 {
			changes = append(slices.Clip(changes), embedrun.Transition{From: runs[0].Phase, Run: runs[0]})
		}
	}
	for _, change := range changes {
		event := embedrun.NewTransitionEvent(change, kind, actor, detail)
		event.At = move.CutOverAt
		s.record(ctx, event)
	}
}
