package embedaudit_test

import (
	"context"
	"errors"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedaudit"
	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedrun"
	"ptah.run/internal/embedstore"
)

// stubBackend is a backend over the in-memory store. The embedded interface is
// nil, so an operation the tests do not expect panics.
type stubBackend struct {
	embedbackend.Backend
	store  embedbackend.Store
	index  embedrun.Transition
	retire error
	closed bool
}

func (b *stubBackend) Store() embedbackend.Store { return b.store }

func (b *stubBackend) Close() error { b.closed = true; return nil }

func (b *stubBackend) EnsureRunIndex(context.Context, string, embedgen.Spec) (embedbackend.IndexOutcome, embedrun.Transition, error) {
	return embedbackend.IndexBuilt, b.index, nil
}

func (b *stubBackend) RetireGeneration(
	context.Context, string, embedstore.Pointer, int, embedbackend.RetirementDestruction,
) (embedbackend.Retirement, error) {
	return embedbackend.Retirement{RetiredAt: started, Runs: []embedrun.Transition{b.index}}, b.retire
}

// brokenTrail is a store whose audit trail cannot be written.
type brokenTrail struct{ embedbackend.Store }

func (brokenTrail) AppendEvent(context.Context, embedrun.Event) error {
	return errors.New("permission denied for table ptah_embedding_event")
}

var started = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

// twoGenerations is a store in which generation old is active and run run-new
// has verified generation new.
func twoGenerations(c *qt.C) *embedstore.Memory {
	c.Helper()
	store := embedstore.NewMemory()
	for _, identity := range []string{"old", "new"} {
		_, err := store.RegisterGeneration(c.Context(), embedstore.Generation{
			Identity: identity, SpecDigest: identity, TargetTable: "articles", CreatedAt: started,
		})
		c.Assert(err, qt.IsNil)
		c.Assert(store.CreateRun(c.Context(), embedrun.Run{
			ID: "run-" + identity, GenerationIdentity: identity, Status: embedrun.StatusRunning,
			Phase: embedrun.PhaseVerified, CreatedAt: started, UpdatedAt: started,
		}), qt.IsNil)
	}
	c.Assert(store.MovePointer(c.Context(), embedstore.Pointer{TargetTable: "articles", Active: "old"}, ""), qt.IsNil)
	return store
}

// audited wraps a store and returns the sentences it reported.
func audited(store embedbackend.Store) (*embedaudit.Backend, *[]string) {
	reported := make([]string, 0)
	backend := embedaudit.Wrap(&stubBackend{store: store}, "operator", func(sentence string) {
		reported = append(reported, sentence)
	})
	return backend, &reported
}

// trail renders each event as "kind from>to actor token".
func trail(c *qt.C, store embedstore.Store, runID string) []string {
	c.Helper()
	events, err := store.Events(c.Context(), runID, 0)
	c.Assert(err, qt.IsNil)
	lines := make([]string, 0, len(events))
	for _, event := range events {
		lines = append(lines, string(event.Kind)+" "+string(event.FromPhase)+">"+string(event.ToPhase)+" "+event.Actor)
	}
	return lines
}

// A cutover and a rollback are the moves the pointer row forgets. Each leaves an
// event in the trail of both generations it is about.
func TestStore_RecordsACutoverAndARollback(t *testing.T) {
	c := qt.New(t)
	memory := twoGenerations(c)
	backend, reported := audited(memory)
	store := backend.Store()

	move, err := store.MovePointerWithMaintenance(c.Context(), embedstore.Pointer{
		TargetTable: "articles", Active: "new", Previous: "old", CutOverBy: "approver", PlanDigest: "abc",
	}, "old", "run-new", time.Hour)
	c.Assert(err, qt.IsNil)
	back, err := store.MovePointerWithRollback(c.Context(), embedstore.Pointer{
		TargetTable: "articles", Active: "old", Previous: "new",
	}, "new", move.PreviousMaintainedUntil, time.Time{})
	c.Assert(err, qt.IsNil)

	c.Assert(trail(c, memory, "run-new"), qt.DeepEquals, []string{
		"cutover verified>cut_over approver", "rollback cut_over>rolled_back operator",
	})
	c.Assert(trail(c, memory, "run-old"), qt.DeepEquals, []string{
		"cutover >verified approver", "rollback >verified operator",
	})
	events, err := memory.Events(c.Context(), "run-new", 0)
	c.Assert(err, qt.IsNil)
	c.Assert(events[0].Detail, qt.Equals, "queries read generation new, which replaced old (plan abc)")
	c.Assert(events[0].At, qt.Equals, move.CutOverAt)
	c.Assert(events[1].Detail, qt.Equals, "queries read generation old again, which replaced new")
	c.Assert(events[1].At, qt.Equals, back.CutOverAt)
	c.Assert(*reported, qt.HasLen, 0)
}

func TestStore_RecordsWhoTookTheRunAndWhereItGot(t *testing.T) {
	c := qt.New(t)
	memory := embedstore.NewMemory()
	c.Assert(memory.CreateRun(c.Context(), embedrun.Run{
		ID: "run-1", GenerationIdentity: "gen", Status: embedrun.StatusRunning, Phase: embedrun.PhaseBackfilling,
	}), qt.IsNil)
	backend, reported := audited(memory)
	store := backend.Store()

	run, token, err := store.ClaimRun(c.Context(), "run-1", "worker-a", started)
	c.Assert(err, qt.IsNil)
	_, err = store.ReachPhase(c.Context(), "run-1", embedrun.PhaseBackfilled)
	c.Assert(err, qt.IsNil)
	// A phase the run has passed tells it nothing, and is no event.
	_, err = store.ReachPhase(c.Context(), "run-1", embedrun.PhaseBackfilling)
	c.Assert(err, qt.IsNil)
	run.Phase = embedrun.PhaseBackfilled
	c.Assert(run.Pause(token, "rate limited"), qt.IsNil)
	c.Assert(store.SaveRun(c.Context(), run), qt.IsNil)
	c.Assert(run.Resume(token), qt.IsNil)
	c.Assert(run.Reach(token, embedrun.PhaseCaughtUp), qt.IsNil)
	c.Assert(store.SaveRun(c.Context(), run), qt.IsNil)
	_, err = store.AbandonRun(c.Context(), "run-1", "superseded")
	c.Assert(err, qt.IsNil)
	_, err = store.AbandonRun(c.Context(), "run-1", "again")
	c.Assert(err, qt.IsNil)

	c.Assert(trail(c, memory, "run-1"), qt.DeepEquals, []string{
		"claimed >backfilling worker-a",
		"phase backfilling>backfilled operator",
		"paused >backfilled worker-a",
		"phase backfilled>caught_up operator",
		"resumed >caught_up worker-a",
		"abandoned >caught_up operator",
	})
	newest, err := store.Events(c.Context(), "run-1", 2)
	c.Assert(err, qt.IsNil)
	c.Assert(newest, qt.HasLen, 2)
	c.Assert(newest[0].Sequence, qt.Equals, int64(5))
	c.Assert(newest[1].Detail, qt.Equals, "superseded")
	c.Assert(*reported, qt.HasLen, 0)
}

// An engine can complete the runs of a generation and then fail to drop its
// storage. The runs have ended, and the trail has to say so.
func TestBackend_RecordsAnIndexAndARetirement(t *testing.T) {
	c := qt.New(t)
	memory := twoGenerations(c)
	failure := errors.New("the storage was not dropped")
	backend := embedaudit.Wrap(&stubBackend{
		store: memory, retire: failure,
		index: embedrun.Transition{From: embedrun.PhaseCaughtUp, Run: embedrun.Run{ID: "run-new", Phase: embedrun.PhaseIndexed}},
	}, "operator", func(string) {})

	_, _, err := backend.EnsureRunIndex(c.Context(), "run-new", embedgen.Spec{})
	c.Assert(err, qt.IsNil)
	_, err = backend.RetireGeneration(c.Context(), "new", embedstore.Pointer{}, 0, embedbackend.RetirementDestruction{})
	c.Assert(err, qt.ErrorIs, failure)

	_, err = backend.RetireGeneration(c.Context(), "new", embedstore.Pointer{}, 0,
		embedbackend.RetirementDestruction{ApprovedBy: "jane"})
	c.Assert(err, qt.ErrorIs, failure)

	c.Assert(trail(c, memory, "run-new"), qt.DeepEquals, []string{
		"phase caught_up>indexed operator", "retired caught_up>indexed operator", "retired caught_up>indexed jane",
	})
}

// The step has committed when its event is written, so a trail that cannot be
// written is reported and the step stands.
func TestStore_ATrailThatCannotBeWrittenFailsNoStep(t *testing.T) {
	c := qt.New(t)
	memory := twoGenerations(c)
	backend, reported := audited(brokenTrail{memory})
	canceled, cancel := context.WithCancel(c.Context())

	_, token, err := backend.Store().ClaimRun(canceled, "run-new", "worker-a", started)
	c.Assert(err, qt.IsNil)
	c.Assert(token, qt.Equals, int64(1))
	cancel()
	_, err = backend.Store().MovePointerWithMaintenance(canceled, embedstore.Pointer{
		TargetTable: "articles", Active: "new", Previous: "old",
	}, "old", "run-new", 0)
	c.Assert(err, qt.IsNil)
	c.Assert(backend.Store().AppendEvent(canceled, embedrun.Event{RunID: "run-new", Kind: embedrun.EventCheckpoint}), qt.IsNil)
	c.Assert(backend.Close(), qt.IsNil)

	pointer, err := memory.Pointer(c.Context(), "", "articles")
	c.Assert(err, qt.IsNil)
	c.Assert(pointer.Active, qt.Equals, "new")
	c.Assert(*reported, qt.DeepEquals, []string{
		`run run-new: the audit event "claimed" was not written, and the step it records is done: permission denied for table ptah_embedding_event`,
		"4 audit events of this command were not written",
	})
}
