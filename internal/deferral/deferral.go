// Package deferral lets a dialect writer put off judging a statement until the
// run that sent it ends. A run is one apply of a plan, or one migration file.
//
// Some servers accept a statement whose outcome a later statement of the same
// run settles. Oracle stores a routine that calls a routine not created yet
// INVALID and answers success, and the unit compiles once its callee exists.
// Judging such a statement when it returns fails a run that ends valid; not
// judging it lets a run that ends broken report success. The writer records
// what it put off in the [Run] its context carries, and the caller that owns
// the run settles it after the last statement, before it reports success or
// records a revision.
//
// A writer that finds no run in its context has no later point to judge at,
// and judges the statement when it returns.
package deferral

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Settler judges, at the end of a run, the statements a writer put off. A
// settler reports what is still wrong once every statement of the run has
// been sent.
type Settler interface {
	Settle(ctx context.Context) error
}

// Run collects the settlers of one run. The zero value is not usable; a run
// comes from [Within]. A Run is safe for concurrent use.
type Run struct {
	mu       sync.Mutex
	order    []any
	settlers map[any]Settler
}

type runKey struct{}

// From returns the run ctx carries, or nil when it carries none.
func From(ctx context.Context) *Run {
	run, _ := ctx.Value(runKey{}).(*Run)
	return run
}

// Within runs body under a new run and settles that run when body succeeds.
// It returns body's error unchanged, without settling, when body fails: the
// run did not finish, and its failure is the one to report. Otherwise it
// returns the joined errors of the run's settlers, in the order their keys
// joined the run.
//
// A run already in ctx is replaced for body, so a nested run settles on its
// own and its statements are judged at its end rather than the outer one's.
func Within(ctx context.Context, body func(ctx context.Context) error) error {
	run := &Run{settlers: make(map[any]Settler)}
	if err := body(context.WithValue(ctx, runKey{}, run)); err != nil {
		return err
	}
	return run.settle(ctx)
}

// Join returns the settler run holds under key, and registers the one create
// returns when run holds none. A writer keys its settler by its own identity,
// so the statements one session sent are settled on that session.
//
// Join panics when run holds a settler of another type under key, since two
// writers sharing one key is a programming error.
func Join[S Settler](run *Run, key any, create func() S) S {
	run.mu.Lock()
	defer run.mu.Unlock()
	if existing, ok := run.settlers[key]; ok {
		settler, ok := existing.(S)
		if !ok {
			panic(fmt.Sprintf("deferral: key %v holds a %T", key, existing))
		}
		return settler
	}
	settler := create()
	run.settlers[key] = settler
	run.order = append(run.order, key)
	return settler
}

func (r *Run) settle(ctx context.Context) error {
	r.mu.Lock()
	settlers := make([]Settler, 0, len(r.order))
	for _, key := range r.order {
		settlers = append(settlers, r.settlers[key])
	}
	r.mu.Unlock()
	var failures []error
	for _, settler := range settlers {
		if err := settler.Settle(ctx); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
