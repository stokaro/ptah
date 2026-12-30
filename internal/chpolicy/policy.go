// Package chpolicy carries one plan's ClickHouse execution settings across
// the database read, feature planning and statement rendering.
package chpolicy

import (
	"context"
	"io"
	"sync"

	"ptah.run/internal/rundiag"
)

type contextKey struct{}

// Options keeps distributed DDL and index materialization independent.
type Options struct {
	Cluster          string
	MaterializeIndex bool
	Diagnostics      io.Writer
}

// WithOptions scopes the settings to this plan. A concurrent plan, including
// another plan for a database of the same name, has its own engine facts.
func WithOptions(ctx context.Context, opts Options) context.Context {
	if opts.Diagnostics == nil {
		opts.Diagnostics = rundiag.Stream(ctx)
	}
	return context.WithValue(ctx, contextKey{}, &state{opts: opts, replicated: map[string]bool{}})
}

type state struct {
	opts       Options
	mu         sync.RWMutex
	replicated map[string]bool
}

// From returns the settings of this plan, with local DDL by default.
func From(ctx context.Context) Options {
	if s, _ := ctx.Value(contextKey{}).(*state); s != nil {
		return s.opts
	}
	return Options{Diagnostics: rundiag.Stream(ctx)}
}

// RecordDatabase keeps the engine fact for the statements this plan renders.
// An unqualified name belongs to the single database in the target URL.
func RecordDatabase(ctx context.Context, database, engine string, unqualified bool) {
	s, _ := ctx.Value(contextKey{}).(*state)
	if s == nil || engine != "Replicated" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replicated[database] = true
	if unqualified {
		s.replicated[""] = true
	}
}

func replicated(ctx context.Context, database string) bool {
	s, _ := ctx.Value(contextKey{}).(*state)
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.replicated[database]
}
