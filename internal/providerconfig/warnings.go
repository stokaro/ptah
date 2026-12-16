package providerconfig

import (
	"context"
	"fmt"
	"io"
	"sync"
)

type warningsKey struct{}

type launchWarnings struct {
	mu   sync.Mutex
	out  io.Writer
	seen map[string]bool
}

// WithLaunchWarnings routes provider startup warnings to the invocation's
// diagnostics stream. Nested consumers share the same warning set.
func WithLaunchWarnings(ctx context.Context, out io.Writer) context.Context {
	if out == nil || ctx.Value(warningsKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, warningsKey{}, &launchWarnings{out: out, seen: make(map[string]bool)})
}

func warnUnpinned(ctx context.Context, executable string) {
	warnings, _ := ctx.Value(warningsKey{}).(*launchWarnings)
	if warnings == nil {
		return
	}
	warnings.mu.Lock()
	defer warnings.mu.Unlock()
	if warnings.seen[executable] {
		return
	}
	warnings.seen[executable] = true
	_, _ = fmt.Fprintf(warnings.out, "warning: starting unpinned provider %q without a SHA-256 pin\n", executable)
}
