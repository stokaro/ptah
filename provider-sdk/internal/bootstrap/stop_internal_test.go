package bootstrap

// White-box testing required: a deterministic stalled shutdown needs the cancellation hook and a synthetic clock.

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"
)

func TestStopProcess(t *testing.T) {
	tests := []struct {
		name  string
		delay time.Duration
		want  time.Duration
	}{
		{name: "provider shuts down"},
		{name: "provider does not answer", delay: time.Hour, want: 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				stopProcess(func() {
					c.Assert(ctx.Err(), qt.IsNil)
					select {
					case <-ctx.Done():
					case <-time.After(tt.delay):
					}
				}, cancel)
				c.Assert(ctx.Err(), qt.ErrorIs, context.Canceled)
				c.Assert(time.Since(start), qt.Equals, tt.want)
			})
		})
	}
}
