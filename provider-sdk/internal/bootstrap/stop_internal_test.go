package bootstrap

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"
)

func TestStopProcess(t *testing.T) {
	tests := []struct {
		name string
		wait bool
		want time.Duration
	}{
		{name: "provider shuts down"},
		{name: "provider does not answer", wait: true, want: 2 * time.Second},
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
					if tt.wait {
						<-ctx.Done()
					}
				}, cancel)
				c.Assert(ctx.Err(), qt.ErrorIs, context.Canceled)
				c.Assert(time.Since(start), qt.Equals, tt.want)
			})
		})
	}
}
