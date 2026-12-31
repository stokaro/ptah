package providerhost

// White-box testing required: the SDK may report either form of timeout.
// A real process cannot reliably trigger one specific form.

import (
	"context"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	providerruntime "ptah.run/provider-sdk/runtime"
)

func TestStartupFailureTimeout(t *testing.T) {
	c := qt.New(t)
	c.Assert(StartupTimeout, qt.Equals, 30*time.Second)
	for _, test := range []struct {
		name  string
		cause error
	}{
		{"deadline", context.DeadlineExceeded},
		{"startup failure at limit", providerruntime.ErrStartup},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := startupFailure(c.Context(), Spec{ProviderID: "example.org/fixture", Executable: "fixture"}, 30125*time.Millisecond, test.cause)
			c.Assert(err, qt.ErrorIs, ErrStartupTimeout)
			c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
			c.Assert(err.Error(), qt.Contains, "provider example.org/fixture (fixture) did not finish its handshake within 30s; it ran for 30.1s.")
		})
	}
}

func TestStartupFailurePreservesCause(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name    string
		ctx     context.Context
		elapsed time.Duration
		cause   error
	}{
		{"caller canceled", canceled, StartupTimeout, context.DeadlineExceeded},
		{"ordinary startup failure", t.Context(), time.Second, providerruntime.ErrStartup},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := startupFailure(test.ctx, Spec{}, test.elapsed, test.cause)
			c.Assert(err, qt.Equals, test.cause)
		})
	}
}
