package providerhost

// White-box testing required: the public render result does not expose
// the number of input discovery calls sent to the provider.

import (
	"context"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/renderer"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

func TestDiscoverSparseInputs(t *testing.T) {
	c := qt.New(t)
	units := make([]*protocol.Unit, 512)
	password := &protocol.Unit{ChangeId: "391"}
	units[391] = password
	calls := 0
	describe := func(_ context.Context, batch []*protocol.Unit) ([]*protocol.ExecutionInput, error) {
		calls++
		if slices.Contains(batch, password) {
			return []*protocol.ExecutionInput{{Name: "ROLE_PASSWORD", Source: protocol.ExecutionInput_ENVIRONMENT}}, nil
		}
		return nil, nil
	}
	got, err := discoverInputs(c.Context(), units, describe)
	c.Assert(err, qt.IsNil)
	want := make([][]renderer.InputReference, len(units))
	want[391] = []renderer.InputReference{{Source: renderer.InputEnvironment, Name: "ROLE_PASSWORD"}}
	c.Assert(got, qt.DeepEquals, want)
	c.Assert(calls, qt.Equals, 19)
}
