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
	service := &sparseInputService{password: &protocol.Unit{ChangeId: "391"}}
	units[391] = service.password
	got, err := discoverInputs(c.Context(), units, service.describe)
	c.Assert(err, qt.IsNil)
	want := make([][]renderer.InputReference, len(units))
	want[391] = []renderer.InputReference{{Source: renderer.InputEnvironment, Name: "ROLE_PASSWORD"}}
	c.Assert(got, qt.DeepEquals, want)
	c.Assert(service.calls, qt.Equals, 19)
}

// sparseInputService reports a password only for batches that include
// its unit, just as a provider describes inputs for a batch.
type sparseInputService struct {
	password *protocol.Unit
	calls    int
}

func (s *sparseInputService) describe(_ context.Context, batch []*protocol.Unit) ([]*protocol.ExecutionInput, error) {
	s.calls++
	if slices.Contains(batch, s.password) {
		return []*protocol.ExecutionInput{{Name: "ROLE_PASSWORD", Source: protocol.ExecutionInput_ENVIRONMENT}}, nil
	}
	return nil, nil
}
