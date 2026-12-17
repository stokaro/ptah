package providerhost

// White-box testing required: the transport validates batch provenance before
// this private adapter binds the returned body to the captured operation model.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

func nativeRenderFixture() (*target, *protocol.Change, *protocol.Unit) {
	owner := &protocol.Reference{Engine: "fixture", Kind: "table", Name: "records"}
	value := &protocol.Envelope{ProviderId: "example.org/fixture", Kind: "example.org/fixture/create", SchemaVersion: 1, Encoding: "json", Owner: owner, Payload: []byte(`{"create":true}`)}
	normalized := &protocol.NormalizedValue{Value: value, NormalizedOwner: proto.CloneOf(owner), CanonicalFormat: "fixture", CanonicalProjection: []byte(`{"create":true}`), OperationSemantics: &protocol.OperationSemantics{Impact: protocol.ChangeSemantics_ADDITIVE, Reason: "create", Access: protocol.ChangeSemantics_UNCHANGED, AccessReason: "no access change"}}
	key := modelKey{kind: schemaext.Kind(value.Kind), representation: schemaext.Operation}
	contract := &modelContract{key: key, signature: "fixture", engines: map[string]*protocol.ValueModel{"fixture": {Kind: value.Kind}}}
	selected := &target{engine: &protocol.Engine{Id: "fixture"}, host: &Host{models: map[modelKey]*modelContract{key: contract}}}
	change := &protocol.Change{Id: "0", Object: owner, Operation: &protocol.Change_Native{Native: &protocol.NativeOperation{Role: protocol.NativeOperation_STATEMENT, Value: normalized}}}
	unit := &protocol.Unit{ChangeId: "0", Body: &protocol.Unit_Native{Native: proto.CloneOf(value)}}
	return selected, change, unit
}

func TestRenderedNativeUnitRetainsCapturedOperation(t *testing.T) {
	c := qt.New(t)
	selected, change, unit := nativeRenderFixture()
	fragment, err := selected.renderedFragment(change, unit, protocol.RenderRequest_ANY)
	c.Assert(err, qt.IsNil)
	operation := fragment.Native.(*resolvedOperation)
	c.Assert(fragment.SQL, qt.Equals, "")
	c.Assert(proto.Equal(operation.model.normalized, change.GetNative().Value), qt.IsTrue)
	c.Assert(operation.Effect(), qt.DeepEquals, schemaext.Effect{Impact: schemaext.Additive, Reason: "create"})
	c.Assert(operation.AccessEffect(), qt.DeepEquals, schemaext.AccessEffect{Access: schemaext.AccessUnchanged, Reason: "no access change"})
	unit.GetNative().Payload[0] = 'x'
	change.GetNative().Value.Value.Payload[0] = 'y'
	c.Assert(string(operation.model.wire.Payload), qt.Equals, `{"create":true}`)
	c.Assert(string(operation.model.normalized.Value.Payload), qt.Equals, `{"create":true}`)
}

func TestRenderedNativeUnitRefusesChangedOrUnboundEnvelope(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*target, *protocol.Change, *protocol.Unit)
	}{
		{"changed payload", func(_ *target, _ *protocol.Change, u *protocol.Unit) {
			u.GetNative().Payload = []byte(`{"create":false}`)
		}},
		{"changed owner", func(_ *target, _ *protocol.Change, u *protocol.Unit) { u.GetNative().Owner.Name = "other" }},
		{"common input", func(_ *target, c *protocol.Change, _ *protocol.Unit) {
			c.Operation = &protocol.Change_DropTable{DropTable: &protocol.Empty{}}
		}},
		{"missing model", func(s *target, _ *protocol.Change, _ *protocol.Unit) { s.host.models = nil }},
		{"different engine", func(s *target, _ *protocol.Change, _ *protocol.Unit) { s.engine.Id = "other" }},
		{"missing body", func(_ *target, _ *protocol.Change, u *protocol.Unit) { u.Body = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			selected, change, unit := nativeRenderFixture()
			test.mutate(selected, change, unit)
			fragment, err := selected.renderedFragment(change, unit, protocol.RenderRequest_ANY)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(fragment, qt.DeepEquals, renderer.Fragment{})
		})
	}
}

// TestRenderedFileUnitCarriesItsOwnPayload renders a unit of the FILE form
// whose payload leaves out what binds the planned database. The fragment
// carries the unit's payload, which the file's encoder receives, and keeps
// the captured operation's semantics.
func TestRenderedFileUnitCarriesItsOwnPayload(t *testing.T) {
	c := qt.New(t)
	selected, change, unit := nativeRenderFixture()
	unit.GetNative().Payload = []byte(`{"create":"anywhere"}`)

	fragment, err := selected.renderedFragment(change, unit, protocol.RenderRequest_FILE)

	c.Assert(err, qt.IsNil)
	operation := fragment.Native.(*resolvedOperation)
	c.Assert(string(operation.model.normalized.GetValue().GetPayload()), qt.Equals, `{"create":"anywhere"}`)
	c.Assert(string(change.GetNative().GetValue().GetValue().GetPayload()), qt.Equals, `{"create":true}`)
	c.Assert(operation.Effect(), qt.DeepEquals, schemaext.Effect{Impact: schemaext.Additive, Reason: "create"})
}

// TestRenderedFileUnitRefusesAnotherOperation refuses a unit of the FILE form
// whose envelope differs from the captured operation's in more than its
// payload: the form lets a provider leave a binding out of a payload, and
// nothing else.
func TestRenderedFileUnitRefusesAnotherOperation(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*protocol.Envelope)
	}{
		{"changed owner", func(e *protocol.Envelope) { e.Owner.Name = "other" }},
		{"changed kind", func(e *protocol.Envelope) { e.Kind = "example.org/fixture/drop" }},
		{"changed schema version", func(e *protocol.Envelope) { e.SchemaVersion = 2 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			selected, change, unit := nativeRenderFixture()
			test.mutate(unit.GetNative())
			fragment, err := selected.renderedFragment(change, unit, protocol.RenderRequest_FILE)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(fragment, qt.DeepEquals, renderer.Fragment{})
		})
	}
}

// TestRenderedOmissionsNameTheEngine pins the conversion of a provider's
// omissions: each becomes the host's omission with the engine as the target
// the render was for and every field kept, in the provider's order, and a
// reply without omissions reports none.
func TestRenderedOmissionsNameTheEngine(t *testing.T) {
	tests := []struct {
		name      string
		omissions []*protocol.RenderOmission
		want      []renderer.Omission
	}{
		{name: "no omission"},
		{
			name: "a lost property and a lost object",
			omissions: []*protocol.RenderOmission{
				{Reason: "unsupported", Kind: "column", Name: "accounts.email", Property: "type modifier", Detail: "VARCHAR(255): length 255"},
				{Reason: "unsupported", Kind: "trigger", Name: "audit", Remedy: "declare it in a migration"},
			},
			want: []renderer.Omission{
				{Dialect: "fixture", Reason: "unsupported", Kind: "column", Name: "accounts.email", Property: "type modifier", Detail: "VARCHAR(255): length 255"},
				{Dialect: "fixture", Reason: "unsupported", Kind: "trigger", Name: "audit", Remedy: "declare it in a migration"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			selected, _, _ := nativeRenderFixture()

			c.Assert(selected.renderedOmissions(test.omissions), qt.DeepEquals, test.want)
		})
	}
}
