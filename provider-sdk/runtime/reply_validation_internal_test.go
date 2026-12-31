package runtime

// White-box testing required: the client's checks run on its own copy of
// the request, which only a peer injected in place of the connection can
// change between the request's check and the reply's.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// changingPlanningPeer answers with reply after it changes the request it
// was sent so that the request validator would refuse it, which a peer
// across a connection cannot do: the client sent a marshaled copy.
type changingPlanningPeer struct {
	protocol.ProviderClient
	reply *protocol.PlannedFeatures
}

func (p *changingPlanningPeer) PlanFeatures(_ context.Context, request *protocol.PlanFeaturesRequest, _ ...grpc.CallOption) (*protocol.PlannedFeatures, error) {
	request.Capabilities = map[string]bool{"": true}
	return proto.CloneOf(p.reply), nil
}

// The client validates the request once, before it sends it, and then the
// reply alone: a change to the request after it was validated is not read
// again. The full reply validator would refuse it.
func TestPlanningClientValidatesTheRequestOnce(t *testing.T) {
	c := qt.New(t)
	d, request, reply := runtimePlanningExchange()
	client := &Client{description: d, rpc: &changingPlanningPeer{reply: reply}}
	changed := proto.CloneOf(request)
	changed.Capabilities = map[string]bool{"": true}
	c.Assert(provider.ValidatePlannedFeatures(d, changed, reply), qt.ErrorIs, provider.ErrProtocol)

	result, err := client.PlanFeatures(c.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(proto.Equal(result, reply), qt.IsTrue)
}

// In-process peers can retain a message after a call. Mutating a nested
// record there must leave the caller's copy intact.
type retainingPeer struct {
	protocol.ProviderClient
	normalized *protocol.NormalizedValues
	compared   *protocol.ComparedModels
	decoded    *protocol.DecodedSource
	mutate     func()
}

func (p *retainingPeer) NormalizeValues(_ context.Context, request *protocol.NormalizeValuesRequest, _ ...grpc.CallOption) (*protocol.NormalizedValues, error) {
	request.TargetFeatures = []string{"not-supported"}
	p.mutate = func() { request.Values[0].Value.Owner.Name = "changed" }
	return p.normalized, nil
}

func (p *retainingPeer) CompareModels(_ context.Context, request *protocol.CompareModelsRequest, _ ...grpc.CallOption) (*protocol.ComparedModels, error) {
	p.mutate = func() { request.Desired.Records[0].Subject = nil }
	return p.compared, nil
}

func (p *retainingPeer) ConvertValues(_ context.Context, request *protocol.ConvertValuesRequest, _ ...grpc.CallOption) (*protocol.NormalizedValues, error) {
	p.mutate = func() { request.Values[0].Value.Owner.Name = "changed" }
	return p.normalized, nil
}

func (p *retainingPeer) DecodeSource(_ context.Context, request *protocol.DecodeSourceRequest, _ ...grpc.CallOption) (*protocol.DecodedSource, error) {
	p.mutate = func() { request.Documents[0].Id = "changed" }
	return p.decoded, nil
}

func TestNormalizationClientValidatesTheRequestOnce(t *testing.T) {
	c := qt.New(t)
	d, request, reply := normalizationExchange()
	original := proto.CloneOf(request)
	changed := proto.CloneOf(request)
	changed.TargetFeatures = []string{"not-supported"}
	c.Assert(provider.ValidateNormalizedValues(d, changed, reply), qt.ErrorMatches, "invalid provider protocol exchange: invalid or unsupported target feature")
	peer := &retainingPeer{normalized: reply}
	client := &Client{description: d, rpc: peer}
	result, err := client.NormalizeValues(c.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(proto.Equal(result, reply), qt.IsTrue)
	peer.mutate()
	c.Assert(proto.Equal(request, original), qt.IsTrue)
}

func TestComparisonClientOwnsRequest(t *testing.T) {
	c := qt.New(t)
	d, request, reply := runtimeComparisonExchange()
	original := proto.CloneOf(request)
	peer := &retainingPeer{compared: reply}
	client := &Client{description: d, rpc: peer}
	_, err := client.CompareModels(c.Context(), request)
	c.Assert(err, qt.IsNil)
	peer.mutate()
	c.Assert(proto.Equal(request, original), qt.IsTrue)
}

func TestConversionClientOwnsRequest(t *testing.T) {
	c := qt.New(t)
	d, request, reply := runtimeConversionExchange()
	original := proto.CloneOf(request)
	peer := &retainingPeer{normalized: reply}
	client := &Client{description: d, rpc: peer}
	_, err := client.ConvertValues(c.Context(), request)
	c.Assert(err, qt.IsNil)
	peer.mutate()
	c.Assert(proto.Equal(request, original), qt.IsTrue)
}

func TestSourceClientOwnsRequest(t *testing.T) {
	c := qt.New(t)
	d, request, reply := emptySourceExchange()
	original := proto.CloneOf(request)
	peer := &retainingPeer{decoded: reply}
	client := &Client{description: d, rpc: peer}
	_, err := client.DecodeSource(c.Context(), request)
	c.Assert(err, qt.IsNil)
	peer.mutate()
	c.Assert(proto.Equal(request, original), qt.IsTrue)
}
