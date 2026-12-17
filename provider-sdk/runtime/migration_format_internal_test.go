package runtime

// White-box testing required: the negotiated state of the server adapter is
// set by Describe and read by every later call, and a reply from a peer that
// is not the SDK server must reach the client's own checks.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// formatHost lists what a host needs to call EncodeMigration.
func formatHost() []string {
	return []string{provider.MigrationSplitFeature, provider.MigrationFormatFeature}
}

// formatDescription is splitDescription with the format split.json declared.
func formatDescription() *protocol.Description {
	d := splitDescription()
	d.Features = append(d.Features, provider.MigrationFormatFeature)
	d.Engines[0].Features = append(d.Engines[0].Features, provider.MigrationFormatFeature)
	d.Engines[0].MigrationFormats = []*protocol.MigrationFormat{{Extension: "split.json"}}
	return d
}

// encodeOwner writes the change IDs of its units as the body, or answers
// with its canned reply. It counts its calls.
type encodeOwner struct {
	calls int
	reply *protocol.EncodedMigration
}

func (o *encodeOwner) EncodeMigration(_ context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	o.calls++
	if o.reply != nil {
		return o.reply, nil
	}
	body := "["
	for _, unit := range request.GetUnits() {
		body += `"` + unit.GetChangeId() + `",`
	}
	return &protocol.EncodedMigration{Body: body + "]"}, nil
}

// encodeLoopback forwards EncodeMigration to a server adapter, or answers
// with a canned reply when one is set, as a peer that is not the SDK server
// could.
type encodeLoopback struct {
	protocol.ProviderClient
	server *serverAdapter
	calls  int
	canned *protocol.EncodedMigration
}

func (l *encodeLoopback) EncodeMigration(ctx context.Context, request *protocol.EncodeMigrationRequest, _ ...grpc.CallOption) (*protocol.EncodedMigration, error) {
	l.calls++
	if l.canned != nil {
		return l.canned, nil
	}
	return l.server.EncodeMigration(ctx, request)
}

// newEncodeLoopback is a client and a server after a host listed
// hostFeatures to a provider that offers description.
func newEncodeLoopback(description *protocol.Description, owner *encodeOwner, hostFeatures ...string) (*Client, *encodeLoopback) {
	server := negotiatedServer(Server{Description: description, MigrationSplits: &splitOwner{}, MigrationEncoder: owner}, hostFeatures...)
	peer := &encodeLoopback{server: server}
	return &Client{description: server.negotiated(), rpc: peer}, peer
}

func encodeMigrationRequest() *protocol.EncodeMigrationRequest {
	return &protocol.EncodeMigrationRequest{Engine: "split", Format: "split.json", Direction: protocol.EncodeMigrationRequest_UP, Description: "add_users",
		Units: []*protocol.Unit{
			{ChangeId: "users", Body: &protocol.Unit_Native{Native: &protocol.Envelope{ProviderId: "example.org/split", Kind: "example.org/split/collection",
				SchemaVersion: 1, Encoding: "json", Payload: []byte(`{"create":"users"}`)}}},
		}}
}

func TestEncodeMigrationConformance_HappyPath(t *testing.T) {
	c := qt.New(t)
	owner := &encodeOwner{}
	client, peer := newEncodeLoopback(formatDescription(), owner, formatHost()...)
	request := encodeMigrationRequest()
	before := proto.CloneOf(request)

	encoded, err := client.EncodeMigration(c.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(encoded.Body, qt.Equals, `["users",]`)
	c.Assert(peer.calls, qt.Equals, 1)
	c.Assert(owner.calls, qt.Equals, 1)
	c.Assert(proto.Equal(before, request), qt.IsTrue)
}

// The call is used only when both sides list the feature and the split it
// needs: the client sends nothing to a provider that does not offer it, and
// the server refuses a host that did not list both.
func TestEncodeMigrationNeedsBothSides(t *testing.T) {
	for _, test := range []struct {
		name        string
		description *protocol.Description
		listed      []string
	}{
		{"a provider that does not list it", splitDescription(), formatHost()},
		{"a host that does not list it", formatDescription(), formatHost()[:1]},
		{"a host that does not list the split", formatDescription(), formatHost()[1:]},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			owner := &encodeOwner{}
			server := negotiatedServer(Server{Description: test.description, MigrationSplits: &splitOwner{}, MigrationEncoder: owner}, test.listed...)
			peer := &encodeLoopback{server: server}
			client := &Client{description: server.negotiated(), rpc: peer}

			encoded, err := client.EncodeMigration(c.Context(), encodeMigrationRequest())

			c.Assert(err, qt.ErrorMatches, `.*migration format: the feature was not negotiated`)
			c.Assert(encoded, qt.IsNil)
			c.Assert(peer.calls, qt.Equals, 0)
			encoded, err = server.EncodeMigration(c.Context(), encodeMigrationRequest())
			c.Assert(status.Code(err), qt.Equals, codes.InvalidArgument)
			c.Assert(encoded, qt.IsNil)
			c.Assert(owner.calls, qt.Equals, 0)
		})
	}
}

// Both ends refuse a request without a direction before the owner sees it,
// and an invalid reply reaches no caller: the server refuses its owner's, and
// the client refuses one from a peer that is not the SDK server.
func TestEncodeMigrationConformance_FailurePath(t *testing.T) {
	c := qt.New(t)
	owner := &encodeOwner{}
	client, peer := newEncodeLoopback(formatDescription(), owner, formatHost()...)
	undirected := encodeMigrationRequest()
	undirected.Direction = protocol.EncodeMigrationRequest_DIRECTION_UNSPECIFIED
	_, err := client.EncodeMigration(c.Context(), undirected)
	c.Assert(err, qt.ErrorMatches, `.*migration format: the request needs a known direction`)
	c.Assert(peer.calls, qt.Equals, 0)
	_, err = peer.server.EncodeMigration(c.Context(), undirected)
	c.Assert(status.Code(err), qt.Equals, codes.InvalidArgument)
	c.Assert(owner.calls, qt.Equals, 0)

	owner.reply = &protocol.EncodedMigration{Body: "[]", Refusal: &protocol.MigrationEncodeRefusal{Reason: "the format holds no SQL"}}
	encoded, err := peer.server.EncodeMigration(c.Context(), encodeMigrationRequest())
	c.Assert(status.Code(err), qt.Equals, codes.Internal)
	c.Assert(encoded, qt.IsNil)
	encoded, err = client.EncodeMigration(c.Context(), encodeMigrationRequest())
	c.Assert(err, qt.ErrorMatches, `provider encode migration failed \(Internal\)`)
	c.Assert(encoded, qt.IsNil)

	peer.canned = owner.reply
	encoded, err = client.EncodeMigration(c.Context(), encodeMigrationRequest())
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*migration format: a refused migration has no body`)
	c.Assert(encoded, qt.IsNil)

	canceled, cancel := context.WithCancel(c.Context())
	cancel()
	peer.calls = 0
	_, err = client.EncodeMigration(canceled, encodeMigrationRequest())
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(peer.calls, qt.Equals, 0)
}

// formatServer serves every service formatDescription advertises.
func formatServer() Server {
	server := splitServer()
	server.Description = formatDescription()
	server.MigrationEncoder = &encodeOwner{}
	return server
}

// The service and its feature are advertised together, and a server without
// the service answers the call as unavailable.
func TestMigrationEncoderServiceMatchesItsAdvertisement(t *testing.T) {
	c := qt.New(t)
	c.Assert(formatServer().Validate(), qt.IsNil)
	without := formatServer()
	without.MigrationEncoder = nil
	c.Assert(without.Validate(), qt.ErrorMatches, `.*units\.migration-format advertisement differs from implementation`)
	unadvertised := formatServer()
	unadvertised.Description = splitDescription()
	c.Assert(unadvertised.Validate(), qt.ErrorMatches, `.*units\.migration-format advertisement differs from implementation`)
	_, err := negotiatedServer(without, formatHost()...).EncodeMigration(c.Context(), encodeMigrationRequest())
	c.Assert(status.Code(err), qt.Equals, codes.Unimplemented)
}
