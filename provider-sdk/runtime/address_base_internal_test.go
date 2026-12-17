package runtime

// White-box testing required: which address base directory the client puts
// into a request is observable only where the network would be. Through the
// in-memory transport the server validates the same field, so a client that
// left it out would still read as accepted; the peer has to replace the
// transport for the test to see what the client sent.

import (
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// basePeer records the address base directory of every request that carries
// an address, and answers each with a context that names the base.
type basePeer struct {
	protocol.ProviderClient
	opened, resolved, provisioned []string
}

func (p *basePeer) ResolveDatabaseContext(_ context.Context, request *protocol.DatabaseContextRequest, _ ...grpc.CallOption) (*protocol.DatabaseContext, error) {
	p.resolved = append(p.resolved, request.GetAddressBaseDirectory())
	return baseContext(request.GetAddressBaseDirectory()), nil
}

func (p *basePeer) Open(_ context.Context, request *protocol.OpenRequest, _ ...grpc.CallOption) (*protocol.Session, error) {
	p.opened = append(p.opened, request.GetAddressBaseDirectory())
	session := sessionReply()
	session.Context = baseContext(request.GetAddressBaseDirectory())
	session.Database = session.GetContext().GetDatabase()
	return session, nil
}

func (p *basePeer) ProvisionDevDatabase(_ context.Context, request *protocol.ProvisionDevRequest, _ ...grpc.CallOption) (*protocol.DevDatabase, error) {
	p.provisioned = append(p.provisioned, request.GetAddressBaseDirectory())
	return &protocol.DevDatabase{Lease: "lease-1", Url: "fixture://dev"}, nil
}

// baseContext is the context of fixture:app.db resolved against base, or of
// a database the provider's working directory holds when there is no base.
func baseContext(base string) *protocol.DatabaseContext {
	database := "working-directory/app.db"
	if base != "" {
		database = filepath.Join(base, "app.db")
	}
	return &protocol.DatabaseContext{Database: database, SourceDatabase: database}
}

// baseDescription is a provider of the fixture engine that resolves database
// contexts and provisions dev databases, with the provider features given.
func baseDescription(features ...string) *protocol.Description {
	return &protocol.Description{ProviderId: "example.org/fixture",
		Features: append([]string{provider.DatabaseContextFeature, provider.DevDatabaseFeature}, features...),
		Engines:  []*protocol.Engine{{Id: "fixture", Features: []string{provider.DatabaseContextFeature, provider.DevDatabaseFeature}}}}
}

func baseRequests(client *Client, c *qt.C, base string) {
	c.Helper()
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: base})
	c.Assert(err, qt.IsNil)
	c.Assert(session.GetId(), qt.Equals, "session")
	_, err = client.ResolveDatabaseContext(c.Context(), &protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: base})
	c.Assert(err, qt.IsNil)
	_, err = client.ProvisionDevDatabase(c.Context(), &protocol.ProvisionDevRequest{Engine: "fixture", Spec: "fixture://dev", AddressBaseDirectory: base})
	c.Assert(err, qt.IsNil)
}

// A negotiated feature puts the client's base into every request, so the
// context resolved before Open and the session agree. A request may name the
// client's base itself.
func TestClientSendsTheAddressBase_HappyPath(t *testing.T) {
	host := t.TempDir()
	for _, test := range []struct {
		name, requested, want string
	}{
		{name: "a request that names no base", requested: "", want: host},
		{name: "a request that names the client's base", requested: host, want: host},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			peer := &basePeer{}
			negotiated := provider.NegotiatedDescription(baseDescription(provider.AddressBaseFeature), []string{provider.DatabaseContextFeature, provider.AddressBaseFeature})
			client := &Client{description: negotiated, rpc: peer, addressBase: host}

			baseRequests(client, c, test.requested)

			c.Assert(peer.resolved, qt.DeepEquals, []string{test.want, test.want})
			c.Assert(peer.opened, qt.DeepEquals, []string{test.want})
			c.Assert(peer.provisioned, qt.DeepEquals, []string{test.want})
		})
	}
}

// Without the negotiated feature the client sends no base: the provider then
// resolves against its working directory, which is the host's. A base the
// request names is refused before anything is sent.
func TestClientSendsTheAddressBase_FailurePath(t *testing.T) {
	host := t.TempDir()
	for _, test := range []struct {
		name        string
		description *protocol.Description
	}{
		{name: "an older provider", description: baseDescription()},
		{name: "a host that does not list the feature", description: provider.NegotiatedDescription(baseDescription(provider.AddressBaseFeature), []string{provider.DatabaseContextFeature})},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			peer := &basePeer{}
			client := &Client{description: proto.CloneOf(test.description), rpc: peer, addressBase: host}

			baseRequests(client, c, "")

			c.Assert(peer.resolved, qt.DeepEquals, []string{"", ""})
			c.Assert(peer.opened, qt.DeepEquals, []string{""})
			c.Assert(peer.provisioned, qt.DeepEquals, []string{""})

			sent := &basePeer{}
			client.rpc = sent
			session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: host})
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(session, qt.IsNil)
			resolved, err := client.ResolveDatabaseContext(c.Context(), &protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: host})
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(resolved, qt.IsNil)
			provisioned, err := client.ProvisionDevDatabase(c.Context(), &protocol.ProvisionDevRequest{Engine: "fixture", Spec: "fixture://dev", AddressBaseDirectory: host})
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(provisioned, qt.IsNil)
			c.Assert(sent.resolved, qt.HasLen, 0)
			c.Assert(sent.opened, qt.HasLen, 0)
			c.Assert(sent.provisioned, qt.HasLen, 0)
		})
	}
}

// Every request of one client resolves against one directory, so a request
// that names a base other than the client's is refused before it is sent.
func TestClientRefusesAnotherAddressBase(t *testing.T) {
	c := qt.New(t)
	host, other := c.TempDir(), c.TempDir()
	peer := &basePeer{}
	negotiated := provider.NegotiatedDescription(baseDescription(provider.AddressBaseFeature), []string{provider.DatabaseContextFeature, provider.AddressBaseFeature})
	client := &Client{description: negotiated, rpc: peer, addressBase: host}

	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: other})
	c.Assert(err, qt.ErrorMatches, `.*the request names an address base directory other than the client's`)
	c.Assert(session, qt.IsNil)
	resolved, err := client.ResolveDatabaseContext(c.Context(), &protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: other})
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(resolved, qt.IsNil)
	provisioned, err := client.ProvisionDevDatabase(c.Context(), &protocol.ProvisionDevRequest{Engine: "fixture", Spec: "fixture://dev", AddressBaseDirectory: other})
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(provisioned, qt.IsNil)
	c.Assert(peer.resolved, qt.HasLen, 0)
	c.Assert(peer.opened, qt.HasLen, 0)
	c.Assert(peer.provisioned, qt.HasLen, 0)
}
