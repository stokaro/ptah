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

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// fileHost lists what a host needs to render FILE units.
func fileHost() []string {
	return append(formatHost(), provider.RenderFileUnitsFeature)
}

// fileDescription is formatDescription with rendering, and FILE units on its
// engine.
func fileDescription() *protocol.Description {
	d := formatDescription()
	d.Features = append(d.Features, provider.RenderFeature, provider.RenderFileUnitsFeature)
	d.Engines[0].Features = append(d.Engines[0].Features, provider.RenderFileUnitsFeature)
	return d
}

// fileOwner renders each change as a native unit and keeps the form of each
// request it sees. Outside the FILE form a unit binds the instance it was
// planned against; in the FILE form it binds none, and the change named by
// refuse has no unit at all.
type fileOwner struct {
	forms  []protocol.RenderRequest_Form
	refuse string
	reply  *protocol.RenderResult
}

func (o *fileOwner) Render(_ context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	o.forms = append(o.forms, request.GetForm())
	if o.reply != nil {
		return o.reply, nil
	}
	file := request.GetForm() == protocol.RenderRequest_FILE
	result := &protocol.RenderResult{Complete: true}
	for _, change := range request.GetChanges() {
		if file && change.GetId() == o.refuse {
			return &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: change.GetId(), Reason: protocol.RenderRefusal_NO_FILE_FORM,
				Message: "the change holds only on the planned instance"}}, nil
		}
		payload := `{"drop":"` + change.GetObject().GetName() + `","instance":"7f3c"}`
		if file {
			payload = `{"drop":"` + change.GetObject().GetName() + `"}`
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Native{Native: &protocol.Envelope{
			ProviderId: "example.org/split", Kind: "example.org/split/collection", SchemaVersion: 1, Encoding: "json", Payload: []byte(payload)}}})
	}
	return result, nil
}

// fileLoopback forwards Render to a server adapter, or answers with a canned
// reply when one is set, as a peer that is not the SDK server could.
type fileLoopback struct {
	protocol.ProviderClient
	server *serverAdapter
	calls  int
	canned *protocol.RenderResult
}

func (l *fileLoopback) Render(ctx context.Context, request *protocol.RenderRequest, _ ...grpc.CallOption) (*protocol.RenderResult, error) {
	l.calls++
	if l.canned != nil {
		return l.canned, nil
	}
	return l.server.Render(ctx, request)
}

// newFileLoopback is a client and a server after a host listed hostFeatures
// to a provider that offers fileDescription.
func newFileLoopback(owner *fileOwner, hostFeatures ...string) (*Client, *fileLoopback) {
	server := formatServer()
	server.Description, server.Renderer = fileDescription(), owner
	adapter := negotiatedServer(server, hostFeatures...)
	peer := &fileLoopback{server: adapter}
	return &Client{description: adapter.negotiated(), rpc: peer}, peer
}

// dropCollections renders the removal of two collections in form.
func dropCollections(form protocol.RenderRequest_Form) *protocol.RenderRequest {
	drop := func(name string) *protocol.Change {
		return &protocol.Change{Id: name, Object: &protocol.Reference{Engine: "split", Kind: "table", Name: name},
			Operation: &protocol.Change_DropTable{DropTable: &protocol.Empty{}}}
	}
	return &protocol.RenderRequest{Engine: "split", Form: form, Changes: []*protocol.Change{drop("users"), drop("orders")}}
}

// The form reaches the owner unchanged: the FILE form renders units without
// the binding the ANY form carries.
func TestFileUnitsConformance_HappyPath(t *testing.T) {
	c := qt.New(t)
	owner := &fileOwner{}
	client, _ := newFileLoopback(owner, fileHost()...)

	file, err := client.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))
	c.Assert(err, qt.IsNil)
	bound, err := client.Render(c.Context(), dropCollections(protocol.RenderRequest_ANY))
	c.Assert(err, qt.IsNil)

	c.Assert(owner.forms, qt.DeepEquals, []protocol.RenderRequest_Form{protocol.RenderRequest_FILE, protocol.RenderRequest_ANY})
	c.Assert(string(file.Units[1].GetNative().GetPayload()), qt.Equals, `{"drop":"orders"}`)
	c.Assert(string(bound.Units[1].GetNative().GetPayload()), qt.Equals, `{"drop":"orders","instance":"7f3c"}`)
}

// A change without a FILE unit refuses the batch by name, and the refusal
// reaches the host.
func TestFileUnitsConformance_Refusal(t *testing.T) {
	c := qt.New(t)
	owner := &fileOwner{refuse: "orders"}
	client, _ := newFileLoopback(owner, fileHost()...)

	refused, err := client.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))

	c.Assert(err, qt.IsNil)
	c.Assert(refused.Complete, qt.IsFalse)
	c.Assert(refused.Units, qt.HasLen, 0)
	c.Assert(refused.Refusal.ChangeId, qt.Equals, "orders")
	c.Assert(refused.Refusal.Reason, qt.Equals, protocol.RenderRefusal_NO_FILE_FORM)
}

// A host that did not list the feature sends no FILE form: the client refuses
// it before sending, and the server before its owner sees it.
func TestFileUnitsConformance_NotNegotiated(t *testing.T) {
	for _, test := range []struct {
		name string
		host []string
	}{
		{"a host that does not list the feature", formatHost()},
		{"a host that lists it without migration formats", []string{provider.MigrationSplitFeature, provider.RenderFileUnitsFeature}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			owner := &fileOwner{}
			client, peer := newFileLoopback(owner, test.host...)

			rendered, err := client.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))
			c.Assert(err, qt.ErrorMatches, `.*render\.file-units was not negotiated`)
			c.Assert(rendered, qt.IsNil)
			c.Assert(peer.calls, qt.Equals, 0)
			rendered, err = peer.server.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))

			c.Assert(status.Code(err), qt.Equals, codes.InvalidArgument)
			c.Assert(rendered, qt.IsNil)
			c.Assert(owner.forms, qt.HasLen, 0)
		})
	}
}

// An invalid FILE reply reaches no caller: the server refuses its owner's,
// and the client refuses one from a peer that is not the SDK server.
func TestFileUnitsConformance_FailurePath(t *testing.T) {
	c := qt.New(t)
	textRefusal := &protocol.RenderResult{Refusal: &protocol.RenderRefusal{ChangeId: "orders", Reason: protocol.RenderRefusal_NO_TEXT_FORM, Message: "native only"}}
	owner := &fileOwner{reply: textRefusal}
	client, peer := newFileLoopback(owner, fileHost()...)

	rendered, err := peer.server.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))
	c.Assert(status.Code(err), qt.Equals, codes.Internal)
	c.Assert(rendered, qt.IsNil)
	peer.canned = textRefusal
	rendered, err = client.Render(c.Context(), dropCollections(protocol.RenderRequest_FILE))

	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*a file refusal needs a change of the request, NO_FILE_FORM and one line of text`)
	c.Assert(rendered, qt.IsNil)
}
