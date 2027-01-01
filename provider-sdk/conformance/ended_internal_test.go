package conformance

// White-box testing required: only an executable target has a process that
// can end, and a provider built on the SDK cannot end in Describe, which the
// SDK's server answers. The test gives a target a process of its own and ends
// it in the call under test. The integration tests end a real one.

import (
	"context"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// mortalProvider offers inspection of sessions it never opened. Its process
// ends in the call that ends selects.
type mortalProvider struct {
	protocol.ProviderClient
	ends   func(request any) bool
	exited atomic.Bool
}

// call answers as a broken connection does once the process is gone.
func (m *mortalProvider) call(request any) error {
	if m.ends(request) {
		m.exited.Store(true)
	}
	if m.exited.Load() {
		return status.Error(codes.Unavailable, "error reading from server: EOF")
	}
	return nil
}

func (m *mortalProvider) Describe(ctx context.Context, request *protocol.DescribeRequest, options ...grpc.CallOption) (*protocol.Description, error) {
	if err := m.call(request); err != nil {
		return nil, err
	}
	return m.ProviderClient.Describe(ctx, request, options...)
}

func (m *mortalProvider) Inspect(ctx context.Context, request *protocol.InspectRequest, options ...grpc.CallOption) (*protocol.Schema, error) {
	if err := m.call(request); err != nil {
		return nil, err
	}
	return m.ProviderClient.Inspect(ctx, request, options...)
}

// refusingSessions opens no session and reads none.
type refusingSessions struct{}

func (refusingSessions) Open(context.Context, *protocol.OpenRequest) (*protocol.Session, error) {
	return nil, status.Error(codes.InvalidArgument, "no address opens")
}

func (refusingSessions) Close(context.Context, *protocol.CloseRequest) error { return nil }

func (refusingSessions) Inspect(context.Context, *protocol.InspectRequest) (*protocol.Schema, error) {
	return nil, status.Error(codes.NotFound, "no session is open")
}

// mortalTarget starts a mortalProvider for each connection.
func mortalTarget(ends func(request any) bool) Target {
	server := runtime.Server{Sessions: refusingSessions{}, Inspector: refusingSessions{}, Description: &protocol.Description{
		Revision: provider.Revision, ProviderId: "example.org/mortal", Version: "1", SemanticIdentity: "1", Features: []string{provider.InspectFeature},
		Engines: []*protocol.Engine{{Id: "mortal", Identifiers: &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT,
			ColumnNames: protocol.IdentifierRules_EXACT, IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE}}}}}
	return Target{kind: "executable", connect: func(context.Context) (*link, error) {
		client, stop, err := runtime.ServeInMemory(server)
		if err != nil {
			return nil, err
		}
		mortal := &mortalProvider{ProviderClient: client, ends: ends}
		return &link{client: mortal, close: stop, exited: mortal.exited.Load}, nil
	}}
}

// details maps each failed check of a run to what it reports.
func details(report *Report) map[string]string {
	found := make(map[string]string)
	for _, result := range report.Failures() {
		found[result.ID] = result.Detail
	}
	return found
}

// A provider whose process ends where a check expects a refusal refused
// nothing. Each row ends it in the one call the check names, and only that
// check fails.
func TestCheck_AnEndedProcessIsNoRefusal(t *testing.T) {
	const ended = "the provider's process ended during the call"
	for _, test := range []struct {
		name string
		ends func(request any) bool
		want map[string]string
	}{
		{name: "a host of another major", want: map[string]string{checkOtherMajor: ended}, ends: func(request any) bool {
			describe, _ := request.(*protocol.DescribeRequest)
			return describe != nil && describe.GetRevision() != provider.Revision
		}},
		{name: "a repeated host feature", want: map[string]string{checkHostFeatures: ended}, ends: func(request any) bool {
			describe, _ := request.(*protocol.DescribeRequest)
			return describe != nil && len(describe.GetHostFeatures()) == 2
		}},
		{name: "a required feature it lacks", want: map[string]string{checkRequiredFeatures: ended}, ends: func(request any) bool {
			describe, _ := request.(*protocol.DescribeRequest)
			return len(describe.GetRequiredFeatures()) != 0
		}},
		{name: "a session it never opened", ends: func(request any) bool {
			inspect, _ := request.(*protocol.InspectRequest)
			return inspect.GetSessionId() == unknownSession
		}, want: map[string]string{checkUnknownSession: "Inspect under a host that lists every two-way feature: " + ended +
			"\nInspect under a host that lists no two-way feature: " + ended}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			report, err := Check(c.Context(), Config{Target: mortalTarget(test.ends), ProviderID: "example.org/mortal"})

			c.Assert(err, qt.IsNil)
			c.Assert(details(report), qt.DeepEquals, test.want)
		})
	}
}

// The control: the same provider, whose process never ends, conforms, and so
// does one that answers Unavailable itself and lives on.
func TestCheck_ALivingProcessMayRefuse(t *testing.T) {
	c := qt.New(t)
	target := mortalTarget(func(any) bool { return false })

	report, err := Check(c.Context(), Config{Target: target, ProviderID: "example.org/mortal"})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Err(), qt.IsNil)
	living := &link{exited: func() bool { return false }}
	refusal := status.Error(codes.Unavailable, "the lock server is busy")
	c.Assert(living.failure("TryLock", refusal), qt.Equals, refusal)
	c.Assert(living.gone(), qt.IsNil)
}

// A later call on the same process names the one that ended it, which may be
// a call no check reports.
func TestALaterCallNamesTheOneThatEndedTheProcess(t *testing.T) {
	c := qt.New(t)
	dead := &link{exited: func() bool { return true }}
	c.Assert(dead.gone(), qt.ErrorMatches, "the provider's process had already ended before the call")

	c.Assert(dead.failure("Close", status.Error(codes.Unavailable, "EOF")), qt.Equals, errEnded)

	c.Assert(dead.gone(), qt.ErrorIs, errAlreadyEnded)
	c.Assert(dead.gone(), qt.ErrorMatches, "the provider's process had already ended before the call; it ended during Close")
}
