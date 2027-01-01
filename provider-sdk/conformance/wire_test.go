package conformance_test

import (
	"context"
	"slices"
	"strings"
	"sync"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// wireDefects are the ways a provider that implements the wire service
// itself can break the contract where the SDK's server would not let it.
type wireDefects struct {
	acceptRevision, acceptContract, acceptRequirement                  bool
	futureMinimum, unstable, unadvertised, unknownSession              bool
	failOpen, stillOpen, closeBoth, leakStatus, leakContext, noInspect bool
	prefix                                                             string
	// describeAll answers every Describe as a host that lists every two-way
	// feature asked.
	describeAll bool
	// reasonAlways gives every refusal a reason, negotiated or not.
	reasonAlways bool
	// renderUnimplemented answers Render with Unimplemented although the
	// description offers it.
	renderUnimplemented bool
	// imageAndLinked describes the certified release line with an image
	// beside the linked engine it names.
	imageAndLinked bool
	// enumColumnsRegardless describes the memory engine's enum columns to a
	// host that did not list schema.enum-columns.
	enumColumnsRegardless bool
	// ownProtocolRefusal refuses PrepareCommonObjects for a host that did not
	// list schema.common-objects itself, as InvalidArgument with a protocol
	// error of its own words, before the SDK's server sees the request.
	ownProtocolRefusal bool
	// loseCommit answers no commit.
	loseCommit bool
}

// wireProvider forwards each call to the memory provider behind the SDK's
// server, and its defects change what it sends back.
type wireProvider struct {
	protocol.UnimplementedProviderServer
	inner   protocol.ProviderClient
	defects wireDefects
	// exclusive, when set, keeps the databases a session of this connection
	// opened from every other connection, which is process, as an engine
	// linked into its provider keeps other processes out.
	exclusive *exclusiveDatabases
	process   int

	mu sync.Mutex
	// hostFeatures are what the host listed in the last Describe of this
	// connection.
	hostFeatures []string
	opened       int
	lastClosed   string
	lastSnapshot *protocol.Schema
	concurrent   map[string]bool
}

// wireTarget is the memory provider behind a wire provider with defects. Each
// connection gets a server of its own, with a negotiation of its own, over
// the same databases.
func wireTarget(c *qt.C, memory *memoryProvider, defects wireDefects) func() protocol.ProviderServer {
	starts := newExclusiveDatabases()
	return func() protocol.ProviderServer {
		client, stop, err := runtime.ServeInMemory(memory.server())
		c.Assert(err, qt.IsNil)
		c.Cleanup(stop)
		return &wireProvider{inner: client, defects: defects, process: starts.process(), concurrent: make(map[string]bool)}
	}
}

// exclusiveDatabases is what an engine linked into its provider keeps: one
// process holds a database from the Open of its first session to the Close
// of its last, and the other processes cannot open it meanwhile. Each
// connection of a wire target is a process.
type exclusiveDatabases struct {
	mu        sync.Mutex
	processes int
	holders   map[string]int
	sessions  map[string]string
	open      map[string]int
}

func newExclusiveDatabases() *exclusiveDatabases {
	return &exclusiveDatabases{holders: make(map[string]int), sessions: make(map[string]string), open: make(map[string]int)}
}

// process returns the number of a new process.
func (e *exclusiveDatabases) process() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.processes++
	return e.processes
}

// enter opens a session of address for process with open, unless another
// process holds the database.
func (e *exclusiveDatabases) enter(process int, address string, open func() (*protocol.Session, error)) (*protocol.Session, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if holder, held := e.holders[address]; held && holder != process {
		return nil, status.Error(codes.FailedPrecondition, "another process holds the database")
	}
	session, err := open()
	if err != nil {
		return nil, err
	}
	e.holders[address] = process
	e.sessions[session.GetId()] = address
	e.open[address]++
	return session, nil
}

// leave releases a closed session, and the database with its process's last
// session.
func (e *exclusiveDatabases) leave(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	address, found := e.sessions[id]
	if !found {
		return
	}
	delete(e.sessions, id)
	if e.open[address]--; e.open[address] == 0 {
		delete(e.open, address)
		delete(e.holders, address)
	}
}

// exclusiveWireTarget is the memory provider behind a wire provider whose
// engine one process holds at a time, as an engine linked into its provider
// is: each connection is a process, and a database one process has a session
// of refuses every other.
func exclusiveWireTarget(c *qt.C, memory *memoryProvider) func() protocol.ProviderServer {
	exclusive := newExclusiveDatabases()
	return func() protocol.ProviderServer {
		client, stop, err := runtime.ServeInMemory(memory.server())
		c.Assert(err, qt.IsNil)
		c.Cleanup(stop)
		return &wireProvider{inner: client, exclusive: exclusive, process: exclusive.process()}
	}
}

// refusal is the error the wire provider sends for err.
func (w *wireProvider) refusal(err error) error {
	if err == nil || !w.defects.reasonAlways {
		return err
	}
	reported := status.Convert(err)
	if len(reported.Details()) != 0 {
		return err
	}
	reasoned, detailErr := reported.WithDetails(&protocol.ProviderDiagnostic{Reason: "the wire provider refused the call"})
	if detailErr != nil {
		return err
	}
	return reasoned.Err()
}

func (w *wireProvider) Describe(ctx context.Context, request *protocol.DescribeRequest) (*protocol.Description, error) {
	w.mu.Lock()
	w.hostFeatures = slices.Clone(request.GetHostFeatures())
	w.mu.Unlock()
	if w.defects.describeAll {
		request.HostFeatures = provider.TwoWayFeatures()
	}
	switch {
	case w.defects.acceptRevision && request.GetRevision() != provider.Revision,
		w.defects.acceptContract && request.GetRevision() == provider.Revision && request.GetHostContract().GetMajor() > provider.Revision,
		w.defects.acceptRequirement && slices.Contains(request.GetRequiredFeatures(), "ptah.conformance.unoffered-feature"):
		return memoryDescription(), nil
	case w.defects.futureMinimum && request.GetHostContract() == nil:
		return nil, status.Error(codes.FailedPrecondition, "host too old")
	}
	reply, err := w.inner.Describe(ctx, request)
	if err == nil {
		if w.defects.unstable && w.process > 1 && slices.Equal(request.GetHostFeatures(), provider.TwoWayFeatures()) {
			reply.Version = "2.0.0"
		}
		if w.defects.futureMinimum {
			reply.MinContract = &protocol.ContractVersion{Major: provider.Revision, Minor: provider.ContractMinor + 1}
		}
		if w.defects.leakContext && slices.Contains(request.GetHostFeatures(), provider.DatabaseContextFeature) {
			reply.Features = append(reply.Features, provider.DatabaseContextFeature)
			reply.Engines[0].Features = append(reply.Engines[0].Features, provider.DatabaseContextFeature)
		}
		if w.defects.noInspect {
			reply.Features = slices.DeleteFunc(reply.Features, func(name string) bool { return name == provider.InspectFeature })
		}
	}
	if err == nil && w.defects.enumColumnsRegardless && !slices.Contains(reply.GetFeatures(), provider.EnumColumnsFeature) {
		engine := reply.GetEngines()[0]
		reply.Features = append(reply.Features, provider.EnumColumnsFeature)
		engine.Features = append(engine.Features, provider.EnumColumnsFeature)
		engine.EnumColumns = &protocol.EnumColumns{Form: protocol.EnumColumns_CHECK, CheckType: "TEXT"}
	}
	if err == nil && w.defects.imageAndLinked {
		for _, line := range reply.GetEngines()[0].GetReleaseLines() {
			line.Image = "example.com/memory:1"
		}
	}
	return reply, w.refusal(err)
}

func (w *wireProvider) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	if w.exclusive != nil {
		return w.exclusive.enter(w.process, request.GetAddress(), func() (*protocol.Session, error) { return w.inner.Open(ctx, request) })
	}
	if w.defects.leakStatus && strings.Contains(request.GetAddress(), "@") {
		return nil, status.Error(codes.Unauthenticated, "cannot open "+request.GetAddress())
	}
	if w.defects.failOpen && w.process == 1 && request.GetAddress() != "" {
		w.mu.Lock()
		w.opened++
		first := w.opened == 1
		w.mu.Unlock()
		if first {
			return nil, status.Error(codes.Unavailable, "cannot open")
		}
	}
	reply, err := w.inner.Open(ctx, request)
	if w.defects.closeBoth && err == nil {
		w.mu.Lock()
		w.concurrent[reply.GetId()] = true
		w.mu.Unlock()
	}
	return reply, w.refusal(err)
}

func (w *wireProvider) Close(ctx context.Context, request *protocol.CloseRequest) (*protocol.Empty, error) {
	if w.defects.stillOpen && request.GetSessionId() != "" {
		snapshot, err := w.inner.Inspect(ctx, &protocol.InspectRequest{SessionId: request.GetSessionId()})
		if err == nil {
			w.mu.Lock()
			w.lastSnapshot = snapshot
			w.mu.Unlock()
		}
	}
	reply, err := w.inner.Close(ctx, request)
	if err == nil {
		w.mu.Lock()
		w.lastClosed = request.GetSessionId()
		delete(w.concurrent, w.lastClosed)
		for id := range w.concurrent {
			_, _ = w.inner.Close(ctx, &protocol.CloseRequest{SessionId: id})
			delete(w.concurrent, id)
		}
		w.mu.Unlock()
	}
	if w.exclusive != nil && err == nil {
		w.exclusive.leave(request.GetSessionId())
	}
	return reply, w.refusal(err)
}

func (w *wireProvider) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	if w.defects.noInspect {
		return nil, status.Error(codes.Unimplemented, "no inspection")
	}
	w.mu.Lock()
	stale := w.defects.stillOpen && w.lastClosed != "" && w.lastClosed == request.GetSessionId()
	snapshot := w.lastSnapshot
	w.mu.Unlock()
	if stale && snapshot != nil {
		return snapshot, nil
	}
	if w.defects.unknownSession && request.GetSessionId() == "ptah-conformance-unknown-session" {
		return &protocol.Schema{Complete: true, Engine: memoryEngine, Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED}}, nil
	}
	reply, err := w.inner.Inspect(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	if w.defects.renderUnimplemented {
		return nil, status.Error(codes.Unimplemented, "rendering is not implemented yet")
	}
	reply, err := w.inner.Render(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	reply, err := w.inner.Execute(ctx, request)
	if err == nil && request.GetRequestId() == "ptah-conformance-refused-prefix" {
		switch w.defects.prefix {
		case "unknown":
			reply.Outcome = protocol.Execution_UNKNOWN
		case "not applied":
			reply.Outcome = protocol.Execution_NOT_APPLIED
			reply.AppliedCount = 0
		case "wrong count":
			reply.AppliedCount = 0
		case "applied":
			reply.Outcome = protocol.Execution_APPLIED
			reply.AppliedCount = 2
		}
	}
	return reply, w.refusal(err)
}

func (w *wireProvider) TryLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	reply, err := w.inner.TryLock(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) CheckLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	reply, err := w.inner.CheckLock(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) ReleaseLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	reply, err := w.inner.ReleaseLock(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) BeginTransaction(ctx context.Context, request *protocol.BeginTransactionRequest) (*protocol.Transaction, error) {
	reply, err := w.inner.BeginTransaction(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) FinishTransaction(ctx context.Context, request *protocol.FinishTransactionRequest) (*protocol.TransactionResult, error) {
	if w.defects.loseCommit && request.GetAction() == protocol.FinishTransactionRequest_COMMIT {
		return nil, status.Error(codes.Unavailable, "the commit got no answer")
	}
	reply, err := w.inner.FinishTransaction(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) PrepareCommonObjects(ctx context.Context, request *protocol.PrepareCommonObjectsRequest) (*protocol.PreparedCommonObjects, error) {
	w.mu.Lock()
	listed := slices.Contains(w.hostFeatures, provider.CommonObjectsFeature)
	w.mu.Unlock()
	if w.defects.ownProtocolRefusal && !listed {
		return nil, status.Error(codes.InvalidArgument, provider.ErrProtocol.Error()+": the wire provider does not prepare common objects for this host")
	}
	reply, err := w.inner.PrepareCommonObjects(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) ListSeedTables(ctx context.Context, request *protocol.ListSeedTablesRequest) (*protocol.SeedTables, error) {
	reply, err := w.inner.ListSeedTables(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) ApplySeed(ctx context.Context, request *protocol.ApplySeedRequest) (*protocol.SeedResult, error) {
	reply, err := w.inner.ApplySeed(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) RecordSeed(ctx context.Context, request *protocol.RecordSeedRequest) (*protocol.SeedResult, error) {
	reply, err := w.inner.RecordSeed(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) ReadSeedLedger(ctx context.Context, request *protocol.ReadSeedLedgerRequest) (*protocol.SeedLedger, error) {
	reply, err := w.inner.ReadSeedLedger(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) NormalizeValues(ctx context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	reply, err := w.inner.NormalizeValues(ctx, request)
	return reply, w.refusal(err)
}

func (w *wireProvider) ResolveDatabaseContext(_ context.Context, request *protocol.DatabaseContextRequest) (*protocol.DatabaseContext, error) {
	if w.defects.leakContext {
		return &protocol.DatabaseContext{Database: request.GetAddress(), SourceDatabase: "source"}, nil
	}
	if w.defects.unadvertised {
		return &protocol.DatabaseContext{}, nil
	}
	return nil, status.Error(codes.Unimplemented, "no context")
}
