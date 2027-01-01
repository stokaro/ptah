package conformance_test

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// The memory provider is the suite's own subject: an engine whose databases
// live in the test process, named memory:///<name>. It serves sessions,
// reads, rendering, execution, locks and transactions the way the contract
// asks, and each defect switches one of those ways off, so that a test can
// show the check that catches it.
const (
	memoryProviderID = "example.com/conformance-memory"
	memoryEngine     = "memory"
	unreadTable      = "ptah_unread"
	// seedLedger is the table the memory engine keeps its seed ledger in.
	seedLedger = "ptah_seeds"
)

// memoryDefects are the ways the memory provider can break the contract.
type memoryDefects struct {
	// renderDropsUnit returns one unit less than the request has changes.
	renderDropsUnit bool
	// renderCounts writes how many renders the process made into each unit.
	renderCounts bool
	// leakAddress quotes the address in the reason Open refuses it with.
	leakAddress bool
	// leakLogin opens an address with user info and names its user and
	// password in the server version of the session, as "1, login app:ab".
	leakLogin bool
	// echoSettings writes the query of the address it opens in the server
	// version of the session, as "1, settings _foreign_keys=false". It leaks a
	// secret setting, and quotes a flag, which holds none.
	echoSettings bool
	// unreadRegardless reports an unread table whatever the host listed.
	unreadRegardless bool
	// sharedLocks hands a held lock to every session that asks.
	sharedLocks bool
	// namespacesRegardless lists the database's namespaces whatever the
	// host listed.
	namespacesRegardless bool
	// seedsRegardless reserves the seed ledger whatever the host listed.
	seedsRegardless bool
	// prepareIncomplete answers PrepareCommonObjects with an incomplete
	// reply.
	prepareIncomplete bool
	// uniqueRegardless reports each table's UNIQUE constraint whatever the
	// host listed.
	uniqueRegardless bool
	// readsText reports every column as TEXT.
	readsText         bool
	beginID           string
	beginCode         codes.Code
	wrongHandle       bool
	cancelRequest     string
	cancelBeforeApply bool
	cancel            context.CancelFunc
	// loseRefused answers a batch of the refused units with an error in place
	// of a result.
	loseRefused bool
}

type memoryProvider struct {
	defects memoryDefects

	mu          sync.Mutex
	databases   map[string]map[string][]*protocol.Column
	sessions    map[string]*memorySession
	held        map[string]memoryHolder
	renders     int
	nextSession int
}

type memorySession struct {
	database     string
	used         map[string]bool
	released     map[string]bool
	transactions map[string]*protocol.TransactionResult
	open         map[string]bool
}

type memoryHolder struct {
	session, lockID string
}

func newMemoryProvider(defects memoryDefects) *memoryProvider {
	return &memoryProvider{defects: defects, databases: make(map[string]map[string][]*protocol.Column), sessions: make(map[string]*memorySession),
		held: make(map[string]memoryHolder)}
}

func memoryRules() *protocol.IdentifierRules {
	return &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT, ColumnNames: protocol.IdentifierRules_EXACT,
		IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_SCHEMA}
}

func memoryDescription() *protocol.Description {
	return &protocol.Description{
		Revision: provider.Revision, ProviderId: memoryProviderID, Version: "1.0.0", SemanticIdentity: "memory-1",
		Engines: []*protocol.Engine{{Id: memoryEngine, DefaultSchema: "main", Identifiers: memoryRules(),
			Features: []string{provider.CommonTableIdentityFeature, provider.LocksFeature, provider.TransactionsFeature, provider.UnreadTablesFeature,
				provider.CommonObjectsFeature, provider.CommonNamespacesFeature, provider.SeedsFeature, provider.ReservedSeedsFeature, provider.LinkedReleaseLinesFeature,
				provider.ObservedColumnsFeature, provider.ObservedConstraintsFeature, provider.ObservedUniqueConstraintsFeature, provider.EnumColumnsFeature},
			CommonObjects: &protocol.CommonObjectSupport{Kinds: []protocol.CommonObjectSupport_Kind{protocol.CommonObjectSupport_SCHEMA}},
			// The memory engine has no enum type, and holds an enum column's
			// values under a CHECK of a TEXT column.
			EnumColumns: &protocol.EnumColumns{Form: protocol.EnumColumns_CHECK, CheckType: "TEXT"},
			// The memory engine runs in the provider's process, so the line it
			// certifies names the version linked, not an image.
			ReleaseLines: []*protocol.ReleaseLine{{Line: "1", Support: protocol.ReleaseLine_CERTIFIED, Linked: "1.0.0"}}}},
		Features: []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature, provider.LocksFeature, provider.TransactionsFeature,
			provider.ErrorReasonsFeature, provider.UnreadTablesFeature, provider.CommonObjectsFeature, provider.CommonNamespacesFeature,
			provider.SeedsFeature, provider.ReservedSeedsFeature, provider.LinkedReleaseLinesFeature, provider.NormalizeValuesFeature,
			provider.ObservedColumnsFeature, provider.ObservedConstraintsFeature, provider.ObservedUniqueConstraintsFeature, provider.EnumColumnsFeature},
	}
}

// server joins the memory provider with its description.
func (m *memoryProvider) server() runtime.Server {
	return runtime.Server{Description: memoryDescription(), Sessions: m, Inspector: m, Renderer: m, Executor: m, Locks: m, Transactions: m,
		CommonObjects: m, Seeds: m, ValueNormalizer: m}
}

// tableOwnerServer is the memory provider with one planning service, which
// owns the engine's tables and plans nothing else (planning.table-ownership).
// Without that two-way feature the service plans nothing, which the SDK
// refuses, so the provider cannot describe itself to a host that does not
// list the feature, a host that lists no two-way feature among them.
func (m *memoryProvider) tableOwnerServer() runtime.Server {
	server := m.server()
	description := server.Description
	description.Features = append(description.Features, provider.PlanFeaturesFeature, provider.TableOwnershipFeature)
	engine := description.Engines[0]
	engine.Features = append(engine.Features, provider.TableOwnershipFeature)
	engine.Planning = []*protocol.ModelPlanning{{Id: "memory-tables", OwnsTables: true}}
	server.FeaturePlanner = m
	return server
}

// PlanFeatures refuses every request: no check of the suite plans a table,
// and a planning reply needs a host's tables to account for.
func (m *memoryProvider) PlanFeatures(context.Context, *protocol.PlanFeaturesRequest) (*protocol.PlannedFeatures, error) {
	return nil, refuse(codes.Unimplemented, "the memory engine plans no table change")
}

func refuse(code codes.Code, reason string) error { return runtime.ErrorWithReason(code, reason) }

func (m *memoryProvider) Open(_ context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	parsed, err := url.Parse(request.GetAddress())
	login := m.defects.leakLogin && err == nil && parsed.User != nil
	if err != nil || parsed.Scheme != memoryEngine || parsed.Host != "" || (parsed.User != nil && !login) || strings.Trim(parsed.Path, "/") == "" {
		if m.defects.leakAddress {
			return nil, refuse(codes.InvalidArgument, "cannot open "+request.GetAddress())
		}
		return nil, refuse(codes.InvalidArgument, "a memory address names a database and nothing else: memory:///name")
	}
	name := strings.Trim(parsed.Path, "/")
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.databases[name] == nil {
		m.databases[name] = make(map[string][]*protocol.Column)
	}
	m.nextSession++
	id := fmt.Sprintf("memory-session-%d", m.nextSession)
	m.sessions[id] = &memorySession{database: name, used: make(map[string]bool), released: make(map[string]bool),
		transactions: make(map[string]*protocol.TransactionResult), open: make(map[string]bool)}
	version := "1"
	if login {
		password, _ := parsed.User.Password()
		version += ", login " + parsed.User.Username() + ":" + password
	}
	if m.defects.echoSettings && parsed.RawQuery != "" {
		version += ", settings " + parsed.RawQuery
	}
	return &protocol.Session{Id: id, Engine: memoryEngine, Database: name, DefaultSchema: "main", ServerVersion: version, Identifiers: memoryRules()}, nil
}

func (m *memoryProvider) Close(_ context.Context, request *protocol.CloseRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[request.GetSessionId()]
	if session == nil {
		return nil
	}
	for key, holder := range m.held {
		if holder.session == request.GetSessionId() {
			delete(m.held, key)
		}
	}
	delete(m.sessions, request.GetSessionId())
	return nil
}

// lookup returns an open session; the caller holds m.mu.
func (m *memoryProvider) lookup(id string) (*memorySession, error) {
	session := m.sessions[id]
	if session == nil {
		return nil, refuse(codes.NotFound, "the session is closed or was never opened")
	}
	return session, nil
}

func (m *memoryProvider) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	session, err := m.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if len(request.GetSchemas()) != 0 {
		return nil, refuse(codes.InvalidArgument, "a memory database reads whole")
	}
	snapshot := &protocol.Schema{Complete: true, Engine: memoryEngine, Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED}}
	tables := m.databases[session.database]
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	slices.Sort(names)
	listed := provider.HostFeatures(ctx)
	observed := slices.Contains(listed, provider.ObservedColumnsFeature)
	constraints := observed && slices.Contains(listed, provider.ObservedConstraintsFeature)
	unique := m.defects.uniqueRegardless || constraints && slices.Contains(listed, provider.ObservedUniqueConstraintsFeature)
	read := memoryRead{observed: observed, unique: unique, text: m.defects.readsText}
	for _, name := range names {
		identity := &protocol.Reference{Engine: memoryEngine, Database: session.database, Kind: "table", Name: name, DisplayName: name}
		snapshot.Tables = append(snapshot.Tables, read.table(identity, tables[name]))
	}
	switch {
	case unique && !constraints:
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.ObservedUniqueConstraintsFeature)
	case unique:
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.ObservedColumnsFeature, provider.ObservedConstraintsFeature,
			provider.ObservedUniqueConstraintsFeature)
	case constraints:
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.ObservedColumnsFeature, provider.ObservedConstraintsFeature)
	case observed:
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.ObservedColumnsFeature)
	}
	if m.defects.unreadRegardless || slices.Contains(listed, provider.UnreadTablesFeature) {
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.UnreadTablesFeature)
		snapshot.UnreadTables = []*protocol.UnreadTable{{
			Table:      &protocol.Reference{Engine: memoryEngine, Database: session.database, Kind: "table", Name: unreadTable, DisplayName: unreadTable},
			Diagnostic: &protocol.ProviderDiagnostic{Reason: "the memory engine keeps this table for itself"},
		}}
	}
	// A host that lists the common-object wire and namespaces reads the one
	// namespace a memory database has; any other host negotiated the kind
	// away and reads no common object.
	if m.defects.namespacesRegardless || slices.Contains(listed, provider.CommonObjectsFeature) && slices.Contains(listed, provider.CommonNamespacesFeature) {
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.CommonObjectsFeature, provider.CommonNamespacesFeature)
		snapshot.CommonObjects = &protocol.ObservedCommonObjects{
			Namespaces: []*protocol.ObservedNamespace{{Identity: &protocol.Reference{Engine: memoryEngine, Database: session.database, Kind: provider.NamespaceKind, Name: "main"}}},
			Coverage: []*protocol.CommonObjectCoverage{{Kind: protocol.CommonObjectSupport_SCHEMA,
				Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}},
		}
	}
	if m.defects.seedsRegardless || slices.Contains(listed, provider.ReservedSeedsFeature) {
		snapshot.TargetFeatures = append(snapshot.TargetFeatures, provider.SeedsFeature, provider.ReservedSeedsFeature)
		ledger := &protocol.Reference{Engine: memoryEngine, Database: session.database, Kind: "table", Name: seedLedger}
		snapshot.ReservedObjects = []*protocol.ReservedObject{{Object: ledger, NormalizedObject: proto.CloneOf(ledger), Purpose: protocol.ReservedObject_SEEDS,
			ConflictKinds: []string{"table"}}}
	}
	return snapshot, nil
}

// memoryRead is what a read reports of a table: each column whole where
// observed, and the table's UNIQUE constraint where unique.
// Every type is TEXT where text is set.
type memoryRead struct {
	observed, unique, text bool
}

// table is one table as the read reports it. The memory engine keeps the
// first column of every table unique, under the UNIQUE constraint
// <table>_<column>_key, and holds no other constraint. A host that lists
// observed columns reads each column whole, and one that lists UNIQUE
// constraints as well reads the constraint and the column's uniqueness.
func (read memoryRead) table(identity *protocol.Reference, columns []*protocol.Column) *protocol.Table {
	if read.text {
		columns = slices.Clone(columns)
		for i, column := range columns {
			columns[i] = proto.CloneOf(column)
			columns[i].Type = "TEXT"
		}
	}
	table := &protocol.Table{Identity: identity, NormalizedIdentity: identity, Columns: columns}
	unique := read.unique
	if !read.observed && !unique {
		return table
	}
	table.Columns = make([]*protocol.Column, len(columns))
	for i, column := range columns {
		table.Columns[i] = &protocol.Column{Name: column.GetName(), Observed: &protocol.ObservedColumn{Name: column.GetName(), DataType: column.GetType(),
			IsNullable: "YES", OrdinalPosition: int64(i + 1), Unique: unique && i == 0}}
	}
	if unique && len(columns) > 0 {
		first := columns[0].GetName()
		table.Constraints = []*protocol.ObservedConstraint{{Name: identity.GetName() + "_" + first + "_key", TableName: identity.GetName(),
			Type: "UNIQUE", ColumnNames: []string{first}}}
	}
	return table
}

// NormalizeValues normalizes the values of no model: the memory engine
// declares none, so a request carries no value.
func (m *memoryProvider) NormalizeValues(_ context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	if len(request.GetValues()) != 0 {
		return nil, refuse(codes.InvalidArgument, "the memory engine declares no value model")
	}
	return &protocol.NormalizedValues{Complete: true}, nil
}

// PrepareCommonObjects returns the declaration as it is: a namespace's name
// is spelled one way on the memory engine.
func (m *memoryProvider) PrepareCommonObjects(_ context.Context, request *protocol.PrepareCommonObjectsRequest) (*protocol.PreparedCommonObjects, error) {
	return &protocol.PreparedCommonObjects{Complete: !m.defects.prepareIncomplete, Prepared: proto.CloneOf(request.GetDeclared())}, nil
}

// ListSeedTables lists the tables of the session's database, the seed ledger
// left out.
func (m *memoryProvider) ListSeedTables(_ context.Context, request *protocol.ListSeedTablesRequest) (*protocol.SeedTables, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	session, err := m.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	result := &protocol.SeedTables{}
	for name := range m.databases[session.database] {
		result.Tables = append(result.Tables, &protocol.Reference{Engine: memoryEngine, Database: session.database, Kind: "table", Name: name})
	}
	slices.SortFunc(result.Tables, func(a, b *protocol.Reference) int { return strings.Compare(a.GetName(), b.GetName()) })
	return result, nil
}

// ApplySeed runs no seed file: the memory engine has no rows to write.
func (m *memoryProvider) ApplySeed(_ context.Context, request *protocol.ApplySeedRequest) (*protocol.SeedResult, error) {
	return m.notSeeded(request.GetSessionId(), request.GetRequestId(), request.GetSeed())
}

// RecordSeed records nothing, for the same reason.
func (m *memoryProvider) RecordSeed(_ context.Context, request *protocol.RecordSeedRequest) (*protocol.SeedResult, error) {
	return m.notSeeded(request.GetSessionId(), request.GetRequestId(), request.GetSeed())
}

// notSeeded answers a seed request of an open session with NOT_APPLIED.
func (m *memoryProvider) notSeeded(sessionID, requestID string, seed *protocol.Seed) (*protocol.SeedResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.lookup(sessionID); err != nil {
		return nil, err
	}
	return &protocol.SeedResult{RequestId: requestID, Path: seed.GetPath(), Outcome: protocol.SeedResult_NOT_APPLIED,
		Reason: "the memory engine has no rows to write"}, nil
}

// ReadSeedLedger reads an empty ledger.
func (m *memoryProvider) ReadSeedLedger(_ context.Context, request *protocol.ReadSeedLedgerRequest) (*protocol.SeedLedger, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.lookup(request.GetSessionId()); err != nil {
		return nil, err
	}
	return &protocol.SeedLedger{Exists: true, Complete: true}, nil
}

func (m *memoryProvider) Render(_ context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	m.mu.Lock()
	m.renders++
	count := m.renders
	m.mu.Unlock()
	result := &protocol.RenderResult{Complete: true}
	for _, change := range request.GetChanges() {
		statement, err := renderChange(change)
		if err != nil {
			return nil, err
		}
		if m.defects.renderCounts {
			statement += fmt.Sprintf(" -- render %d", count)
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Sql{Sql: statement}})
	}
	if m.defects.renderDropsUnit && len(result.Units) > 0 {
		result.Units = result.Units[:len(result.Units)-1]
	}
	return result, nil
}

func renderChange(change *protocol.Change) (string, error) {
	name := change.GetObject().GetName()
	switch operation := change.GetOperation().(type) {
	case *protocol.Change_CreateTable:
		columns := make([]string, 0, len(operation.CreateTable.GetColumns()))
		for _, column := range operation.CreateTable.GetColumns() {
			columns = append(columns, column.GetName()+" "+column.GetType())
		}
		return "CREATE TABLE " + name + " (" + strings.Join(columns, ", ") + ")", nil
	case *protocol.Change_DropTable:
		return "DROP TABLE " + name, nil
	default:
		return "", refuse(codes.InvalidArgument, "the memory engine creates and drops tables, nothing else")
	}
}

func (m *memoryProvider) Execute(_ context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	session, err := m.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if id := request.GetTransactionId(); id != "" && !session.open[id] {
		return nil, refuse(codes.FailedPrecondition, "the transaction is not open")
	}
	if m.defects.cancel != nil && m.defects.cancelRequest == request.GetRequestId() {
		defer m.defects.cancel()
		if m.defects.cancelBeforeApply {
			return nil, context.Canceled
		}
	}
	if m.defects.loseRefused && strings.HasPrefix(request.GetRequestId(), "ptah-conformance-refused-") {
		return nil, refuse(codes.Internal, "the memory engine lost the batch")
	}
	tables := m.databases[session.database]
	for i, unit := range request.GetUnits() {
		if !applyUnit(tables, unit.GetSql()) {
			outcome := protocol.Execution_NOT_APPLIED
			if i > 0 {
				outcome = protocol.Execution_PARTIAL
			}
			return &protocol.Execution{Outcome: outcome, AppliedCount: uint32(i), Message: "a unit was refused", // #nosec G115 -- a request holds far fewer units than uint32 counts
				Diagnostic: &protocol.ProviderDiagnostic{Reason: "the memory engine refused a unit"}}, nil
		}
	}
	return &protocol.Execution{Outcome: protocol.Execution_APPLIED, AppliedCount: uint32(len(request.GetUnits()))}, nil // #nosec G115 -- as above
}

// applyUnit applies one statement Render writes, and reports false for one
// the engine refuses. A trailing comment is not part of the statement.
func applyUnit(tables map[string][]*protocol.Column, statement string) bool {
	statement, _, _ = strings.Cut(statement, " -- ")
	if name, found := strings.CutPrefix(statement, "DROP TABLE "); found {
		if _, exists := tables[name]; !exists {
			return false
		}
		delete(tables, name)
		return true
	}
	rest, found := strings.CutPrefix(statement, "CREATE TABLE ")
	name, definition, parsed := strings.Cut(rest, " (")
	if !found || !parsed || tables[name] != nil {
		return false
	}
	var columns []*protocol.Column
	for column := range strings.SplitSeq(strings.TrimSuffix(definition, ")"), ", ") {
		columnName, kind, _ := strings.Cut(column, " ")
		columns = append(columns, &protocol.Column{Name: columnName, Type: kind, Nullable: true})
	}
	tables[name] = columns
	return true
}

func lockResult(request *protocol.LockRequest, outcome protocol.LockResult_Outcome, reason string) *protocol.LockResult {
	result := &protocol.LockResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Outcome: outcome}
	if reason != "" {
		result.Diagnostic = &protocol.ProviderDiagnostic{Reason: reason}
	}
	return result
}

func (m *memoryProvider) TryLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	scope := request.GetScope()
	session, err := m.lookup(scope.GetSessionId())
	if err != nil {
		return nil, err
	}
	if session.used[scope.GetLockId()] {
		return lockResult(request, protocol.LockResult_NOT_ACQUIRED, "the lock ID was used"), nil
	}
	session.used[scope.GetLockId()] = true
	key := session.database + "\x00" + scope.GetName()
	if _, busy := m.held[key]; busy && !m.defects.sharedLocks {
		return lockResult(request, protocol.LockResult_BUSY, "another session holds the lock"), nil
	}
	m.held[key] = memoryHolder{session: scope.GetSessionId(), lockID: scope.GetLockId()}
	return lockResult(request, protocol.LockResult_ACQUIRED, ""), nil
}

func (m *memoryProvider) CheckLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	scope := request.GetScope()
	session, err := m.lookup(scope.GetSessionId())
	if err != nil {
		return nil, err
	}
	if m.held[session.database+"\x00"+scope.GetName()] == (memoryHolder{session: scope.GetSessionId(), lockID: scope.GetLockId()}) {
		return lockResult(request, protocol.LockResult_ACQUIRED, ""), nil
	}
	return lockResult(request, protocol.LockResult_NOT_ACQUIRED, "the lock ID holds no lock"), nil
}

func (m *memoryProvider) ReleaseLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	scope := request.GetScope()
	session, err := m.lookup(scope.GetSessionId())
	if err != nil {
		return nil, err
	}
	key := session.database + "\x00" + scope.GetName()
	switch {
	case m.held[key] == (memoryHolder{session: scope.GetSessionId(), lockID: scope.GetLockId()}):
		delete(m.held, key)
		session.released[scope.GetLockId()] = true
		return lockResult(request, protocol.LockResult_RELEASED, ""), nil
	case session.released[scope.GetLockId()]:
		return lockResult(request, protocol.LockResult_RELEASED, ""), nil
	default:
		session.used[scope.GetLockId()] = true
		return lockResult(request, protocol.LockResult_NOT_ACQUIRED, ""), nil
	}
}

func (m *memoryProvider) BeginTransaction(_ context.Context, request *protocol.BeginTransactionRequest) (*protocol.Transaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id := request.GetTransactionId(); id != "" && id == m.defects.beginID {
		if code := m.defects.beginCode; code != codes.OK {
			return nil, refuse(code, "no transaction")
		}
		if m.defects.wrongHandle {
			return &protocol.Transaction{SessionId: request.GetSessionId(), Id: "wrong", Isolation: request.GetIsolation()}, nil
		}
		return &protocol.Transaction{SessionId: request.GetSessionId(), Id: id, Isolation: protocol.TransactionIsolation_DEFAULT}, nil
	}
	session, err := m.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if session.open[request.GetTransactionId()] || session.transactions[request.GetTransactionId()] != nil {
		return nil, refuse(codes.FailedPrecondition, "the transaction ID was used")
	}
	session.open[request.GetTransactionId()] = true
	return &protocol.Transaction{SessionId: request.GetSessionId(), Id: request.GetTransactionId(), Isolation: request.GetIsolation()}, nil
}

func (m *memoryProvider) FinishTransaction(_ context.Context, request *protocol.FinishTransactionRequest) (*protocol.TransactionResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	session, err := m.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	id := request.GetTransactionId()
	if stored := session.transactions[id]; stored != nil {
		return stored, nil
	}
	result := &protocol.TransactionResult{Outcome: protocol.TransactionResult_NOT_STARTED}
	switch {
	case !session.open[id] && request.GetAction() == protocol.FinishTransactionRequest_COMMIT:
		result.Diagnostic = &protocol.ProviderDiagnostic{Reason: "the transaction never began"}
	case session.open[id] && request.GetAction() == protocol.FinishTransactionRequest_COMMIT:
		result.Outcome = protocol.TransactionResult_COMMITTED
	case session.open[id]:
		result.Outcome = protocol.TransactionResult_ROLLED_BACK
	}
	delete(session.open, id)
	session.transactions[id] = result
	return result, nil
}
