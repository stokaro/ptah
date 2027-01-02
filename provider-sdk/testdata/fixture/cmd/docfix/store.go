package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// collection is one stored collection. Schema is the collection's group.
// Shape names how the store lays the collection out, which it cannot change
// in place. Instance names the collection the store created; a collection
// created again is another instance.
type collection struct {
	Schema   string `json:"schema"`
	Name     string `json:"name"`
	Capacity int64  `json:"capacity"`
	Shape    string `json:"shape,omitempty"`
	Instance string `json:"instance,omitempty"`
}

// state is the whole database: its collections by schema and name, the
// checkpoints of creations an interrupted attempt left half done, and the
// revision histories the host keeps in it, each revision in the Protobuf JSON
// mapping.
type state struct {
	Collections map[string]*collection       `json:"collections"`
	Checkpoints map[string]bool              `json:"checkpoints,omitempty"`
	Histories   map[string][]json.RawMessage `json:"histories,omitempty"`
}

func collectionKey(schema, name string) string { return schema + "\x00" + name }

func (s *state) clone() *state {
	cloned := &state{Collections: make(map[string]*collection, len(s.Collections)), Checkpoints: maps.Clone(s.Checkpoints),
		Histories: make(map[string][]json.RawMessage, len(s.Histories))}
	if cloned.Checkpoints == nil {
		cloned.Checkpoints = make(map[string]bool)
	}
	for key, stored := range s.Collections {
		copied := *stored
		cloned.Collections[key] = &copied
	}
	for key, revisions := range s.Histories {
		cloned.Histories[key] = slices.Clone(revisions)
	}
	return cloned
}

// collections returns the stored collections in the order of their schema
// and name.
func (s *state) collections() []*collection {
	keys := slices.Sorted(maps.Keys(s.Collections))
	ordered := make([]*collection, 0, len(keys))
	for _, key := range keys {
		ordered = append(ordered, s.Collections[key])
	}
	return ordered
}

// lock is a lock a session holds: a file beside the store that names its
// holder.
type lock struct {
	path    string
	token   string
	outcome protocol.LockResult_Outcome
}

// session is an open database: the file's path, the transaction it runs,
// the outcome of every transaction ID it reserved, and its locks by ID.
type session struct {
	path         string
	closed       bool
	active       string
	staged       *state
	transactions map[string]protocol.TransactionResult_Outcome
	locks        map[string]*lock
}

// documentOwner serves every service of the engine. One mutex orders the
// process's reads and writes of every database file.
type documentOwner struct {
	mu       sync.Mutex
	sessions map[string]*session
	// selected is whether the engine selects collections by schema and name,
	// so that a read reports each in the session's store and an identity
	// names a collection's group as its schema rather than as its path.
	selected bool
	// fileUnits is whether the provider lists render.file-units.
	fileUnits bool
	// createFirst is whether a replacement's creation is planned ahead of its
	// drop.
	createFirst bool
	// unread are the schemas a read leaves out, each with all below it.
	unread []string
}

// newDocumentOwner serves the engine in the shape the environment selects;
// see the package comment.
func newDocumentOwner() *documentOwner {
	_, unselected := os.LookupEnv(unselectedVariable)
	_, noFileUnits := os.LookupEnv(noFileUnitsVariable)
	_, createFirst := os.LookupEnv(createFirstVariable)
	return &documentOwner{sessions: make(map[string]*session), selected: !unselected, fileUnits: !noFileUnits, createFirst: createFirst,
		unread: strings.FieldsFunc(os.Getenv(unreadSchemasVariable), func(r rune) bool { return r == ',' })}
}

// errAddress is the refusal of an address of another shape.
var errAddress = errors.New("the docfix engine opens docfix://[user[:password]@]host:port[,host:port...]/?path=<absolute path>")

// databasePath is the absolute path an address of the engine names. The
// address is a seed list, which net/url refuses, so it is read by hand: the
// scheme, the credentials and hosts up to the first slash, and the path
// query parameter after it.
func databasePath(address string) (string, error) {
	rest, found := strings.CutPrefix(address, engineID+"://")
	if !found {
		return "", errAddress
	}
	authority, tail, found := strings.Cut(rest, "/")
	if !found {
		return "", errAddress
	}
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		user, password, hasPassword := strings.Cut(authority[:at], ":")
		if hasPassword && password != "fixture" {
			return "", errors.New("authentication failed for user " + user)
		}
		authority = authority[at+1:]
	}
	if authority == "" || slices.Contains(strings.Split(authority, ","), "") {
		return "", errAddress
	}
	query, found := strings.CutPrefix(tail, "?")
	if !found {
		return "", errAddress
	}
	values, err := url.ParseQuery(query)
	if err != nil || len(values["path"]) != 1 || !filepath.IsAbs(values.Get("path")) {
		return "", errAddress
	}
	return values.Get("path"), nil
}

// read reads the database at path. A file that does not exist is an empty
// database.
func read(path string) (*state, error) {
	content, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return &state{Collections: make(map[string]*collection), Histories: make(map[string][]json.RawMessage)}, nil
	}
	if err != nil {
		return nil, errors.New("the docfix database cannot be read")
	}
	stored := &state{}
	if err := json.Unmarshal(content, stored); err != nil {
		return nil, errors.New("the docfix database is not a store of this engine")
	}
	if stored.Collections == nil {
		stored.Collections = make(map[string]*collection)
	}
	if stored.Histories == nil {
		stored.Histories = make(map[string][]json.RawMessage)
	}
	return stored, nil
}

// write replaces the database at path with stored.
func write(path string, stored *state) error {
	content, err := json.MarshalIndent(stored, "", "  ")
	if err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, content, 0o600); err != nil {
		return errors.New("the docfix database cannot be written")
	}
	if err := os.Rename(temporary, path); err != nil {
		return errors.New("the docfix database cannot be written")
	}
	return nil
}

func (o *documentOwner) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	if request.GetEngine() != engineID {
		return nil, errors.New("the provider serves the docfix engine only")
	}
	path, err := databasePath(request.GetAddress())
	if err != nil {
		return nil, err
	}
	if _, err := read(path); err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	id := rand.Text()
	o.sessions[id] = &session{path: path, transactions: make(map[string]protocol.TransactionResult_Outcome), locks: make(map[string]*lock)}
	// A change of a collection runs outside any transaction, as a document
	// store runs it, so the session reports no transactional DDL: a schema
	// apply runs with --tx-mode none, and a migration commits each unit on its
	// own. Every store serves every feature of the engine, so a read and a
	// source decode capture their values under one profile.
	return &protocol.Session{Id: id, Engine: engineID, Database: path, ServerVersion: "docfix-1", Identifiers: o.sessionRules(ctx),
		Features: o.readFeatures(ctx)}, nil
}

func (o *documentOwner) Close(_ context.Context, request *protocol.CloseRequest) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	found := o.sessions[request.GetSessionId()]
	if found == nil {
		return nil
	}
	for _, held := range found.locks {
		if held.outcome == protocol.LockResult_ACQUIRED {
			held.release()
		}
	}
	found.closed, found.active, found.staged = true, "", nil
	delete(o.sessions, request.GetSessionId())
	return nil
}

// lookup returns an open session. The caller holds o.mu.
func (o *documentOwner) lookup(id string) (*session, error) {
	found := o.sessions[id]
	if found == nil || found.closed {
		return nil, errors.New("unknown or closed docfix session")
	}
	return found, nil
}

// guard verifies every lock the session acquired, as a provider must before
// it changes the database under them. The caller holds o.mu.
func (s *session) guard() error {
	for _, held := range s.locks {
		if held.outcome == protocol.LockResult_ACQUIRED && !held.held() {
			held.outcome = protocol.LockResult_LOST
		}
		if held.outcome == protocol.LockResult_LOST {
			return provider.ErrLockLost
		}
	}
	return nil
}

// view returns the state a call reads and writes: the staged state of the
// session's transaction, or the file's. commit writes a change made outside
// a transaction. The caller holds o.mu.
func (s *session) view(transaction string) (current *state, commit func(*state) error, err error) {
	if transaction == "" {
		if s.active != "" {
			return nil, nil, errors.New("the session runs a transaction")
		}
		current, err = read(s.path)
		return current, func(changed *state) error { return write(s.path, changed) }, err
	}
	if s.active != transaction {
		return nil, nil, errors.New("the transaction is not active in this session")
	}
	return s.staged, func(changed *state) error {
		s.staged = changed
		return nil
	}, nil
}

func (o *documentOwner) BeginTransaction(_ context.Context, request *protocol.BeginTransactionRequest) (*protocol.Transaction, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	id := request.GetTransactionId()
	if _, reserved := s.transactions[id]; reserved {
		return nil, errors.New("the transaction ID was used")
	}
	s.transactions[id] = protocol.TransactionResult_NOT_STARTED
	if s.active != "" {
		return nil, errors.New("the session runs another transaction")
	}
	staged, err := read(s.path)
	if err != nil {
		return nil, err
	}
	s.active, s.staged, s.transactions[id] = id, staged, protocol.TransactionResult_UNKNOWN
	return &protocol.Transaction{SessionId: request.GetSessionId(), Id: id, Isolation: request.GetIsolation()}, nil
}

func (o *documentOwner) FinishTransaction(_ context.Context, request *protocol.FinishTransactionRequest) (*protocol.TransactionResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	id := request.GetTransactionId()
	outcome, reserved := s.transactions[id]
	if !reserved {
		s.transactions[id] = protocol.TransactionResult_NOT_STARTED
		return &protocol.TransactionResult{Outcome: protocol.TransactionResult_NOT_STARTED}, nil
	}
	if s.active != id {
		return &protocol.TransactionResult{Outcome: outcome}, nil
	}
	outcome = protocol.TransactionResult_ROLLED_BACK
	if request.GetAction() == protocol.FinishTransactionRequest_COMMIT && s.guard() == nil {
		outcome = protocol.TransactionResult_COMMITTED
		if err := write(s.path, s.staged); err != nil {
			outcome = protocol.TransactionResult_UNKNOWN
		}
	}
	s.active, s.staged, s.transactions[id] = "", nil, outcome
	return &protocol.TransactionResult{Outcome: outcome}, nil
}

// historyKey names a revision store by its schema and table.
func historyKey(scope *protocol.HistoryScope) string {
	return collectionKey(scope.GetSchema(), scope.GetTable())
}

func (o *documentOwner) PrepareHistory(_ context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	result := &protocol.HistoryResult{Scope: proto.CloneOf(request.GetScope()), RequestId: request.GetRequestId(), Outcome: protocol.HistoryResult_REFUSED}
	s, err := o.lookup(request.GetScope().GetSessionId())
	if err != nil {
		return nil, err
	}
	if request.GetScope().GetFormat() != protocol.HistoryScope_NATIVE {
		return result, nil
	}
	if err := s.guard(); err != nil {
		return nil, err
	}
	current, commit, err := s.view("")
	if err != nil {
		return nil, err
	}
	if _, exists := current.Histories[historyKey(request.GetScope())]; !exists {
		current.Histories[historyKey(request.GetScope())] = make([]json.RawMessage, 0)
		if err := commit(current); err != nil {
			return nil, err
		}
	}
	result.Outcome = protocol.HistoryResult_APPLIED
	return result, nil
}

func (o *documentOwner) ReadHistory(_ context.Context, request *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetScope().GetSessionId())
	if err != nil {
		return nil, err
	}
	if request.GetScope().GetFormat() != protocol.HistoryScope_NATIVE {
		return nil, errors.New("the docfix engine keeps native history only")
	}
	current, _, err := s.view(request.GetScope().GetTransactionId())
	if err != nil {
		return nil, err
	}
	stored, exists := current.Histories[historyKey(request.GetScope())]
	if len(stored) > int(request.GetMaxRevisions()) {
		return nil, errors.New("the history holds more revisions than the read allows")
	}
	snapshot := &protocol.HistorySnapshot{Scope: proto.CloneOf(request.GetScope()), Exists: exists, Complete: true}
	for _, raw := range stored {
		revision := &protocol.HistoryRevision{}
		if err := protojson.Unmarshal(raw, revision); err != nil {
			return nil, errors.New("the history holds a revision this engine did not write")
		}
		snapshot.Revisions = append(snapshot.Revisions, revision)
	}
	return snapshot, nil
}

// MutateHistory compares and swaps one revision: it inserts a revision no
// stored one has the version of, replaces or deletes one equal to the
// expected revision, and otherwise answers CONFLICT.
func (o *documentOwner) MutateHistory(_ context.Context, request *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	scope := request.GetScope()
	result := &protocol.HistoryResult{Scope: proto.CloneOf(scope), RequestId: request.GetRequestId(), Outcome: protocol.HistoryResult_CONFLICT}
	s, err := o.lookup(scope.GetSessionId())
	if err != nil {
		return nil, err
	}
	if scope.GetFormat() != protocol.HistoryScope_NATIVE {
		result.Outcome = protocol.HistoryResult_REFUSED
		return result, nil
	}
	if err := s.guard(); err != nil {
		return nil, err
	}
	current, commit, err := s.view(scope.GetTransactionId())
	if err != nil {
		return nil, err
	}
	stored, exists := current.Histories[historyKey(scope)]
	if !exists {
		result.Outcome = protocol.HistoryResult_REFUSED
		return result, nil
	}
	version := request.GetExpected().GetVersion()
	if request.GetExpected() == nil {
		version = request.GetReplacement().GetVersion()
	}
	index := slices.IndexFunc(stored, func(raw json.RawMessage) bool {
		revision := &protocol.HistoryRevision{}
		return protojson.Unmarshal(raw, revision) == nil && revision.GetVersion() == version
	})
	var matches bool
	if index >= 0 && request.GetExpected() != nil {
		revision := &protocol.HistoryRevision{}
		matches = protojson.Unmarshal(stored[index], revision) == nil && proto.Equal(revision, request.GetExpected())
	}
	switch {
	case request.GetExpected() == nil && index < 0:
		encoded, err := protojson.Marshal(request.GetReplacement())
		if err != nil {
			return nil, err
		}
		stored = append(stored, encoded)
	case matches && request.GetReplacement() == nil:
		stored = slices.Delete(stored, index, index+1)
	case matches:
		encoded, err := protojson.Marshal(request.GetReplacement())
		if err != nil {
			return nil, err
		}
		stored[index] = encoded
	default:
		return result, nil
	}
	changed := current.clone()
	changed.Histories[historyKey(scope)] = stored
	if err := commit(changed); err != nil {
		return nil, err
	}
	result.Outcome = protocol.HistoryResult_APPLIED
	return result, nil
}

// lockPath is the file that holds the lock of a name beside the store.
func lockPath(store, name string) string {
	digest := sha256.Sum256([]byte(name))
	return store + ".lock-" + hex.EncodeToString(digest[:8])
}

// held reports whether the lock's file still names its holder.
func (l *lock) held() bool {
	content, err := os.ReadFile(l.path)
	return err == nil && string(content) == l.token
}

// release removes the lock's file when it still names its holder.
func (l *lock) release() {
	if l.outcome == protocol.LockResult_ACQUIRED && l.held() {
		_ = os.Remove(l.path)
	}
	l.outcome = protocol.LockResult_RELEASED
}

func lockResult(request *protocol.LockRequest, outcome protocol.LockResult_Outcome) *protocol.LockResult {
	return &protocol.LockResult{Scope: proto.CloneOf(request.GetScope()), RequestId: request.GetRequestId(), Outcome: outcome}
}

// TryLock makes one attempt to create the lock's file. A file another holder
// created answers BUSY.
func (o *documentOwner) TryLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	if err := provider.ValidateLockRequest(request); err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetScope().GetSessionId())
	if err != nil {
		return nil, err
	}
	if existing := s.locks[request.GetScope().GetLockId()]; existing != nil {
		return lockResult(request, existing.outcome), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	record := &lock{path: lockPath(s.path, request.GetScope().GetName()), token: rand.Text(), outcome: protocol.LockResult_BUSY}
	s.locks[request.GetScope().GetLockId()] = record
	file, err := os.OpenFile(record.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return lockResult(request, record.outcome), nil
	}
	if err != nil {
		return nil, err
	}
	_, writeErr := file.WriteString(record.token)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		_ = os.Remove(record.path)
		return nil, err
	}
	record.outcome = protocol.LockResult_ACQUIRED
	return lockResult(request, record.outcome), nil
}

// CheckLock reads the lock's file rather than a cached receipt.
func (o *documentOwner) CheckLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	if err := provider.ValidateLockRequest(request); err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetScope().GetSessionId())
	if err != nil {
		return nil, err
	}
	record := s.locks[request.GetScope().GetLockId()]
	if record == nil {
		return lockResult(request, protocol.LockResult_NOT_ACQUIRED), nil
	}
	if record.outcome == protocol.LockResult_ACQUIRED && !record.held() {
		record.outcome = protocol.LockResult_LOST
	}
	return lockResult(request, record.outcome), nil
}

// ReleaseLock removes the lock's file. An unused ID is fenced against a
// later TryLock and answers NOT_ACQUIRED.
func (o *documentOwner) ReleaseLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	if err := provider.ValidateLockRequest(request); err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetScope().GetSessionId())
	if err != nil {
		return nil, err
	}
	record := s.locks[request.GetScope().GetLockId()]
	if record == nil {
		s.locks[request.GetScope().GetLockId()] = &lock{outcome: protocol.LockResult_NOT_ACQUIRED}
		return lockResult(request, protocol.LockResult_NOT_ACQUIRED), nil
	}
	if record.outcome == protocol.LockResult_ACQUIRED {
		record.release()
	}
	if record.outcome == protocol.LockResult_RELEASED {
		return lockResult(request, record.outcome), nil
	}
	return lockResult(request, protocol.LockResult_NOT_ACQUIRED), nil
}

var (
	_ provider.Sessions     = (*documentOwner)(nil)
	_ provider.Transactions = (*documentOwner)(nil)
	_ provider.History      = (*documentOwner)(nil)
	_ provider.Locks        = (*documentOwner)(nil)
)
