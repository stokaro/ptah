package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// collection is one stored collection. UUID names the instance the store
// created; dropping and creating a collection of the same name makes another.
type collection struct {
	Schema   string `json:"schema"`
	Name     string `json:"name"`
	Capacity string `json:"capacity"`
	UUID     string `json:"uuid"`
}

// state is the whole database: its collections by schema and name, and the
// revision histories the host keeps in it, each revision in the Protobuf JSON
// mapping.
type state struct {
	Collections map[string]*collection       `json:"collections"`
	Histories   map[string][]json.RawMessage `json:"histories,omitempty"`
}

func collectionKey(schema, name string) string { return schema + "\x00" + name }

func (s *state) clone() *state {
	cloned := &state{Collections: make(map[string]*collection, len(s.Collections)), Histories: make(map[string][]json.RawMessage, len(s.Histories))}
	for key, stored := range s.Collections {
		copied := *stored
		cloned.Collections[key] = &copied
	}
	for key, revisions := range s.Histories {
		cloned.Histories[key] = slices.Clone(revisions)
	}
	return cloned
}

// session is an open database: the file's path, the transaction it runs, and
// the outcome of every transaction ID it reserved.
type session struct {
	path         string
	closed       bool
	active       string
	staged       *state
	transactions map[string]protocol.TransactionResult_Outcome
}

// documentOwner serves every service of the engine. One mutex orders the
// process's reads and writes of every database file.
type documentOwner struct {
	mu       sync.Mutex
	sessions map[string]*session
}

func newDocumentOwner() *documentOwner {
	return &documentOwner{sessions: make(map[string]*session)}
}

// databasePath is the absolute path an address of the engine names:
// document:///absolute/path.json.
func databasePath(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != engineID || u.Host != "" {
		return "", errors.New("the document engine opens document:///<absolute path>")
	}
	path := filepath.FromSlash(u.Path)
	if runtime.GOOS == "windows" && len(path) > 3 && path[0] == '\\' && path[2] == ':' {
		path = path[1:]
	}
	if !filepath.IsAbs(path) {
		return "", errors.New("the document engine opens document:///<absolute path>")
	}
	return path, nil
}

// read reads the database at path. A file that does not exist is an empty
// database.
func read(path string) (*state, error) {
	content, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return &state{Collections: map[string]*collection{}, Histories: map[string][]json.RawMessage{}}, nil
	}
	if err != nil {
		return nil, errors.New("the document database cannot be read")
	}
	stored := &state{}
	if err := json.Unmarshal(content, stored); err != nil {
		return nil, errors.New("the document database is not a store of this engine")
	}
	if stored.Collections == nil {
		stored.Collections = map[string]*collection{}
	}
	if stored.Histories == nil {
		stored.Histories = map[string][]json.RawMessage{}
	}
	return stored, nil
}

// write replaces the database at path with stored.
func write(path string, stored *state) error {
	content, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, content, 0o600); err != nil {
		return errors.New("the document database cannot be written")
	}
	if err := os.Rename(temporary, path); err != nil {
		return errors.New("the document database cannot be written")
	}
	return nil
}

func (o *documentOwner) Open(_ context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	if request.GetEngine() != engineID {
		return nil, errors.New("the provider serves the document engine only")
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
	o.sessions[id] = &session{path: path, transactions: make(map[string]protocol.TransactionResult_Outcome)}
	return &protocol.Session{Id: id, Engine: engineID, Database: path, ServerVersion: "document-1", Identifiers: identifierRules()}, nil
}

func (o *documentOwner) Close(_ context.Context, request *protocol.CloseRequest) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	found := o.sessions[request.GetSessionId()]
	if found == nil {
		return nil
	}
	found.closed, found.active, found.staged = true, "", nil
	delete(o.sessions, request.GetSessionId())
	return nil
}

// lookup returns an open session. The caller holds o.mu.
func (o *documentOwner) lookup(id string) (*session, error) {
	found := o.sessions[id]
	if found == nil || found.closed {
		return nil, status.Error(codes.FailedPrecondition, "unknown or closed document session")
	}
	return found, nil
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
		return nil, status.Error(codes.FailedPrecondition, "the transaction ID was used")
	}
	s.transactions[id] = protocol.TransactionResult_NOT_STARTED
	if s.active != "" {
		return nil, status.Error(codes.FailedPrecondition, "the session runs another transaction")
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
	if request.GetAction() == protocol.FinishTransactionRequest_COMMIT {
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
	current, commit, err := s.view("")
	if err != nil {
		return nil, err
	}
	if _, exists := current.Histories[historyKey(request.GetScope())]; !exists {
		current.Histories[historyKey(request.GetScope())] = []json.RawMessage{}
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
		return nil, errors.New("the document engine keeps native history only")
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

var (
	_ provider.Sessions     = (*documentOwner)(nil)
	_ provider.Transactions = (*documentOwner)(nil)
	_ provider.History      = (*documentOwner)(nil)
)
