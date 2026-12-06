// Package main serves the lock-capable fixture whose lock keeps an object of
// its own in the database it locks, as the YDB provider's lock keeps a
// coordination node. The first acquisition on a database creates the table
// service_lock there, and a read reserves that table for the lock rather than
// reporting it, so a host sees the reservation appear between a plan and the
// apply that takes the lock.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"

	"example.com/ptah-fixture-provider/backend"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// The lock's table, recognized by its name and its whole layout. A table of
// that name with any other layout is the user's, and a read reports it.
const (
	lockTable  = "service_lock"
	lockColumn = "ptah_fixture_lock_v1"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil { // #nosec G703 -- the host selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	owner := &lockStorageProvider{databases: make(map[string]string)}
	description := backend.Description()
	description.SemanticIdentity = "fixture-lock-storage-1"
	description.Features = append(description.Features, provider.TransactionsFeature, provider.HistoryFeature, provider.LocksFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.TransactionsFeature, provider.HistoryFeature, provider.LocksFeature)
	if err := runtime.Serve(runtime.Server{
		Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner, Transactions: owner, History: owner, Locks: owner, SQLAnalyzer: owner,
		ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner,
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type lockStorageProvider struct {
	backend.TransactionalProvider

	mu sync.Mutex
	// databases is the database file each open session reads.
	databases map[string]string
}

// Open records the database file the session reads, which the lock writes its
// table to.
func (p *lockStorageProvider) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	session, err := p.TransactionalProvider.Open(ctx, request)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.databases[session.GetId()] = session.GetDatabase()
	return session, nil
}

// TryLock creates the lock's table once the lock is held, as a lock service
// that keeps its state in the database creates it on first use.
func (p *lockStorageProvider) TryLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	result, err := p.TransactionalProvider.TryLock(ctx, request)
	if err != nil || result.GetOutcome() != protocol.LockResult_ACQUIRED {
		return result, err
	}
	p.mu.Lock()
	path := p.databases[request.GetScope().GetSessionId()]
	p.mu.Unlock()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS "`+lockTable+`" ("`+lockColumn+`" INTEGER NOT NULL PRIMARY KEY)`); err != nil {
		return nil, fmt.Errorf("create the lock table: %w", err)
	}
	return result, nil
}

// Inspect reserves the lock's table for the lock.
func (p *lockStorageProvider) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	snapshot, err := p.TransactionalProvider.Inspect(ctx, request)
	if err != nil {
		return nil, err
	}
	snapshot.Tables = slices.DeleteFunc(snapshot.Tables, func(table *protocol.Table) bool {
		if table.GetNormalizedIdentity().GetName() != lockTable || len(table.GetColumns()) != 1 {
			return false
		}
		column := table.GetColumns()[0]
		if column.GetName() != lockColumn || column.GetType() != "INTEGER" || column.GetNullable() || !column.GetPrimaryKey() || column.DefaultExpression != nil {
			return false
		}
		snapshot.ReservedObjects = append(snapshot.ReservedObjects, &protocol.ReservedObject{Object: proto.CloneOf(table.GetIdentity()), NormalizedObject: proto.CloneOf(table.GetNormalizedIdentity()),
			Purpose: protocol.ReservedObject_LOCK, ConflictKinds: []string{"table"}})
		return true
	})
	return snapshot, nil
}
