package providerhost

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/migrationsplit"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

var (
	_ migrationsplit.Splitter          = (*session)(nil)
	_ migrationsplit.NativeExecutor    = (*session)(nil)
	_ migrationsplit.NativeExecutor    = (*transaction)(nil)
	_ migrationsplit.NativeExecutor    = (*unitTransaction)(nil)
	_ migrationsplit.NativeExecutor    = dryTransaction{}
	_ catalog.SchemaTransaction        = (*unitTransaction)(nil)
	_ dbschema.HistoryStoreProvider    = (*unitTransaction)(nil)
	_ dbschema.RepeatableStoreProvider = (*unitTransaction)(nil)
)

// splitsMigrations reports whether the engine splits migration bodies. The
// negotiated description keeps units.migration-split only when the host lists
// it too, and an engine that declares it declares its own transactions and
// history, which the migrator runs units and checkpoints with.
func (t *target) splitsMigrations() bool { return t.negotiated(provider.MigrationSplitFeature) }

// SplitsMigrations reports whether the session's provider splits migration
// bodies into the units its engine runs.
func (s *session) SplitsMigrations() bool { return s.target.splitsMigrations() }

// SplitMigration asks the provider for the units of body and the verdicts on
// assertions. The answer reads the body alone, so the host keeps it for the
// provider's lifetime and asks once per body and once per assertion. A body of
// a native format is refused before the provider is asked unless the engine
// declares the format.
func (s *session) SplitMigration(ctx context.Context, body migrationsplit.Body, assertions []string) (migrationsplit.Split, error) {
	if err := ctx.Err(); err != nil {
		return migrationsplit.Split{}, err
	}
	if !s.target.splitsMigrations() {
		return migrationsplit.Split{}, unsupported("migration splits for the selected engine")
	}
	if body.Format != "" && !slices.Contains(s.target.migrationFormats(), body.Format) {
		return migrationsplit.Split{}, fmt.Errorf("engine %s declares no migration format %q", s.target.engine.GetId(), body.Format)
	}
	engine := s.target.engine.GetId()
	splits := &s.target.host.splits
	if result, found := splits.lookup(engine, body, assertions); found {
		return result, nil
	}
	if body.Text == "" {
		// The contract carries no request without a body, and an empty body
		// has no unit; only its assertions would need an answer.
		return migrationsplit.Split{}, fmt.Errorf("a migration with an empty body cannot have its check assertions judged by the provider")
	}
	reply, err := s.target.host.client.SplitMigration(ctx, &protocol.SplitMigrationRequest{
		Engine: engine, Body: body.Text, Format: body.Format, Assertions: slices.Clone(assertions),
	})
	if err != nil {
		return migrationsplit.Split{}, err
	}
	result := migrationSplit(reply)
	splits.store(engine, body, assertions, result)
	return result, nil
}

// migrationSplit translates a reply the client validated against its request.
func migrationSplit(reply *protocol.MigrationSplit) migrationsplit.Split {
	var result migrationsplit.Split
	for _, unit := range reply.GetUnits() {
		placement := migrationsplit.Outside
		if unit.GetPlacement() == protocol.MigrationUnit_WITH_CHECKPOINT {
			placement = migrationsplit.WithCheckpoint
		}
		converted := migrationsplit.Unit{SQL: unit.GetSql(), Source: unit.GetSource(), Placement: placement}
		if native := unit.GetNative(); native != nil {
			converted.Native = migrationsplit.NewNative(native)
		}
		result.Units = append(result.Units, converted)
	}
	if refusal := reply.GetRefusal(); refusal != nil {
		result.Refusal = &migrationsplit.Refusal{Start: int(refusal.GetStart()), End: int(refusal.GetEnd()), Reason: refusal.GetReason()}
	}
	for _, verdict := range reply.GetAssertions() {
		result.Verdicts = append(result.Verdicts, migrationsplit.Verdict{ReadOnly: verdict.GetReadOnly(), Reason: verdict.GetReason()})
	}
	return result
}

// migrationSplits keeps the answers of one provider: the split of each body
// and the verdict on each assertion, by engine.
type migrationSplits struct {
	mu       sync.Mutex
	bodies   map[bodyKey]bodySplit
	verdicts map[splitKey]migrationsplit.Verdict
}

type splitKey struct{ engine, text string }

// bodyKey names one body of one engine: the same text in another format is
// another body.
type bodyKey struct{ engine, format, text string }

type bodySplit struct {
	units   []migrationsplit.Unit
	refusal *migrationsplit.Refusal
}

func (m *migrationSplits) lookup(engine string, body migrationsplit.Body, assertions []string) (migrationsplit.Split, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	split, found := m.bodies[bodyKey{engine, body.Format, body.Text}]
	if !found && body.Text != "" {
		return migrationsplit.Split{}, false
	}
	result := migrationsplit.Split{Units: slices.Clone(split.units), Refusal: cloneRefusal(split.refusal)}
	for _, assertion := range assertions {
		verdict, found := m.verdicts[splitKey{engine, assertion}]
		if !found {
			return migrationsplit.Split{}, false
		}
		result.Verdicts = append(result.Verdicts, verdict)
	}
	return result, true
}

func (m *migrationSplits) store(engine string, body migrationsplit.Body, assertions []string, result migrationsplit.Split) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bodies == nil {
		m.bodies = make(map[bodyKey]bodySplit)
		m.verdicts = make(map[splitKey]migrationsplit.Verdict)
	}
	m.bodies[bodyKey{engine, body.Format, body.Text}] = bodySplit{units: slices.Clone(result.Units), refusal: cloneRefusal(result.Refusal)}
	for i, assertion := range assertions {
		m.verdicts[splitKey{engine, assertion}] = result.Verdicts[i]
	}
}

func cloneRefusal(refusal *migrationsplit.Refusal) *migrationsplit.Refusal {
	if refusal == nil {
		return nil
	}
	copied := *refusal
	return &copied
}

// BeginUnitTransaction opens the serializable provider transaction one
// WithCheckpoint unit and its checkpoint run in. Unlike BeginTransaction it
// does not require transactional DDL: a split places a unit there only when
// the unit changes data alone.
func (s *session) BeginUnitTransaction(ctx context.Context) (catalog.SchemaTransaction, error) {
	if !s.target.splitsMigrations() {
		return nil, unsupported("unit transactions for the selected engine")
	}
	tx, err := s.beginProviderTransaction(ctx, protocol.TransactionIsolation_SERIALIZABLE)
	if err != nil {
		return nil, err
	}
	return &unitTransaction{tx: tx}, nil
}

// unitTransaction runs one unit and the history write that records it. A
// second execution is refused, so the transaction cannot carry more than the
// unit its checkpoint names.
type unitTransaction struct {
	mu       sync.Mutex
	tx       *transaction
	executed bool
}

func (*unitTransaction) IsDryRun() bool { return false }

func (u *unitTransaction) ExecuteSQL(ctx context.Context, sql string, args ...any) error {
	if err := u.claim(); err != nil {
		return err
	}
	return u.tx.ExecuteSQL(ctx, sql, args...)
}

// ExecuteNative runs the unit of a native format in the transaction.
func (u *unitTransaction) ExecuteNative(ctx context.Context, unit migrationsplit.Native) error {
	if err := u.claim(); err != nil {
		return err
	}
	return u.tx.ExecuteNative(ctx, unit)
}

// claim takes the transaction's one execution.
func (u *unitTransaction) claim() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.executed {
		return fmt.Errorf("a unit transaction runs one unit")
	}
	u.executed = true
	return nil
}

func (u *unitTransaction) HistoryStore() (dbschema.HistoryStore, error) { return u.tx.HistoryStore() }
func (u *unitTransaction) RepeatableStore() (dbschema.RepeatableStore, error) {
	return u.tx.RepeatableStore()
}
func (u *unitTransaction) Commit() error   { return u.tx.Commit() }
func (u *unitTransaction) Rollback() error { return u.tx.Rollback() }

// abortedError marks a failure the provider reported as an abort, so the
// migrator may run the unit again. Only units.migration-split carries the
// flags, and the client returns no reply that misuses them.
func abortedError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", migrationsplit.ErrTransactionAborted, err)
}
