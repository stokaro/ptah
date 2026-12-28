package providerhost

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"ptah.run/core/ast"
	"ptah.run/core/renderer"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/devclean/replay"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	providerruntime "ptah.run/provider-sdk/runtime"
)

// A dev database a provider serves is cleaned by the provider: the host
// decides that the database is a dev database, the provider lists and removes
// what it holds. The clean check and the reset read one set, so a database
// judged clean is one the reset leaves as it is.

// offers reports whether the provider and the target's engine both declare a
// feature.
func (t *target) offers(feature string) bool {
	return slices.Contains(t.host.description.GetFeatures(), feature) && slices.Contains(t.engine.GetFeatures(), feature)
}

// ResetObjects lists every object a cleanup of the schemas the scope names,
// or of the whole realm when it names none, would remove or stop at.
func (s *session) ResetObjects(ctx context.Context, scope dbreset.Scope) ([]dbreset.Object, error) {
	if err := s.requireCleanup(); err != nil {
		return nil, err
	}
	listed, err := s.target.host.client.ListDevObjects(ctx, &protocol.ListDevObjectsRequest{SessionId: s.remote.GetId(), Schemas: slices.Clone(scope.Schemas)})
	if err != nil {
		return nil, err
	}
	objects := make([]dbreset.Object, 0, len(listed.GetObjects()))
	for _, object := range listed.GetObjects() {
		ref := object.GetObject()
		objects = append(objects, dbreset.Object{Kind: ref.GetKind(), Schema: ref.GetSchema(), Name: ref.GetName(), Refusal: object.GetRefusal()})
	}
	return objects, nil
}

// OffersCleanup reports whether the provider and the session's engine both
// offer the dev database cleanup, without which the session can neither list
// nor remove what its database holds.
func (s *session) OffersCleanup() bool {
	return s.target.offers(provider.DevCleanupFeature)
}

// CleanupObjects lists every object DropAllTables removes, or stops at, in
// the scope DropAllTables cleans. It is the provider's list, so a plan built
// from it names what the cleanup removes.
func (s *session) CleanupObjects(ctx context.Context) ([]dbreset.Object, error) {
	return s.ResetObjects(ctx, dbreset.Scope{Schemas: s.cleanupSchemas()})
}

// DropAllTables empties the session's schema through the provider.
func (s *session) DropAllTables(ctx context.Context) error {
	if s.IsDryRun() {
		return nil
	}
	return s.cleanDev(ctx, s.cleanupSchemas())
}

// cleanupSchemas is the scope DropAllTables cleans and CleanupObjects lists:
// the session's schema, or the whole realm when the session names none. One
// function answers both, so the list and the cleanup cannot read two scopes.
func (s *session) cleanupSchemas() []string {
	if schema := s.info.Schema; schema != "" {
		return []string{schema}
	}
	return nil
}

// CarriesNamespaces reports whether the session's engine carries its
// namespaces (schema.common-namespaces). A read of the session then answers
// each schema selector with the schemas the provider binds it to, none for a
// selector that names no schema, and inspects no other schema, so a rehearsal
// can read the few schemas its statements name without inspecting every
// object of the database.
func (s *session) CarriesNamespaces() bool {
	return s.target.carriesNamespaces()
}

// UserSchemas lists the schemas a read of the session's whole database
// reports, for a provider that carries namespaces, so a claim of a dev
// database whose URL pinned one schema records the others; see
// devclean.Baseline. A provider that does not carry namespaces reports none,
// and its cleanups touch the pinned schema alone.
func (s *session) UserSchemas(ctx context.Context) ([]string, error) {
	if !s.target.carriesNamespaces() {
		return nil, nil
	}
	return s.heldNamespaces(ctx)
}

// heldNamespaces names each schema a read of the whole database reports. A
// read that leaves namespaces uninspected reports none.
func (s *session) heldNamespaces(ctx context.Context) ([]string, error) {
	read, err := s.Reader(nil).ReadSchemaContext(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(read.Schemas))
	for _, schema := range read.Schemas {
		names = append(names, schema.Name)
	}
	return names, nil
}

// DropAllTablesKeeping empties the session's schema, as DropAllTables does,
// and on a provider that carries namespaces removes each schema the run
// created: one a read now holds that the claim did not record (kept.Schemas),
// other than the session's own and the engine's default. The provider empties
// the created schemas with the session's in one cleanup, and each is then
// removed through the provider. Without this a rehearsal that created a
// schema left it, with what it held, on the dev database, and the next claim
// of the database found it.
func (s *session) DropAllTablesKeeping(ctx context.Context, kept dbreset.Kept) error {
	if s.IsDryRun() {
		return nil
	}
	scope := s.cleanupSchemas()
	if len(scope) == 0 || !s.target.carriesNamespaces() {
		return s.cleanDev(ctx, scope)
	}
	held, err := s.heldNamespaces(ctx)
	if err != nil {
		return err
	}
	var created []string
	for _, name := range held {
		if !slices.Contains(kept.Schemas, name) && !slices.Contains(scope, name) && name != s.target.engine.GetDefaultSchema() {
			created = append(created, name)
		}
	}
	if err := s.cleanDev(ctx, slices.Concat(scope, created)); err != nil {
		return err
	}
	return s.dropNamespaces(ctx, created)
}

// dropNamespaces removes each named schema through the provider, which
// renders the removal; the cleanup before it emptied them.
func (s *session) dropNamespaces(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	nodes := make([]ast.Node, 0, len(names))
	for _, name := range names {
		nodes = append(nodes, &namespaceRemoval{name: name})
	}
	rendered, err := s.target.Render(ctx, renderer.Request{Target: s.target.engine.GetId(), Nodes: nodes})
	if err != nil {
		return fmt.Errorf("remove the schemas the run created from the dev database: %w", err)
	}
	if err := s.ExecuteUnits(ctx, rendered.Fragments); err != nil {
		return fmt.Errorf("remove the schemas the run created from the dev database: %w", err)
	}
	return nil
}

// DropDatabaseRealm empties the whole realm the session treats as its
// database through the provider.
func (s *session) DropDatabaseRealm(ctx context.Context) error {
	if s.IsDryRun() {
		return nil
	}
	return s.cleanDev(ctx, nil)
}

func (s *session) requireCleanup() error {
	if s.closed.Load() {
		return fmt.Errorf("provider session is closed")
	}
	if !s.target.offers(provider.DevCleanupFeature) {
		return unsupported("database cleanup")
	}
	return nil
}

func (s *session) cleanDev(ctx context.Context, schemas []string) error {
	if err := s.requireCleanup(); err != nil {
		return err
	}
	result, err := s.target.host.client.CleanDevDatabase(ctx, &protocol.CleanDevRequest{SessionId: s.remote.GetId(), RequestId: rand.Text(), Schemas: schemas})
	if err == nil {
		return nil
	}
	if refused, confirmed := errors.AsType[*provider.DevCleanupError](err); confirmed && result != nil && refused.Outcome == protocol.DevCleanup_REFUSED {
		blocking := make([]string, 0, len(result.GetBlocking()))
		for _, object := range result.GetBlocking() {
			ref := object.GetObject()
			blocking = append(blocking, fmt.Sprintf("%s %q: %s", ref.GetKind(), ref.GetName(), object.GetRefusal()))
		}
		return fmt.Errorf("the provider removed nothing from the dev database, because it cannot remove %s", strings.Join(blocking, "; "))
	}
	return fmt.Errorf("the provider did not confirm the dev database cleanup, so the database is not clean: %w", err)
}

// ReplayGuard returns the provider's replay guard for the session's engine,
// or nil when the engine declares none, which leaves the replay refused.
func (s *session) ReplayGuard(ctx context.Context) replay.Guard {
	if !s.target.offers(provider.ReplayGuardFeature) {
		return nil
	}
	return replayGuard{target: s.target, ctx: ctx}
}

type replayGuard struct {
	target *target
	ctx    context.Context
}

// Validate asks the provider, offline, whether the statement's effects stay
// inside scope. A failed call stops replay without classifying the statement.
//
// A trusted scope ([replay.Scope.TrustedSQL]) reaches the provider only when
// its engine negotiates [provider.ReplayTrustFeature]. Otherwise the statement
// is refused without asking: the provider would judge it without the trust,
// so trust would lift nothing, and the guard's question whether trust would
// lift a refusal must hear no.
func (g replayGuard) Validate(stmt string, scope replay.Scope) error {
	if scope.TrustedSQL && !g.target.negotiated(provider.ReplayTrustFeature) {
		return g.target.untrustedProvider()
	}
	if !utf8.ValidString(stmt) {
		return fmt.Errorf("cannot check replay of a statement with invalid UTF-8")
	}
	ctx, cancel := context.WithTimeout(g.ctx, providerruntime.CallTimeout)
	defer cancel()
	engine := g.target.engine.GetId()
	guarded, err := g.target.host.client.GuardReplay(ctx, &protocol.GuardReplayRequest{Engine: engine, Statements: []string{stmt},
		Scope: &protocol.ReplayScope{Database: scope.Database, Server: scope.Server, Provisioned: scope.Provisioned, Databases: scope.Databases, Session: scope.Session,
			TrustedSql: scope.TrustedSQL}})
	if err != nil {
		return fmt.Errorf("provider %s could not check the statement for replay: %w", engine, err)
	}
	if verdict := guarded.GetVerdicts()[0]; verdict.GetRefused() {
		return replay.Refuse(engine, verdict.GetOperation())
	}
	return nil
}

// RealmIdentity names the dev database the session selected, as the provider
// reports it, so two sessions are one realm when their provider names one
// database for both. The provider owns its addresses and the host reads none
// of them; a database of one name on two servers therefore reads as one
// realm, which refuses a dev database rather than reset the target.
func (s *session) RealmIdentity(context.Context) (string, error) {
	database := s.remote.GetDatabase()
	if database == "" {
		return "", fmt.Errorf("the provider names no database for the session")
	}
	return s.target.host.description.GetProviderId() + "|" + s.target.engine.GetId() + "|" + database, nil
}
