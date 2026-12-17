package providerhost

// White-box testing required: the checks a native migration unit and a
// requested format pass sit below the session and refuse before any request
// reaches a provider; the provider's own answers are covered by the
// providercli process tests.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migrationsplit"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// TestHostListsTheMigrationFormatFeature lists units.migration-format,
// without which the SDK negotiates every engine's migration formats away.
func TestHostListsTheMigrationFormatFeature(t *testing.T) {
	c := qt.New(t)
	c.Assert(hostFeatures, qt.Contains, provider.MigrationFormatFeature)
}

// TestHostListsTheRenderFileUnitsFeature lists render.file-units, without
// which the SDK negotiates the FILE form away and a provider whose units
// bind its planned database's objects cannot write a migration file.
func TestHostListsTheRenderFileUnitsFeature(t *testing.T) {
	c := qt.New(t)
	c.Assert(hostFeatures, qt.Contains, provider.RenderFileUnitsFeature)
}

// The formats a session offers are the engine's, in its order.
func TestSessionMigrationFormatsAreTheEngines(t *testing.T) {
	c := qt.New(t)
	engine := &protocol.Engine{Id: "docfix", MigrationFormats: []*protocol.MigrationFormat{
		{Extension: "docfix.json"}, {Extension: "docfix.bson"},
	}}
	s := &session{target: &target{engine: engine}}

	c.Assert(s.MigrationFormats(), qt.DeepEquals, []string{"docfix.json", "docfix.bson"})
}

// A format the engine does not declare is refused before the provider is
// asked to write or split anything in it.
func TestMigrationFormat_FailurePath(t *testing.T) {
	s := &session{target: &target{engine: &protocol.Engine{Id: "docfix", MigrationFormats: []*protocol.MigrationFormat{{Extension: "docfix.json"}}}}}

	t.Run("encode", func(t *testing.T) {
		c := qt.New(t)
		body, err := s.EncodeMigration(context.Background(), "docfix.bson", migrationsplit.Up, "init", nil)
		c.Assert(err, qt.ErrorMatches, `engine docfix declares no migration format "docfix.bson"`)
		c.Assert(body, qt.Equals, "")
	})
	t.Run("split", func(t *testing.T) {
		c := qt.New(t)
		s := &session{target: &target{
			host:   &Host{description: &protocol.Description{Features: []string{provider.MigrationSplitFeature}}},
			engine: &protocol.Engine{Id: "docfix", Features: []string{provider.MigrationSplitFeature}},
		}}
		split, err := s.SplitMigration(context.Background(), migrationsplit.Body{Text: "[]", Format: "docfix.json"}, nil)
		c.Assert(err, qt.ErrorMatches, `engine docfix declares no migration format "docfix.json"`)
		c.Assert(split.Units, qt.IsNil)
	})
}

// A native unit is a provider value this host's split returned, bound to the
// session's database context; anything else is refused before it is sent.
func TestNativeUnit_FailurePath(t *testing.T) {
	s := &session{remote: &protocol.Session{Context: &protocol.DatabaseContext{Database: "app"}}}
	for _, row := range []struct {
		name string
		unit migrationsplit.Native
		want string
	}{
		{name: "no value", want: "invalid provider protocol exchange: a native migration unit holds no provider value"},
		{name: "a value of another origin", unit: migrationsplit.NewNative("db.users.insert({})"),
			want: "invalid provider protocol exchange: a native migration unit holds no provider value"},
		{name: "another database", unit: migrationsplit.NewNative(&protocol.Envelope{Context: &protocol.DatabaseContext{Database: "other"}}),
			want: "invalid provider protocol exchange: native migration unit database context differs from the session"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := s.nativeUnit(row.unit)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, row.want)
			c.Assert(got, qt.IsNil)
		})
	}
}

// A dry-run session validates a native unit and sends no Execute: the
// session's host has no client, so a unit sent to the provider fails the test.
// A unit that does not validate is refused in a dry run too.
func TestDryRunSessionSendsNoNativeUnit(t *testing.T) {
	s := &session{
		target: &target{engine: &protocol.Engine{Id: "docfix"}, host: &Host{description: &protocol.Description{}}},
		remote: &protocol.Session{},
	}
	s.dry.Store(true)
	unit := migrationsplit.NewNative(&protocol.Envelope{ProviderId: "example.com/docfix", Kind: "collection-change", SchemaVersion: 1, Encoding: "json"})

	t.Run("on the session", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(s.ExecuteNative(context.Background(), unit), qt.IsNil)
	})
	t.Run("in the dry-run transaction", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(dryTransaction{session: s}.ExecuteNative(context.Background(), unit), qt.IsNil)
	})
	t.Run("a unit that does not validate", func(t *testing.T) {
		c := qt.New(t)
		err := s.ExecuteNative(context.Background(), migrationsplit.NewNative(&protocol.Envelope{Kind: "collection-change"}))
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	})
}

// A unit transaction carries the one unit its checkpoint names, native or
// not, and refuses a second before reaching its provider.
func TestUnitTransactionRunsOneNativeUnit(t *testing.T) {
	c := qt.New(t)
	unit := &unitTransaction{executed: true}

	err := unit.ExecuteNative(context.Background(), migrationsplit.NewNative(&protocol.Envelope{}))

	c.Assert(err, qt.ErrorMatches, "a unit transaction runs one unit")
}
