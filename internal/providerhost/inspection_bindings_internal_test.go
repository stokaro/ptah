package providerhost

// White-box testing required: the SDK server in a provider's process refuses
// most malformed scope bindings before the host sees them, and a provider does
// not have to be written with that SDK. The check is handed each one directly.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// boundScope is the binding of one selected schema of the session's database.
func boundScope() []*protocol.InspectionScopeBinding {
	return []*protocol.InspectionScopeBinding{{Selector: "app", Namespaces: []*protocol.ModelNamespace{{
		Database: &protocol.NamespaceComponent{Source: "db", Normalized: "db"},
		Catalog:  &protocol.NamespaceComponent{},
		Schema:   &protocol.NamespaceComponent{Source: "app", Normalized: "app"},
	}}}}
}

func TestInspectionBindingsStayInTheSessionDatabase_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(reservedReader().validateInspectionBindings(boundScope()), qt.IsNil)
	c.Assert(reservedReader().validateInspectionBindings(nil), qt.IsNil)
}

func TestInspectionBindingsStayInTheSessionDatabase_FailurePath(t *testing.T) {
	const outside = ".*observed namespace coverage outside the exact session database"
	for _, test := range []struct {
		name    string
		change  func(*protocol.ModelNamespace)
		wantErr string
	}{
		{"another database", func(scope *protocol.ModelNamespace) {
			scope.Database = &protocol.NamespaceComponent{Source: "foreign", Normalized: "foreign"}
		}, outside},
		{"no database", func(scope *protocol.ModelNamespace) { scope.Database = nil }, outside},
		{"another normalized database", func(scope *protocol.ModelNamespace) { scope.Database.Normalized = "foreign" }, outside},
		{"a schema normalized another way", func(scope *protocol.ModelNamespace) { scope.Schema.Normalized = "APP" },
			".*common namespace schema normalization"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			bindings := boundScope()
			test.change(bindings[0].Namespaces[0])
			err := reservedReader().validateInspectionBindings(bindings)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
