package schemascope_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/internal/schemascope"
)

// TestTarget_PairingAsksAboutFeatureObjectNames pairs a declaration of the
// table [b].[t] with an extended property spelled on [b].[T] against a
// database holding [b].[t]. The pairing asks the connection about the names
// the property carries too, so its identifier rules say whether [T] is the
// table [t]: one name under a case-insensitive collation, two under a
// case-sensitive one. A name nobody asked about keeps its spelling, and a
// scope matching the property's table under rules that never heard of [T]
// leaves the property out (stokaro/ptah#7071).
func TestTarget_PairingAsksAboutFeatureObjectNames(t *testing.T) {
	desired := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "b"}},
		Tables:  []schemamodel.Table{{StructName: "t", Schema: "b", Name: "t"}},
		FeatureObjects: must.Must(schemaext.NewObjects(mssqlproperty.DeclaredObject(mssqlproperty.DesiredProperty{
			Property: mssqlproperty.Property{Schema: "b", Table: "T", Name: "flag", Value: "on"},
		}))),
	}
	current := &catalog.Database{Schemas: []catalog.Schema{{Name: "b"}}, Tables: []catalog.Table{{Schema: "b", Name: "t"}}}
	tests := []struct {
		name      string
		collation collation
		wantSame  bool
	}{
		{name: "case-insensitive", collation: collation{insensitive: true}, wantSame: true},
		{name: "case-sensitive", collation: collation{}, wantSame: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			pairing, err := schemascope.Target{Info: sqlServer, Names: test.collation}.Pairing(c.Context(), []string{"b"}, desired, current)

			c.Assert(err, qt.IsNil)
			rules := pairing.Identifiers()
			c.Assert(rules.TableIdentityKey("T") == rules.TableIdentityKey("t"), qt.Equals, test.wantSame)
		})
	}
}
