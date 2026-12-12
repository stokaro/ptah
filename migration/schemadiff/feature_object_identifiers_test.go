package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/synonym"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDatabase_ResolvesFeatureObjectNames asks the catalog about
// the names a synonym carries on both sides, its schema, its name and the
// parts of its target, so the synonym owner keys them under the collation the
// server answers with: a declared SYN pairs with a held syn under a
// case-insensitive collation and not under a case-sensitive one
// (stokaro/ptah#6633). Without them a name only a synonym carries keeps its
// spelling, and the plan drops the held synonym and creates the declared one.
// The declared schema and name come first from the list the shared namespace
// check reads too (identifiervalidation.ObjectNames), and again from the
// synonym owner.
func TestCompareWithDatabase_ResolvesFeatureObjectNames(t *testing.T) {
	c := qt.New(t)
	conn := &nameCaptureConnection{}
	desired := must.Must(schemaext.NewObjects(synonym.DeclaredObject(synonym.DesiredSynonym{
		Synonym: synonym.Synonym{Schema: "App", Name: "SYN", Target: "Sales.Orders"}})))
	current := must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{
		Synonym: synonym.Synonym{Schema: "app", Name: "syn", Target: "[sales].[orders]"}})))

	diff, err := schemadiff.CompareWithDatabase(c.Context(), conn,
		&schemamodel.Database{FeatureObjects: desired}, &catalog.Database{FeatureObjects: current}, nil, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, errNamesCaptured)
	c.Assert(diff, qt.IsNil)
	c.Assert(conn.names, qt.DeepEquals, []string{"dbo", "App", "SYN", "App", "SYN", "Sales", "Orders", "app", "syn", "sales", "orders"})
}
