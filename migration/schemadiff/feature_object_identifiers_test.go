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

// TestCompareWithDatabase_ResolvesDefaultConstraintNames asks the catalog
// about the name of each DEFAULT constraint on both sides. A DEFAULT holds its
// name in the object namespace of its schema on SQL Server, and the planner
// compares it with the name of a synonym the plan creates or drops under the
// collation the server answers with; a name it never asked about has no
// class, and DF_X beside a synonym df_x is neither one name nor two.
func TestCompareWithDatabase_ResolvesDefaultConstraintNames(t *testing.T) {
	c := qt.New(t)
	conn := &nameCaptureConnection{}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "n", Type: "int", Default: "0", DefaultSet: true, DefaultConstraintName: "DF_X"}},
	}
	current := &catalog.Database{Tables: []catalog.Table{{Name: "u", Columns: []catalog.Column{
		{Name: "m", DataType: "int", IsNullable: "YES", ColumnDefault: new("0"), DefaultConstraintName: "df_y"},
	}}}}

	diff, err := schemadiff.CompareWithDatabase(c.Context(), conn, desired, current, nil, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, errNamesCaptured)
	c.Assert(diff, qt.IsNil)
	c.Assert(conn.names, qt.Contains, "DF_X")
	c.Assert(conn.names, qt.Contains, "df_y")
}
