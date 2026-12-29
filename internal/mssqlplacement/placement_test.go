package mssqlplacement_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlplacement"
)

func TestParse_HappyPath(t *testing.T) {
	tests := []struct {
		name, text string
		want       mssqlplacement.Placement
		spelling   string
	}{
		{name: "filegroup", text: "fg_hot", want: mssqlplacement.Placement{DataSpace: "fg_hot"}, spelling: "fg_hot"},
		{name: "scheme", text: "ps_orders(id)", want: mssqlplacement.Placement{DataSpace: "ps_orders", Column: "id"}, spelling: "ps_orders(id)"},
		{name: "spaces", text: " ps_orders ( id ) ", want: mssqlplacement.Placement{DataSpace: "ps_orders", Column: "id"}, spelling: "ps_orders(id)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := mssqlplacement.Parse(test.text)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(got.Spelling(), qt.Equals, test.spelling)
		})
	}
}

func TestParse_FailurePath(t *testing.T) {
	tests := []struct{ name, text, want string }{
		{name: "empty", text: " ", want: `.*a SQL Server placement needs a data space`},
		{name: "unclosed", text: "ps(id", want: `.*opens a partition column it does not close`},
		{name: "no column", text: "ps()", want: `.*names no partition column`},
		{name: "bracket", text: "[fg]", want: `.*has a character a placement cannot spell`},
		{name: "no scheme", text: "(id)", want: `.*a SQL Server placement needs a data space`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := mssqlplacement.Parse(test.text)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.Equals, mssqlplacement.Placement{})
		})
	}
}

func TestPlacementSame(t *testing.T) {
	c := qt.New(t)
	c.Assert(mssqlplacement.Placement{DataSpace: "FG_Hot"}.Same(mssqlplacement.Placement{DataSpace: "fg_hot"}), qt.IsTrue)
	c.Assert(mssqlplacement.Placement{DataSpace: "ps", Column: "a"}.Same(mssqlplacement.Placement{DataSpace: "ps", Column: "b"}), qt.IsFalse)
}

func TestOf_HappyPath(t *testing.T) {
	c := qt.New(t)
	declared, err := mssqlplacement.Declared(mssqlplacement.Placement{DataSpace: "ps", Column: "id"})
	c.Assert(err, qt.IsNil)

	got, found, err := mssqlplacement.Of(declared)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(got, qt.Equals, mssqlplacement.Placement{DataSpace: "ps", Column: "id"})

	got, found, err = mssqlplacement.Of(schemaext.Facets{})
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsFalse)
	c.Assert(got, qt.Equals, mssqlplacement.Placement{DataSpace: mssqlplacement.Primary})
}

// TestWithObserved_PrimaryAddsNothing pins that a read leaves an object on
// PRIMARY without a value, so it compares clean against a declaration that
// states none.
func TestWithObserved_PrimaryAddsNothing(t *testing.T) {
	c := qt.New(t)
	facets, err := mssqlplacement.WithObserved(schemaext.Facets{}, mssqlplacement.Placement{DataSpace: "primary"})
	c.Assert(err, qt.IsNil)
	c.Assert(facets.Len(), qt.Equals, 0)

	facets, err = mssqlplacement.WithObserved(schemaext.Facets{}, mssqlplacement.Placement{DataSpace: "fg_hot"})
	c.Assert(err, qt.IsNil)
	c.Assert(facets.Kinds(), qt.DeepEquals, []schemaext.Kind{mssqlplacement.Kind})
}

func TestValidateFacets_FailurePath(t *testing.T) {
	c := qt.New(t)
	facets, err := schemaext.NewFacets(&mssqlplacement.Desired{})
	c.Assert(err, qt.IsNil)

	err = mssqlplacement.ValidateFacets(facets)

	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
}

func TestObservedPlacement(t *testing.T) {
	c := qt.New(t)
	value := mssqlplacement.Placement{DataSpace: "FG (2023)", Column: "Owner's id"}
	facets, err := mssqlplacement.WithObserved(schemaext.Facets{}, value)
	c.Assert(err, qt.IsNil)
	got, ok, err := mssqlplacement.Of(facets)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(got, qt.Equals, value)
}

func TestGoPlacementEncoding(t *testing.T) {
	c := qt.New(t)
	facets, err := mssqlplacement.Declared(mssqlplacement.Placement{DataSpace: "FG (2023)"})
	c.Assert(err, qt.IsNil)
	_, err = mssqlplacement.Annotations().Encoder.EncodeAnnotations(t.Context(), annotation.EncodeRequest{Slots: []annotation.SlotFacets{{
		Slot: annotation.Slot{Directive: "ptah:schema:table"}, Facets: facets,
	}}})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}
