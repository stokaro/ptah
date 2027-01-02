package facetindex_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/facetindex"
)

type size struct{ Rows int }

const sizeKind schemaext.Kind = "example.org/size"

func (*size) Kind() schemaext.Kind     { return sizeKind }
func (v *size) Clone() schemaext.Value { return new(*v) }
func (v *size) Equal(other schemaext.Value) bool {
	w, ok := other.(*size)
	return ok && *v == *w
}

func table(name string) objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("public", name)
}

func sized(rows int) schemaext.Facets { return must.Must(schemaext.NewFacets(&size{Rows: rows})) }

func rows(c *qt.C, values schemaext.Facets) int {
	c.Helper()
	value, _, err := schemaext.FacetAs[*size](values, sizeKind)
	c.Assert(err, qt.IsNil)
	if value == nil {
		return 0
	}
	return value.Rows
}

func request() schemaext.FacetComparisonRequest {
	return schemaext.FacetComparisonRequest{
		Desired: schemaext.FacetState{Records: []schemaext.FacetRecord{
			{Subject: table("a"), Values: sized(1)}, {Subject: table("b"), Values: sized(2)},
			{Subject: table("elsewhere"), Values: must.Must(must.Must(sized(9).WithTargetScope(sizeKind, "mysql")).ForTarget(must.Must(schemaext.NewTargetSelection("postgres"))))},
		}},
		Current: schemaext.FacetState{Records: []schemaext.FacetRecord{{Subject: table("b"), Values: sized(3)}}},
		Owners:  []schemaext.ParentState{{Subject: table("a"), Desired: true}, {Subject: table("b"), Desired: true, Current: true}},
	}
}

func TestComparison_FindsEachSide(t *testing.T) {
	c := qt.New(t)
	indexed := facetindex.New(request())

	c.Assert(rows(c, indexed.DesiredValues(table("a"))), qt.Equals, 1)
	c.Assert(rows(c, indexed.DesiredValues(table("b"))), qt.Equals, 2)
	c.Assert(rows(c, indexed.CurrentValues(table("b"))), qt.Equals, 3)
	c.Assert(indexed.CurrentValues(table("a")).IsZero(), qt.IsTrue)
	c.Assert(indexed.DesiredValues(table("missing")).IsZero(), qt.IsTrue)
	owner, found := indexed.Owner(table("b"))
	c.Assert(found, qt.IsTrue)
	c.Assert(owner.Current, qt.IsTrue)
	_, found = indexed.Owner(table("missing"))
	c.Assert(found, qt.IsFalse)
	_, found = indexed.CurrentRecord(table("a"))
	c.Assert(found, qt.IsFalse)
}

// The index answers what the request answers by reading its records.
func TestComparison_IncludesAsTheRequestDoes(t *testing.T) {
	compared := request()
	indexed := facetindex.New(compared)
	for _, name := range []string{"a", "b", "elsewhere", "missing"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(indexed.Includes(sizeKind, table(name)), qt.Equals, compared.Includes(sizeKind, table(name)))
			c.Assert(indexed.Includes("example.org/other", table(name)), qt.Equals, compared.Includes("example.org/other", table(name)))
		})
	}
}

func TestComparison_Edit_HappyPath(t *testing.T) {
	c := qt.New(t)
	compared := request()
	indexed := facetindex.New(compared)
	result := schemaext.FacetComparisonResult{Desired: schemaext.FacetState{Records: append([]schemaext.FacetRecord(nil), compared.Desired.Records...)}}
	double := func(values schemaext.Facets) (schemaext.Facets, error) {
		return values.Replace(&size{Rows: 2 * rows(c, values)})
	}

	c.Assert(indexed.Edit(&result, table("b"), double), qt.IsNil)
	c.Assert(indexed.Adopt(&result, table("new"), &size{Rows: 5}), qt.IsNil)
	c.Assert(indexed.Adopt(&result, table("newer"), &size{Rows: 6}), qt.IsNil)
	c.Assert(indexed.Edit(&result, table("new"), double), qt.IsNil)

	replied := facetindex.New(schemaext.FacetComparisonRequest{Desired: result.Desired})
	c.Assert(result.Desired.Records, qt.HasLen, 5)
	c.Assert(rows(c, replied.DesiredValues(table("a"))), qt.Equals, 1)
	c.Assert(rows(c, replied.DesiredValues(table("b"))), qt.Equals, 4)
	c.Assert(rows(c, replied.DesiredValues(table("new"))), qt.Equals, 10)
	c.Assert(rows(c, replied.DesiredValues(table("newer"))), qt.Equals, 6)
	c.Assert(rows(c, indexed.DesiredValues(table("b"))), qt.Equals, 2, qt.Commentf("the request changed"))
}

func TestComparison_Adopt_FailurePath(t *testing.T) {
	c := qt.New(t)
	compared := request()
	result := schemaext.FacetComparisonResult{Desired: schemaext.FacetState{Records: append([]schemaext.FacetRecord(nil), compared.Desired.Records...)}}

	err := facetindex.New(compared).Adopt(&result, table("a"), &size{Rows: 5})

	c.Assert(err, qt.ErrorIs, schemaext.ErrDuplicate)
	c.Assert(rows(c, result.Desired.Records[0].Values), qt.Equals, 1)
}
