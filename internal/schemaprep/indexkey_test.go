package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func TestIndexKeyParts(t *testing.T) {
	for _, test := range []struct {
		name  string
		index schemamodel.Index
		want  []string
	}{
		{name: "fields", index: schemamodel.Index{Fields: []string{"a", "b"}}, want: []string{"a", "b"}},
		{name: "parts win over fields", index: schemamodel.Index{
			Fields: []string{"ignored"},
			Parts:  []schemamodel.IndexPart{{Name: "a"}, {Expr: "lower(b)"}, {Name: "c", Expr: "upper(c)"}},
		}, want: []string{"a", "lower(b)", "upper(c)"}},
		{name: "nothing declared", index: schemamodel.Index{}, want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.IndexKeyParts(test.index), qt.DeepEquals, test.want)
		})
	}
}

// A read that reports columns alone pairs with a declared key position by
// position, as one that reports parts does.
func TestReportedIndexKey(t *testing.T) {
	for _, test := range []struct {
		name  string
		index catalog.Index
		want  []catalog.IndexPart
	}{
		{name: "columns", index: catalog.Index{Columns: []string{"a", "b"}}, want: []catalog.IndexPart{{Name: "a"}, {Name: "b"}}},
		{name: "parts win over columns", index: catalog.Index{
			Columns: []string{"ignored"}, Parts: []catalog.IndexPart{{Name: "a", Desc: true}, {Expr: "lower(b)"}},
		}, want: []catalog.IndexPart{{Name: "a", Desc: true}, {Expr: "lower(b)"}}},
		{name: "nothing reported", index: catalog.Index{}, want: make([]catalog.IndexPart, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.ReportedIndexKey(test.index), qt.DeepEquals, test.want)
		})
	}
}

func TestWithoutRepeats(t *testing.T) {
	for _, test := range []struct {
		name         string
		values, want []string
	}{
		{name: "the first of each stays, in order", values: []string{"b", "a", "b", "A", "a"}, want: []string{"b", "a", "A"}},
		{name: "no values", values: nil, want: make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaprep.WithoutRepeats(test.values), qt.DeepEquals, test.want)
		})
	}
}
