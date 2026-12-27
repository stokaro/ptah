package dataorder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dataorder"
)

func TestReferencedRowsCompositeKey(t *testing.T) {
	c := qt.New(t)
	child := map[string]any{"k": "c", "n": 1, "p": []byte("pa"), "q": 3}
	parent := map[string]any{"k": "pa", "n": 3, "p": nil, "q": nil}
	sibling := map[string]any{"k": "pa", "n": 4, "p": "pa", "q": 4}
	rows := []map[string]any{child, sibling, parent}
	refs := []catalog.Constraint{{ColumnNames: []string{"p", "q"}, ForeignColumns: []string{"k", "n"}}}
	got, err := dataorder.ReferencedRows(rows, refs)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []map[string]any{parent, child, sibling})
	c.Assert(rows, qt.DeepEquals, []map[string]any{child, sibling, parent})
}

func TestParentsFirstReportsCycle(t *testing.T) {
	c := qt.New(t)
	ordered, index := dataorder.ParentsFirst([]string{"a", "b"}, [][]int{{1}, {0}})
	c.Assert(ordered, qt.IsNil)
	c.Assert(index, qt.Equals, 0)
}
