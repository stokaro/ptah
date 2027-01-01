package hclext_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/internal/testutils"
)

// answeredDocument is a document of n columns whose owner adds an attribute to
// each, and the set that encodes it.
func answeredDocument(n int) (hclext.Set, hclext.EncodeRequest) {
	facets := must.Must(schemaext.NewFacets(&widget{kind: "example.org/a/x"}))
	table := hclext.Table{Name: "t"}
	var request hclext.EncodeRequest
	var answers []hclext.SlotAttributes
	for i := range n {
		slot := hclext.Slot{Kind: hclext.SlotColumn, Table: table, Name: fmt.Sprintf("column_%06d", i)}
		request.Columns = append(request.Columns, hclext.SlotFacets{Slot: slot, Facets: facets})
		answers = append(answers, hclext.SlotAttributes{Slot: slot, Attributes: []hclext.EncodedAttribute{
			{Name: "charset", Value: hclext.Value{Kind: hclext.String, Text: "utf8mb4"}}}})
	}
	set := must.Must(hclext.NewSet(encodingExtension("example.org/a", "example.org/a/x", slotEncoder{slots: answers})))
	return set, request
}

// TestSet_Encode_CostGrowsWithTheBlocks checks an owner's answer for every
// column of a large document at the cost of the same columns in many small
// documents.
func TestSet_Encode_CostGrowsWithTheBlocks(t *testing.T) {
	c := qt.New(t)
	const documents, columns = 16, 1000
	large, whole := answeredDocument(documents * columns)
	small, part := answeredDocument(columns)
	encode := func(set hclext.Set, request hclext.EncodeRequest) {
		must.Must(set.Encode(t.Context(), request))
	}

	ratio := testutils.CostRatio(
		func() { encode(large, whole) },
		func() {
			for range documents {
				encode(small, part)
			}
		},
	)

	c.Assert(ratio < documents/3, qt.IsTrue, qt.Commentf("one document of %d columns costs %.1f times as much as %d of %d", documents*columns, ratio, documents, columns))
}
