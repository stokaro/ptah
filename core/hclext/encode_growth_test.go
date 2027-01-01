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

// answeringColumns is a document of n columns, and the set whose owner adds an
// attribute to every step-th of them.
func answeringColumns(n, step int) (hclext.Set, hclext.EncodeRequest) {
	facets := must.Must(schemaext.NewFacets(&widget{kind: "example.org/a/x"}))
	table := hclext.Table{Name: "t"}
	var request hclext.EncodeRequest
	var answers []hclext.SlotAttributes
	for i := range n {
		slot := hclext.Slot{Kind: hclext.SlotColumn, Table: table, Name: fmt.Sprintf("column_%06d", i)}
		request.Columns = append(request.Columns, hclext.SlotFacets{Slot: slot, Facets: facets})
	}
	for i := 0; i < n; i += step {
		answers = append(answers, hclext.SlotAttributes{Slot: request.Columns[i].Slot, Attributes: []hclext.EncodedAttribute{
			{Name: "charset", Value: hclext.Value{Kind: hclext.String, Text: "utf8mb4"}}}})
	}
	return must.Must(hclext.NewSet(encodingExtension("example.org/a", "example.org/a/x", slotEncoder{slots: answers}))), request
}

// TestSet_Encode_AnswersCostLittle encodes one large document twice: with an
// owner that answers for a tenth of its columns, and with one that answers for
// a few. Looking an answer's column up is cheap beside handing the owner the
// document, so both cost about the same. A scan of the document for each answer
// makes the first cost many times as much.
func TestSet_Encode_AnswersCostLittle(t *testing.T) {
	c := qt.New(t)
	const columns, limit = 32_000, 8
	talkative, document := answeringColumns(columns, 10)
	quiet, _ := answeringColumns(columns, 1000)
	encode := func(set hclext.Set) func() {
		return func() { must.Must(set.Encode(t.Context(), document)) }
	}

	ratio := testutils.CostRatio(limit, encode(talkative), encode(quiet))

	c.Assert(ratio < limit, qt.IsTrue, qt.Commentf("answers for a tenth of %d columns cost %.1f times as much as for a few", columns, ratio))
}
