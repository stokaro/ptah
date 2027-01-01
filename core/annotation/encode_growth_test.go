package annotation_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/annotation"
	"ptah.run/core/schemaext"
	"ptah.run/internal/testutils"
)

// steadyEncoder answers every request with the same result and keeps nothing.
type steadyEncoder struct{ result annotation.EncodeResult }

func (e steadyEncoder) EncodeAnnotations(context.Context, annotation.EncodeRequest) (annotation.EncodeResult, error) {
	return e.result, nil
}

// answeringFields is a request of n fields, and the set whose owner adds an
// attribute to every step-th of them, claims its option and gives it a type.
func answeringFields(n, step int) (annotation.Set, annotation.EncodeRequest) {
	table := annotation.Table{Name: "t", Struct: "T"}
	levels := must.Must(schemaext.NewFacets(&level{Value: "high"}))
	options := map[string]string{"fill": "70"}
	request := annotation.EncodeRequest{Tables: annotation.Tables{table}}
	var result annotation.EncodeResult
	for i := range n {
		slot := annotation.Slot{Directive: "ptah:schema:field", Table: table, Name: fmt.Sprintf("column_%06d", i)}
		request.Slots = append(request.Slots, annotation.SlotFacets{Slot: slot, Facets: levels, Options: options})
		request.Fields = append(request.Fields, annotation.FieldDeclaration{Slot: slot, Type: "string"})
	}
	for i := 0; i < n; i += step {
		slot := request.Slots[i].Slot
		result.Attributes = append(result.Attributes, annotation.SlotAttributes{Slot: slot, Options: []string{"fill"},
			Attributes: []annotation.EncodedAttribute{{Name: "platform.mysql.level", Value: "high"}}})
		result.FieldTypes = append(result.FieldTypes, annotation.FieldType{Slot: slot, Name: "string"})
	}
	var handed []annotation.EncodeRequest
	owner := optioned("example.org/levels", &handed, result)
	owner.Encoder = steadyEncoder{result: result}
	for i := range owner.Attributes {
		owner.Attributes[i].Directive = "ptah:schema:field"
	}
	return must.Must(annotation.NewSet(owner)), request
}

// TestSet_Encode_AnswersCostLittle encodes one large schema twice: with an
// owner that answers for a tenth of its fields, and with one that answers for a
// few. Looking an answer's field up is cheap beside handing the owner the
// schema, so both cost about the same. A scan of the schema for each answer
// makes the first cost many times as much. MySQL reports a character set for
// each text column, so its owner answers for nearly every field.
func TestSet_Encode_AnswersCostLittle(t *testing.T) {
	c := qt.New(t)
	const fields, limit = 32_000, 8
	talkative, request := answeringFields(fields, 10)
	quiet, _ := answeringFields(fields, 1000)
	encode := func(set annotation.Set) func() {
		return func() { must.Must(set.Encode(t.Context(), request)) }
	}

	ratio := testutils.CostRatio(limit, encode(talkative), encode(quiet))

	c.Assert(ratio < limit, qt.IsTrue, qt.Commentf("answers for a tenth of %d fields cost %.1f times as much as for a few", fields, ratio))
}
