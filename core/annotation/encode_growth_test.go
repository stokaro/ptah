package annotation_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/annotation"
	"ptah.run/core/schemaext"
	"ptah.run/internal/testutils"
)

// answeredSchema is a schema of n fields whose owner adds an attribute to each
// and types each, and the set that encodes it.
func answeredSchema(n int) (annotation.Set, annotation.EncodeRequest) {
	table := annotation.Table{Name: "t", Struct: "T"}
	levels := must.Must(schemaext.NewFacets(&level{Value: "high"}))
	request := annotation.EncodeRequest{Tables: annotation.Tables{table}}
	var result annotation.EncodeResult
	for i := range n {
		slot := annotation.Slot{Directive: "ptah:schema:field", Table: table, Name: fmt.Sprintf("column_%06d", i)}
		request.Slots = append(request.Slots, annotation.SlotFacets{Slot: slot, Facets: levels, Options: map[string]string{"fill": "70"}})
		request.Fields = append(request.Fields, annotation.FieldDeclaration{Slot: slot, Type: "string"})
		result.Attributes = append(result.Attributes, annotation.SlotAttributes{Slot: slot, Options: []string{"fill"},
			Attributes: []annotation.EncodedAttribute{{Name: "platform.mysql.level", Value: "high"}}})
		result.FieldTypes = append(result.FieldTypes, annotation.FieldType{Slot: slot, Name: "string"})
	}
	var handed []annotation.EncodeRequest
	owner := optioned("example.org/levels", &handed, result)
	for i := range owner.Attributes {
		owner.Attributes[i].Directive = "ptah:schema:field"
	}
	return must.Must(annotation.NewSet(owner)), request
}

// TestSet_Encode_CostGrowsWithTheDeclarations checks an owner's answer for
// every column of a large schema at the cost of the same columns in many small
// schemas. MySQL reports a character set for each text column, so its owner
// answers for nearly all of them.
func TestSet_Encode_CostGrowsWithTheDeclarations(t *testing.T) {
	c := qt.New(t)
	const schemas, fields = 16, 1000
	large, whole := answeredSchema(schemas * fields)
	small, part := answeredSchema(fields)
	encode := func(set annotation.Set, request annotation.EncodeRequest) {
		must.Must(set.Encode(t.Context(), request))
	}

	ratio := testutils.CostRatio(
		func() { encode(large, whole) },
		func() {
			for range schemas {
				encode(small, part)
			}
		},
	)

	c.Assert(ratio < schemas/3, qt.IsTrue, qt.Commentf("one schema of %d fields costs %.1f times as much as %d of %d", schemas*fields, ratio, schemas, fields))
}
