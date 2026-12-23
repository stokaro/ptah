package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/typechange"
)

// lossyJSONEngine is an engine whose JSON type drops the null values of the
// document it parses, as ClickHouse's descriptor states.
var lossyJSONEngine = typechange.Engine{LossyJSON: true}

// TestEngineConversion_ADocumentThatLosesValues leaves a change unread where
// the server keeps a document and not what the column held. Measured on
// ClickHouse 26.12.4, {"b":1,"a":null} is {"b":1} under JSON, {"b":1} is {}
// under JSON(SKIP b) and {"b":"1"} under JSON(b String), each without an error.
func TestEngineConversion_ADocumentThatLosesValues(t *testing.T) {
	const reason = "the server stores the JSON document it parses without its null values, and without the paths the type's arguments skip"
	tests := []struct {
		held     string
		declared string
	}{
		{held: "String", declared: "JSON"},
		{held: "String", declared: "JSON(max_dynamic_paths = 8)"},
		{held: "Nullable(String)", declared: "Nullable(JSON)"},
		{held: "LowCardinality(String)", declared: "JSON"},
		{held: "Array(String)", declared: "Array(JSON)"},
		{held: "Map(String, String)", declared: "Map(String, JSON)"},
		{held: "JSON", declared: "JSON(SKIP b)"},
		{held: "JSON", declared: "JSON(SKIP REGEXP 'b')"},
		{held: "JSON", declared: "JSON(b String)"},
		{held: "JSON(b UInt32)", declared: "JSON(b String)"},
		{held: "JSON(SKIP a)", declared: "JSON(SKIP a, SKIP b)"},
		{held: "JSON", declared: "JSON(later_argument = 1)"},
	}
	for _, test := range tests {
		t.Run(test.held+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := lossyJSONEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
			c.Assert(lossyJSONEngine.UnreadReason(test.held, test.declared), qt.Equals, reason)
		})
	}
}

// TestEngineConversion_ADocumentThatKeepsItsValues reads the changes that lose
// nothing, and the same names on an engine that does not state the loss.
func TestEngineConversion_ADocumentThatKeepsItsValues(t *testing.T) {
	tests := []struct {
		name     string
		engine   typechange.Engine
		held     string
		declared string
	}{
		{name: "the storage limits", engine: lossyJSONEngine, held: "JSON", declared: "JSON(max_dynamic_paths = 8)"},
		{name: "a path that is no longer skipped", engine: lossyJSONEngine, held: "JSON(SKIP a, b UInt32)", declared: "JSON"},
		{name: "another spelling of one type", engine: lossyJSONEngine, held: "JSON(SKIP a, SKIP b)", declared: "JSON(skip b, skip a)"},
		{name: "a document beside the element that changes", engine: lossyJSONEngine,
			held: "Tuple(JSON(later_argument = 1), String)", declared: "Tuple(JSON(later_argument = 1), Nullable(String))"},
		{name: "a document written as text", engine: lossyJSONEngine, held: "JSON(SKIP a)", declared: "String"},
		{name: "a text column that stays one", engine: lossyJSONEngine, held: "String", declared: "Nullable(String)"},
		{name: "an engine that does not state the loss", held: "text", declared: "json"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsFalse)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
			c.Assert(test.engine.UnreadReason(test.held, test.declared), qt.Equals, "")
		})
	}
}
