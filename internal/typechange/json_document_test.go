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
	const reason = "the server stores a JSON document without its null values, and without the paths the type's arguments skip"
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
		{held: "JSON", declared: "JSON('later')"},
		{held: "JSON(SKIP B)", declared: "JSON(SKIP b)"},
		{held: "JSON(SKIP REGEXP 'A')", declared: "JSON(SKIP REGEXP 'a')"},
		{held: "JSON(B String)", declared: "JSON(b String)"},
		{held: "JSON(SKIP a)", declared: "JSON(SKIP ab)"},
		{held: "JSON(b UInt64)", declared: "JSON(b UInt32)"},
		{held: "JSON(b Int32)", declared: "JSON(b UInt64)"},
		{held: "JSON(b UInt32)", declared: "JSON(b Int32)"},
		{held: "JSON(b Decimal(38, 20))", declared: "JSON"},
		{held: "JSON(b Nullable(Int64))", declared: "JSON"},
		{held: "JSON(b DateTime64(3))", declared: "JSON"},
		{held: "Map(String, Nullable(String))", declared: "JSON"},
		{held: "Dynamic", declared: "JSON"},
		{held: "String", declared: "Map(String, JSON)"},
		{held: "Array(Tuple(String, String))", declared: "Map(String, JSON)"},
		{held: "Variant(String, UInt8)", declared: "Variant(JSON, UInt8)"},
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
		{name: "a path inside a skipped one", engine: lossyJSONEngine, held: "JSON(SKIP a)", declared: "JSON(SKIP a, SKIP a.b)"},
		{name: "a path of a wider integer", engine: lossyJSONEngine, held: "JSON(b UInt32, c Int8)", declared: "JSON(b UInt64, c Int64)"},
		{name: "an unsigned path under a wider signed one", engine: lossyJSONEngine, held: "JSON(b UInt32)", declared: "JSON(b Int64)"},
		{name: "one type with an argument that is not read", engine: lossyJSONEngine,
			held: "Tuple(JSON('later'), String)", declared: "Tuple(JSON( 'later' ), Nullable(String))"},
		{name: "a Variant that takes one more type", engine: lossyJSONEngine,
			held: "Variant(JSON, String)", declared: "Variant(Bool, JSON, String)"},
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

// TestEngineConversion_ADocumentInATupleOfOtherElements leaves a change unread
// where two named Tuples share the element that becomes a document and differ in
// another one. The server converts such Tuples by name, so {"a":null,"q":1} in a
// is {"q":1} afterwards.
func TestEngineConversion_ADocumentInATupleOfOtherElements(t *testing.T) {
	tests := []struct {
		held     string
		declared string
	}{
		{held: "Tuple(a String)", declared: "Tuple(a JSON, c String)"},
		{held: "Tuple(a String, c String)", declared: "Tuple(a JSON)"},
	}
	for _, test := range tests {
		t.Run(test.held+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)

			_, loses, unread := lossyJSONEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(lossyJSONEngine.UnreadReason(test.held, test.declared), qt.Not(qt.Equals), "")
		})
	}
}

// A Tuple whose document stays as it is loses nothing when it takes one more
// element.
func TestEngineConversion_ATupleThatKeepsItsDocument(t *testing.T) {
	c := qt.New(t)

	_, loses, unread := lossyJSONEngine.Conversion(nil, "Tuple(a JSON)", "Tuple(a JSON, c String)")

	c.Assert(unread, qt.IsFalse)
	c.Assert(loses, qt.IsFalse)
}
