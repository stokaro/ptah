package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/typechange"
)

// TestEngineConversion_HappyPath reads a conversion between two types this
// package reads the values of as the loss [typechange.Engine.Loses] answers.
func TestEngineConversion_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
		want           typechange.LossKind
	}{
		{"a lower scale", mysqlEngine, "decimal(10,3)", "decimal(10,2)", typechange.LossFraction},
		{"a decimal under a bare DOUBLE", mysqlEngine, "decimal(30,3)", "double", typechange.LossSignificantDigits},
		{"a ClickHouse tuple reordered by name", clickHouseEngine, "Tuple(a Decimal(8, 3), b Decimal(8, 1))",
			"Tuple(b Decimal(8, 3), a Decimal(8, 1))", typechange.LossFraction},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(loses, qt.IsTrue)
			c.Assert(unread, qt.IsFalse)
			c.Assert(loss.Kind, qt.Equals, test.want)
		})
	}
}

// TestEngineConversion_ClickHouseUnread answers no loss and unread for two
// ClickHouse composites whose elements the server converts by a rule this
// package does not read: it drops an element the new Tuple does not name and
// gives one the old Tuple lacks its default, so a decimal element can change
// with no element to read it against.
func TestEngineConversion_ClickHouseUnread(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a tuple of more elements", "Tuple(a Decimal(8, 3))", "Tuple(a Decimal(8, 1), b String)"},
		{"a tuple of fewer elements", "Tuple(a Decimal(8, 3), b String)", "Tuple(a Decimal(8, 1))"},
		{"a tuple of other names", "Tuple(a Decimal(8, 3), b String)", "Tuple(a Decimal(8, 1), c String)"},
		{"a named tuple under one without names", "Tuple(a Decimal(8, 3), b String)", "Tuple(Decimal(8, 1), String)"},
		{"a tuple of other names in an array", "Array(Tuple(a Decimal(8, 3)))", "Array(Tuple(b Decimal(8, 3)))"},
		{"a tuple of other names in a tuple", "Tuple(t Tuple(a Decimal(8, 3)))", "Tuple(t Tuple(b Decimal(8, 3)))"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := clickHouseEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}

// TestEngineConversion_Unread answers no loss and unread for a conversion
// between a type that holds digits and one this package reads no values of.
// MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) are such types: the server
// rounds a value to D digits on every write, and no CAST reads that, so a
// conversion that ends in one is refused rather than read as a lower scale.
func TestEngineConversion_Unread(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a decimal under DOUBLE of digits", "decimal(10,3)", "DOUBLE(10,2)"},
		{"a decimal under FLOAT of digits", "decimal(10,3)", "FLOAT(10,2)"},
		{"a decimal under REAL of digits", "decimal(10,3)", "REAL(10,2)"},
		{"a DOUBLE of digits under fewer digits", "double(10,3)", "double(10,2)"},
		{"a DOUBLE of digits under a decimal", "double(10,3)", "decimal(10,2)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := mysqlEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}
