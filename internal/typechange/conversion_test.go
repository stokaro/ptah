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
		{"a DOUBLE of digits under a decimal", mysqlEngine, "double(10,3)", "decimal(10,2)", typechange.LossFixedPoint},
		{"a DOUBLE of digits under FLOAT", mysqlEngine, "double(20,3)", "float", typechange.LossSignificantDigits},
		{"a ClickHouse tuple reordered by name", clickHouseEngine, "Tuple(a Decimal(8, 3), b Decimal(8, 1))",
			"Tuple(b Decimal(8, 3), a Decimal(8, 1))", typechange.LossFraction},
		{"a ClickHouse tuple of other names, by position", clickHouseEngine, "Tuple(a Decimal(8, 3), b String)",
			"Tuple(x Decimal(8, 1), y String)", typechange.LossFraction},
		{"a named ClickHouse tuple under one without names", clickHouseEngine, "Tuple(a Decimal(8, 3), b String)",
			"Tuple(Decimal(8, 1), String)", typechange.LossFraction},
		{"a ClickHouse tuple without names under a named one", clickHouseEngine, "Tuple(Decimal(8, 3), String)",
			"Tuple(a Decimal(8, 1), b String)", typechange.LossFraction},
		{"an integer under a bit that holds a boolean", sqlServerEngine, "int", "bit", typechange.LossRange},
		{"a decimal under MySQL's TINYINT(1)", mysqlEngine, "decimal(8,2)", "TINYINT(1)", typechange.LossFraction},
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
// package does not read: where two Tuples share a name, it drops an element the
// new Tuple does not name and gives one the old Tuple lacks its default, so a
// decimal element can change with no element to read it against. A signed
// integer under UInt256 is unread too, at any depth: the round trip reads a
// negative value back as itself.
func TestEngineConversion_ClickHouseUnread(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a tuple of more elements", "Tuple(a Decimal(8, 3))", "Tuple(a Decimal(8, 1), b String)"},
		{"a tuple of fewer elements", "Tuple(a Decimal(8, 3), b String)", "Tuple(a Decimal(8, 1))"},
		{"a tuple sharing one name of two", "Tuple(a Decimal(8, 3), b String)", "Tuple(a Decimal(8, 1), c String)"},
		{"a tuple sharing one name of two in an array", "Array(Tuple(a Decimal(8, 3), b Int32))",
			"Array(Tuple(a Decimal(8, 3), c Int32))"},
		{"a tuple sharing one name of two in a tuple", "Tuple(t Tuple(a Decimal(8, 3), b Int32))",
			"Tuple(t Tuple(a Decimal(8, 3), c Int32))"},
		{"an Int256 under UInt256", "Int256", "UInt256"},
		{"a signed integer under UInt256", "Nullable(Int32)", "Nullable(UInt256)"},
		{"an Int256 under UInt256 in an array", "Array(Int256)", "Array(UInt256)"},
		{"an Int256 under UInt256 in a map", "Map(String, Int256)", "Map(String, UInt256)"},
		{"an Int256 under UInt256 in a tuple", "Tuple(a Int256, b String)", "Tuple(a UInt256, b String)"},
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
// MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) are such types where declared:
// the server rounds a value to D digits on every write, and no CAST reads that,
// so a conversion that ends in one is refused rather than read as a lower
// scale, unless it ends in one stored the same way that keeps every value.
func TestEngineConversion_Unread(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a decimal under DOUBLE of digits", "decimal(10,3)", "DOUBLE(10,2)"},
		{"a decimal under FLOAT of digits", "decimal(10,3)", "FLOAT(10,2)"},
		{"a decimal under REAL of digits", "decimal(10,3)", "REAL(10,2)"},
		{"a DOUBLE of digits under fewer digits", "double(10,3)", "double(10,2)"},
		{"a FLOAT of digits under fewer digits before the point", "float(10,2)", "float(10,3)"},
		{"a FLOAT of digits under a DOUBLE of digits", "float(10,2)", "double(12,2)"},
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

// TestEngineConversion_ClickHouseKeeps answers no loss and nothing unread for
// two ClickHouse Tuples the server converts by position, whose paired elements
// keep every value.
func TestEngineConversion_ClickHouseKeeps(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a tuple of other names", "Tuple(a Int32, b String)", "Tuple(x Int32, y String)"},
		{"a tuple without names under a named one", "Tuple(Int32, String)", "Tuple(id Int32, name String)"},
		{"an unsigned integer under UInt256", "UInt128", "UInt256"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := clickHouseEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsFalse)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}

// TestEngineConversion_FloatOfDigitsKeeps answers no loss and nothing unread
// for a MySQL float of digits under a type that keeps every value it holds:
// the float it is stored as, a wider float, and a float of digits stored the
// same way with no fewer digits on either side of the point.
func TestEngineConversion_FloatOfDigitsKeeps(t *testing.T) {
	tests := []struct {
		name           string
		held, declared string
	}{
		{"a FLOAT of digits under DOUBLE", "float(10,2)", "double"},
		{"a FLOAT of digits under FLOAT", "FLOAT(10,2)", "FLOAT"},
		{"a FLOAT of digits under a wider one", "float(10,2)", "float(12,2)"},
		{"a DOUBLE of digits under more digits", "double(10,2)", "double(12,4)"},
		{"a REAL of digits under DOUBLE", "real(10,2)", "double"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := mysqlEngine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsFalse)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}

// TestUnreadReason_HappyPath names why a conversion is unread where the shape
// of the two types decides it.
func TestUnreadReason_HappyPath(t *testing.T) {
	tests := []struct {
		name, held, declared, want string
	}{
		{"tuples sharing one name of two", "Tuple(a Decimal(8, 3), b String)", "Tuple(a Decimal(8, 1), c String)",
			"the server converts Tuples whose element names do not match by a rule Ptah does not read"},
		{"a signed integer under UInt256 in an array", "Array(Int64)", "Array(UInt256)",
			"a negative value stored under UInt256 reads back as itself, so no condition can count it"},
		{"a decimal under a FLOAT of digits", "decimal(10,3)", "FLOAT(10,2)",
			"MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) round a value on every write, and no CAST reads them"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(typechange.Engine{}.UnreadReason(test.held, test.declared), qt.Equals, test.want)
		})
	}
}

// TestUnreadReason_FailurePath names no reason for a conversion whose shape
// does not decide it: one into a type no rule knows, such as a domain, and one
// into a float of digits that keeps every value.
func TestUnreadReason_FailurePath(t *testing.T) {
	tests := []struct {
		name, held, declared string
	}{
		{"a domain", "numeric(8,3)", "billing.amount"},
		{"a FLOAT of digits under a wider one", "float(10,2)", "float(12,2)"},
		{"tuples paired by position", "Tuple(a Int32)", "Tuple(x Int64)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(typechange.Engine{}.UnreadReason(test.held, test.declared), qt.Equals, "")
		})
	}
}
