package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/typechange"
)

// parsedText is the reason [typechange.Engine.UnreadReason] gives for text or
// bytes under a type that holds numbers or times.
const parsedText = "the server parses text into a number or a time and rounds or cuts the digits the new type " +
	"does not keep, which no type of the column states"

var (
	// mysqlTimeEngine and clickHouseTimeEngine convert a time to a number in
	// place, as their descriptors state.
	mysqlTimeEngine      = func() typechange.Engine { e := mysqlEngine; e.ConvertsTimeToNumber = true; return e }()
	clickHouseTimeEngine = typechange.Engine{ConvertsTimeToNumber: true}
)

// TestEngineConversion_TimeAsNumber reads a temporal or interval type under a
// number as a change that can round or cut a value, on an engine that converts
// one in place and on a provider's engine, with its readings or without them:
// only the rows say whether a value survives.
func TestEngineConversion_TimeAsNumber(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
		wantArray      bool
	}{
		{name: "a MySQL DATETIME(6) under DOUBLE", engine: mysqlTimeEngine, held: "DATETIME(6)", declared: "DOUBLE"},
		{name: "a MySQL DATE under FLOAT", engine: mysqlTimeEngine, held: "DATE", declared: "FLOAT"},
		{name: "a MySQL TIME(6) under INT", engine: mysqlTimeEngine, held: "TIME(6)", declared: "INT"},
		{name: "a MySQL DATETIME under a decimal", engine: mysqlTimeEngine, held: "DATETIME", declared: "DECIMAL(16,0)"},
		{name: "a ClickHouse DateTime under Float32", engine: clickHouseTimeEngine, held: "DateTime", declared: "Float32"},
		{name: "a ClickHouse DateTime64 under Int64", engine: clickHouseTimeEngine, held: "DateTime64(6)", declared: "Int64"},
		{name: "a ClickHouse Nullable(Date) under a Nullable(Float32)", engine: clickHouseTimeEngine,
			held: "Nullable(Date)", declared: "Nullable(Float32)"},
		{name: "a ClickHouse array of DateTime under an array of Float32", engine: clickHouseTimeEngine,
			held: "Array(DateTime)", declared: "Array(Float32)", wantArray: true},
		{name: "a YDB Datetime under a 32-bit Float", engine: readEngine, held: "Datetime", declared: "Float"},
		{name: "a YDB Timestamp under Double", engine: readEngine, held: "Timestamp", declared: "Double"},
		{name: "a YDB Interval under Int64", engine: readEngine, held: "Interval", declared: "Int64"},
		{name: "a provider's datetime under an integer, without readings", engine: unreadEngine, held: "Datetime",
			declared: "Int64"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(loses, qt.IsTrue)
			c.Assert(unread, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{Temporal: true, Kind: typechange.LossTimeAsNumber, Array: test.wantArray})
		})
	}
}

// TestEngineConversion_TimeAsNumberRefused reads no loss in a time under a
// number on an engine whose ALTER refuses one: PostgreSQL has no cast from a
// timestamp to a double, and SQL Server none from a datetime2 to a float, so
// the server refuses the change and no value is converted. A time under a
// time, and a number under a time, are not this kind of change either.
func TestEngineConversion_TimeAsNumberRefused(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
	}{
		{"a PostgreSQL timestamp under a double", postgresEngine, "timestamp(6)", "double precision"},
		{"a PostgreSQL interval under a bigint", postgresEngine, "interval", "bigint"},
		{"a SQL Server datetime2 under a float", sqlServerEngine, "datetime2(7)", "float"},
		{"a MySQL DATETIME under a DATETIME of more digits", mysqlTimeEngine, "DATETIME", "DATETIME(6)"},
		{"a MySQL INT under a DOUBLE", mysqlTimeEngine, "INT", "DOUBLE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(loses, qt.IsFalse)
			c.Assert(unread, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}

// TestEngineConversion_TextUnderDigits reads text or bytes under a type that
// holds numbers or times as unread, and names why: the server parses each
// value, and the digits it rounds or cuts are in the text, so no pair of types
// says whether one survives. A YDB Utf8 and String are text and bytes through
// their readings.
func TestEngineConversion_TextUnderDigits(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
	}{
		{"a MySQL VARCHAR under FLOAT", mysqlTimeEngine, "varchar(40)", "FLOAT"},
		{"a MySQL VARCHAR under a decimal", mysqlTimeEngine, "varchar(40)", "DECIMAL(8,2)"},
		{"a MySQL VARCHAR under INT", mysqlTimeEngine, "varchar(40)", "INT"},
		{"a MySQL VARCHAR under DATETIME", mysqlTimeEngine, "varchar(40)", "DATETIME"},
		{"a MySQL VARBINARY under DOUBLE", mysqlTimeEngine, "varbinary(16)", "DOUBLE"},
		{"a PostgreSQL text under an unsized numeric", postgresEngine, "text", "numeric"},
		{"a SQL Server nvarchar under datetime2", sqlServerEngine, "nvarchar(40)", "datetime2(0)"},
		{"a ClickHouse LowCardinality(String) under a decimal", clickHouseTimeEngine, "LowCardinality(String)",
			"Decimal(8, 2)"},
		{"a YDB Utf8 under a 32-bit Float", readEngine, "Utf8", "Float"},
		{"a YDB String under Int32", readEngine, "String", "Int32"},
		{"a SQLite TEXT under a REAL of no stated size", typechange.Engine{}, "TEXT", "REAL"},
		{"a SQLite TEXT under INTEGER", typechange.Engine{}, "TEXT", "INTEGER"},
		{"a bare FLOAT on an engine that states no float sizes", typechange.Engine{}, "varchar(40)", "float"},
		{"a provider's array of text under an array of floats of no stated size", unreadEngine, "text[]", "float[]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
			c.Assert(test.engine.UnreadReason(test.held, test.declared), qt.Equals, parsedText)
		})
	}
}

// TestEngineConversion_TextUnderText reads text under text, and a number or a
// time under text, as a change that keeps every value: the text the server
// writes holds the whole value. A YDB Utf8 reads text only through its
// reading; without one it is a name Ptah reads nothing of, and the change of
// an integer to it is unread for that reason, not for parsed text.
func TestEngineConversion_TextUnderText(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
		wantUnread     bool
	}{
		{name: "a VARCHAR under TEXT", engine: mysqlTimeEngine, held: "varchar(40)", declared: "text"},
		{name: "an INT under VARCHAR", engine: mysqlTimeEngine, held: "INT", declared: "varchar(40)"},
		{name: "a DATETIME under VARCHAR", engine: mysqlTimeEngine, held: "DATETIME(6)", declared: "varchar(40)"},
		{name: "a YDB Int32 under Utf8", engine: readEngine, held: "Int32", declared: "Utf8"},
		{name: "a YDB Utf8 under Int32 without readings", engine: unreadEngine, held: "Utf8", declared: "Int32", wantUnread: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(loses, qt.IsFalse)
			c.Assert(unread, qt.Equals, test.wantUnread)
			c.Assert(test.engine.UnreadReason(test.held, test.declared), qt.Equals, "")
		})
	}
}
