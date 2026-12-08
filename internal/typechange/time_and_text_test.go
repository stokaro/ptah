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

// wideReadEngine reads YDB's Timestamp64 as the provider does: no name of
// this package's spells it, so only its reading makes it a time.
var wideReadEngine = typechange.Engine{Undescribed: true, Readings: map[string]string{"timestamp64": "datetime64(6)", "double": "float8"}}

// timeAndFraction is the reason [typechange.Engine.UnreadReason] gives for a
// time and a float or a decimal on an engine no descriptor describes.
const timeAndFraction = "a time and a float or a decimal, which no condition the provider states can read back"

var (
	// mysqlTimeEngine and clickHouseTimeEngine convert a time to a number and
	// a number to a time in place, as their descriptors state, and
	// sqlServerTimeEngine a number to a datetime or a smalldatetime alone.
	mysqlTimeEngine = func() typechange.Engine {
		e := mysqlEngine
		e.ConvertsTimeToNumber, e.ConvertsNumberToTime = true, true
		return e
	}()
	clickHouseTimeEngine = typechange.Engine{ConvertsTimeToNumber: true, ConvertsNumberToTime: true}
	sqlServerTimeEngine  = func() typechange.Engine {
		e := sqlServerEngine
		e.ConvertsNumberToTime, e.NumberTimeTypes = true, []string{"datetime", "smalldatetime"}
		return e
	}()
)

// TestEngineConversion_TimeAsNumber reads a temporal or interval type under a
// number as a change that can round or cut a value, on an engine that converts
// one in place, and under an integer on a provider's engine, with its readings
// or without them: only the rows say whether a value survives.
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
		{name: "a YDB Interval under Int64", engine: readEngine, held: "Interval", declared: "Int64"},
		{name: "a YDB Datetime under Uint32", engine: readEngine, held: "Datetime", declared: "Uint32"},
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

// TestEngineConversion_NumberAsTime reads a number under a temporal or
// interval type as a change that can round or cut a value, on an engine that
// converts one in place to that type, and an integer under a time on a
// provider's engine: the server reads the number in its own reckoning, and
// only the rows say whether a value survives.
func TestEngineConversion_NumberAsTime(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
		wantArray      bool
	}{
		{name: "a MySQL DOUBLE under DATETIME", engine: mysqlTimeEngine, held: "DOUBLE", declared: "DATETIME"},
		{name: "a MySQL BIGINT under DATE", engine: mysqlTimeEngine, held: "BIGINT", declared: "DATE"},
		{name: "a MySQL decimal under TIME(6)", engine: mysqlTimeEngine, held: "DECIMAL(20,6)", declared: "TIME(6)"},
		{name: "a ClickHouse Float64 under DateTime", engine: clickHouseTimeEngine, held: "Float64", declared: "DateTime"},
		{name: "a ClickHouse Int64 under DateTime64(3)", engine: clickHouseTimeEngine, held: "Int64", declared: "DateTime64(3)"},
		{name: "a ClickHouse Nullable(Float64) under a Nullable(Date)", engine: clickHouseTimeEngine,
			held: "Nullable(Float64)", declared: "Nullable(Date)"},
		{name: "a ClickHouse array of Float64 under an array of DateTime", engine: clickHouseTimeEngine,
			held: "Array(Float64)", declared: "Array(DateTime)", wantArray: true},
		{name: "a SQL Server float under datetime", engine: sqlServerTimeEngine, held: "float", declared: "datetime"},
		{name: "a SQL Server int under smalldatetime", engine: sqlServerTimeEngine, held: "int", declared: "smalldatetime"},
		{name: "a SQL Server decimal under datetime", engine: sqlServerTimeEngine, held: "decimal(18,7)", declared: "datetime"},
		{name: "a YDB Int64 under Datetime", engine: readEngine, held: "Int64", declared: "Datetime"},
		{name: "a YDB Int64 under Interval", engine: readEngine, held: "Int64", declared: "Interval"},
		{name: "a provider's integer under a datetime, without readings", engine: unreadEngine, held: "Int64", declared: "Datetime"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(loses, qt.IsTrue)
			c.Assert(unread, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{Temporal: true, Kind: typechange.LossNumberAsTime, Array: test.wantArray})
		})
	}
}

// TestEngineConversion_NumberAsTimeRefused reads no loss in a number under a
// time on an engine whose ALTER refuses one: PostgreSQL has no cast from a
// number to a timestamp, and SQL Server none to datetime2, date or time.
func TestEngineConversion_NumberAsTimeRefused(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
	}{
		{"a PostgreSQL bigint under a timestamp", postgresEngine, "bigint", "timestamp(6)"},
		{"a SQL Server int under datetime2", sqlServerTimeEngine, "int", "datetime2(7)"},
		{"a SQL Server float under date", sqlServerTimeEngine, "float", "date"},
		{"a SQL Server datetime under float", sqlServerTimeEngine, "datetime", "float"},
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

// TestEngineConversion_TimeAndFractionUnreadOnAProvider reads a time under a
// float or a decimal, and a float or a decimal under a time, as unread on a
// provider's engine, and names why: the provider states one round trip, and
// YDB's CAST takes no float or decimal back to a time. Loses reads no loss in
// it either, so a plan file's record that claims one is refused.
func TestEngineConversion_TimeAndFractionUnreadOnAProvider(t *testing.T) {
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
	}{
		{"a YDB Datetime under a 32-bit Float", readEngine, "Datetime", "Float"},
		{"a YDB Timestamp under Double", readEngine, "Timestamp", "Double"},
		{"a YDB Double under Datetime", readEngine, "Double", "Datetime"},
		{"a YDB Decimal under Timestamp", readEngine, "Decimal(22,9)", "Timestamp"},
		{"a YDB Datetime under a Decimal", readEngine, "Datetime", "Decimal(22,9)"},
		{"a YDB Timestamp64 under Double, through its reading", wideReadEngine, "Timestamp64", "Double"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := test.engine.Conversion(nil, test.held, test.declared)

			c.Assert(unread, qt.IsTrue)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
			c.Assert(test.engine.UnreadReason(test.held, test.declared), qt.Equals, timeAndFraction)
			_, recorded := test.engine.Loses(test.held, test.declared)
			c.Assert(recorded, qt.IsFalse)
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
		{"a MySQL VARCHAR under YEAR", mysqlTimeEngine, "varchar(10)", "YEAR"},
		{"a MariaDB VARCHAR under YEAR(4)", mysqlTimeEngine, "varchar(10)", "year(4)"},
		{"a SQL Server varchar under a bit that holds a boolean", sqlServerEngine, "varchar(10)", "bit"},
		{"a SQL Server nvarchar under a bit that holds a boolean", sqlServerEngine, "nvarchar(10)", "BIT"},
		{"a ClickHouse array of String under an array of Float32", clickHouseTimeEngine, "Array(String)", "Array(Float32)"},
		{"a ClickHouse map of String under a map of Float32", clickHouseTimeEngine, "Map(String, String)", "Map(String, Float32)"},
		{"a ClickHouse tuple of String under a tuple of Float32", clickHouseTimeEngine, "Tuple(String)", "Tuple(Float32)"},
		{"a ClickHouse named tuple of String under one of a decimal", clickHouseTimeEngine, "Tuple(a String, b Int32)",
			"Tuple(a Decimal(8, 2), b Int32)"},
		{"a ClickHouse array of tuples of String under one of Float64", clickHouseTimeEngine, "Array(Tuple(String))",
			"Array(Tuple(Float64))"},
		{"a ClickHouse map of LowCardinality(String) under a map of a DateTime", clickHouseTimeEngine,
			"Nullable(Map(String, LowCardinality(String)))", "Map(String, DateTime)"},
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
		{name: "a ClickHouse map of String under one of LowCardinality(String)", engine: clickHouseTimeEngine,
			held: "Map(String, String)", declared: "Map(String, LowCardinality(String))"},
		{name: "a ClickHouse tuple of Int32 under one of String", engine: clickHouseTimeEngine,
			held: "Tuple(Int32)", declared: "Tuple(String)"},
		{name: "a ClickHouse map of Int32 widened to Int64", engine: clickHouseTimeEngine,
			held: "Map(String, Int32)", declared: "Map(String, Int64)"},
		{name: "a MySQL YEAR under VARCHAR", engine: mysqlTimeEngine, held: "year", declared: "varchar(10)"},
		{name: "a SQL Server bit under varchar", engine: sqlServerEngine, held: "bit", declared: "varchar(10)"},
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
