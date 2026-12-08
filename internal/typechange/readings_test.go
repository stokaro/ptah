package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/typechange"
)

// ydbReadings are the readings YDB's provider states for its type names that
// hold other values than the types Ptah reads by those names: a 32-bit Float,
// a Datetime of whole seconds, and text and bytes under other names. Real,
// Bignum and Cash stand for names of other engines: a name read as a type
// that has a reading itself, a plain decimal, and a sized one.
var ydbReadings = map[string]string{
	"float": "float4", "double": "float8", "datetime": "timestamp(0)", "timestamp": "timestamp(6)",
	"utf8": "text", "string": "bytea", "real": "float", "bignum": "numeric", "cash": "decimal(19,4)",
}

// ydbWideReadings adds the readings of YDB's 64-bit times and its intervals,
// as the provider states them: a Datetime64 keeps whole seconds and a
// Timestamp64 six digits over the range of a DateTime64, and an Interval keeps
// five digits of days where an Interval64 keeps nine.
var ydbWideReadings = map[string]string{
	"datetime": "timestamp(0)", "timestamp": "timestamp(6)", "datetime64": "datetime64(0)", "timestamp64": "datetime64(6)",
	"interval": "interval day(5) to second(6)", "interval64": "interval day(9) to second(6)",
}

var (
	// readEngine is a provider's engine whose provider states ydbReadings, and
	// unreadEngine the same engine without them.
	readEngine   = typechange.Engine{Undescribed: true, Readings: ydbReadings}
	unreadEngine = typechange.Engine{Undescribed: true}
)

// TestEngineReading_HappyPath reads a type by its name's reading: the name
// up to its parentheses or brackets, in any case, with what follows it kept,
// inside a ClickHouse wrapper too, and in place of the name's own parentheses
// where the reading writes some. A reading is read once: real reads float, not
// the float4 that float reads.
func TestEngineReading_HappyPath(t *testing.T) {
	tests := []struct {
		name, typ, want string
	}{
		{"a name in another case", "Float", "float4"},
		{"surrounding space", "  Double ", "float8"},
		{"an array of the name", "Float[]", "float4[]"},
		{"a name inside a wrapper", "Nullable(Float)", "Nullable(float4)"},
		{"a name inside nested wrappers", "Array(Nullable(Datetime))", "Array(Nullable(timestamp(0)))"},
		{"parentheses the reading replaces", "Timestamp(3)", "timestamp(6)"},
		{"parentheses a reading without its own keeps", "Utf8(10)", "text(10)"},
		{"a reading read once", "Real", "float"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readEngine.Reading(test.typ), qt.Equals, test.want)
		})
	}
}

// TestEngineReading_NameOfWords reads a name of several words whole, whether
// parentheses follow its first word or not: a reading of `timestamp with time
// zone` reads both spellings, and keeps the parentheses that follow the first
// word where the reading writes none of its own.
func TestEngineReading_NameOfWords(t *testing.T) {
	engine := typechange.Engine{Undescribed: true, Readings: map[string]string{"timestamp with time zone": "timestamptz", "time with time zone": "timetz(6)"}}
	tests := []struct {
		name, typ, want string
	}{
		{"the words alone", "timestamp with time zone", "timestamptz"},
		{"parentheses after the first word", "timestamp(3) with time zone", "timestamptz(3)"},
		{"another case and spacing", "TIMESTAMP(3)  WITH TIME ZONE", "timestamptz(3)"},
		{"brackets after the words", "timestamp(3) with time zone[]", "timestamptz(3)[]"},
		{"parentheses the reading replaces", "time(3) with time zone", "timetz(6)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(engine.Reading(test.typ), qt.Equals, test.want)
		})
	}
}

// TestEngineReading_AsSpelled returns a type as it is spelled where its name
// has no reading, and every type on an engine that states none.
func TestEngineReading_AsSpelled(t *testing.T) {
	tests := []struct {
		name   string
		engine typechange.Engine
		typ    string
	}{
		{"a name with no reading", readEngine, "Decimal(22,9)"},
		{"a longer name that begins with one that has a reading", readEngine, "Timestamp64"},
		{"a name followed by words the reading does not name", readEngine, "timestamp with time zone"},
		{"a name with parentheses followed by words the reading does not name", readEngine, "timestamp(3) with time zone"},
		{"a name with parentheses and brackets followed by words", readEngine, "timestamp(3) with time zone[]"},
		{"an engine that states no reading", unreadEngine, "Float"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.engine.Reading(test.typ), qt.Equals, test.typ)
		})
	}
}

// TestEngineReadings_ReadAChange reads the changes the readings exist for:
// YDB's Double under Float keeps fewer significant digits, Timestamp under
// Datetime drops the fraction of a second, and Int32 under Utf8 keeps every
// value. Without the readings the first two are a float of a size nothing
// states and two temporal types of one precision, and the third a conversion
// to a name Ptah reads nothing of.
func TestEngineReadings_ReadAChange(t *testing.T) {
	tests := []struct {
		name               string
		held, declared     string
		wantLoss           typechange.Loss
		wantLoses          bool
		wantUnread         bool
		wantUnreadUnstated bool
		wantNarrows        bool
	}{
		{name: "a double under a 32-bit float", held: "Double", declared: "Float",
			wantLoss: typechange.Loss{Kind: typechange.LossSignificantDigits}, wantLoses: true, wantUnreadUnstated: true, wantNarrows: true},
		{name: "a timestamp under a datetime of whole seconds", held: "Timestamp", declared: "Datetime",
			wantLoss: typechange.Loss{Temporal: true, Kind: typechange.LossFraction}, wantLoses: true, wantNarrows: true},
		{name: "an integer under text", held: "Int32", declared: "Utf8", wantUnreadUnstated: true},
		{name: "a float under a double", held: "Float", declared: "Double", wantUnreadUnstated: true},
		{name: "an integer under a name with no reading", held: "Int32", declared: "Json", wantUnread: true, wantUnreadUnstated: true},
		{name: "a plain decimal under an integer", held: "Bignum", declared: "bigint",
			wantLoss: typechange.Loss{Kind: typechange.LossFraction}, wantLoses: true, wantUnreadUnstated: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses, unread := readEngine.Conversion(nil, test.held, test.declared)
			_, unstatedLoses, unstatedUnread := unreadEngine.Conversion(nil, test.held, test.declared)

			c.Assert(loss, qt.Equals, test.wantLoss)
			c.Assert(loses, qt.Equals, test.wantLoses)
			c.Assert(unread, qt.Equals, test.wantUnread)
			c.Assert(readEngine.Narrows(test.held, test.declared), qt.Equals, test.wantNarrows)
			c.Assert(unstatedLoses, qt.IsFalse)
			c.Assert(unstatedUnread, qt.Equals, test.wantUnreadUnstated)
		})
	}
}

// TestEngineReadings_ReadAType reads a type by its reading: YDB's Float as a
// float whose size the reading states, and Utf8 as text, which holds no
// digits. Without the readings neither is a type Ptah reads.
func TestEngineReadings_ReadAType(t *testing.T) {
	tests := []struct {
		name, typ         string
		wantDigits        bool
		wantReadsUnstated bool
	}{
		{name: "a 32-bit float", typ: "Float", wantDigits: true},
		{name: "text", typ: "Utf8"},
		{name: "bytes", typ: "String", wantReadsUnstated: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(readEngine.Reads(test.typ), qt.IsTrue)
			c.Assert(readEngine.HoldsDigits(test.typ), qt.Equals, test.wantDigits)
			c.Assert(unreadEngine.Reads(test.typ), qt.Equals, test.wantReadsUnstated)
		})
	}
}

// TestEngineReadings_Rounds reads Timestamp under Datetime as fewer digits
// after the point through [typechange.Engine.Rounds] as well, so the answer
// does not depend on which method a caller asks.
func TestEngineReadings_Rounds(t *testing.T) {
	c := qt.New(t)
	rounding, rounds := readEngine.Rounds("Timestamp", "Datetime")
	c.Assert(rounds, qt.IsTrue)
	c.Assert(rounding, qt.Equals, typechange.Rounding{Temporal: true})
	_, unstated := unreadEngine.Rounds("Timestamp", "Datetime")
	c.Assert(unstated, qt.IsFalse)
}

// TestEngineReadings_Widens reads a wider decimal than Cash's reading as a
// widening, and Same reads Cash as the decimal its reading names, on an
// engine whose bare types are stated.
func TestEngineReadings_Widens(t *testing.T) {
	c := qt.New(t)
	stated := postgresEngine
	stated.Readings = ydbReadings
	c.Assert(readEngine.Widens("Cash", "decimal(20,4)"), qt.IsTrue)
	c.Assert(unreadEngine.Widens("Cash", "decimal(20,4)"), qt.IsFalse)
	c.Assert(stated.Same("Cash", "numeric(19,4)"), qt.IsTrue)
	c.Assert(postgresEngine.Same("Cash", "numeric(19,4)"), qt.IsFalse)
}

// TestEngineLoses_WideRangeUnderANarrowerOne reads a wide date, datetime or
// interval under a narrower one as a change that stores a value outside the new
// range as another value: YDB reads 1950-01-01 as NULL under Datetime, Timestamp
// or Date, and an Interval64 of 50000 days as NULL under Interval, and
// ClickHouse stores a Date32 of 1950-01-01 as 2129-06-07 under Date. A change
// that also drops the fraction of a second is read as that.
func TestEngineLoses_WideRangeUnderANarrowerOne(t *testing.T) {
	wideEngine := typechange.Engine{Undescribed: true, Readings: ydbWideReadings}
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
		want           typechange.Loss
	}{
		{"a YDB Datetime64 under Datetime", wideEngine, "Datetime64", "Datetime", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a YDB Timestamp64 under Timestamp", wideEngine, "Timestamp64", "Timestamp", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a YDB Date32 under Date", wideEngine, "Date32", "Date", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a YDB Date32 under Datetime", wideEngine, "Date32", "Datetime", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a YDB Interval64 under Interval", wideEngine, "Interval64", "Interval", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a YDB Timestamp64 under Datetime, which drops the fraction", wideEngine, "Timestamp64", "Datetime",
			typechange.Loss{Temporal: true, Kind: typechange.LossFraction}},
		{"a ClickHouse Date32 under Date", clickHouseEngine, "Date32", "Date", typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a ClickHouse DateTime64(0) under DateTime", clickHouseEngine, "DateTime64(0, 'UTC')", "DateTime('UTC')",
			typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a ClickHouse Nullable(Date32) under a Nullable(Date)", clickHouseEngine, "Nullable(Date32)", "Nullable(Date)",
			typechange.Loss{Temporal: true, Kind: typechange.LossRange}},
		{"a ClickHouse array of Date32 under an array of Date", clickHouseEngine, "Array(Date32)", "Array(Date)",
			typechange.Loss{Temporal: true, Kind: typechange.LossRange, Array: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses := test.engine.Loses(test.held, test.declared)

			c.Assert(loses, qt.IsTrue)
			c.Assert(loss, qt.Equals, test.want)
		})
	}
}

// TestEngineLoses_RangeANarrowerTypeHolds reads no loss in a date, datetime or
// interval under one whose range holds it, nor in a narrower range on an
// engine that refuses a value outside it with an error: MySQL's TIMESTAMP and
// SQL Server's datetime refuse a DATETIME or a datetime2 they cannot hold.
func TestEngineLoses_RangeANarrowerTypeHolds(t *testing.T) {
	wideEngine := typechange.Engine{Undescribed: true, Readings: ydbWideReadings}
	tests := []struct {
		name           string
		engine         typechange.Engine
		held, declared string
	}{
		{"a YDB Datetime under Datetime64", wideEngine, "Datetime", "Datetime64"},
		{"a YDB Date under Date32", wideEngine, "Date", "Date32"},
		{"a YDB Interval under Interval64", wideEngine, "Interval", "Interval64"},
		{"a ClickHouse Date32 under DateTime64", clickHouseEngine, "Date32", "DateTime64(0)"},
		{"a MySQL DATETIME under TIMESTAMP", mysqlEngine, "datetime", "TIMESTAMP"},
		{"a SQL Server datetime2(0) under datetime", sqlServerEngine, "datetime2(0)", "datetime"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			loss, loses := test.engine.Loses(test.held, test.declared)

			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}
