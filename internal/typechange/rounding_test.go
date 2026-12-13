package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/typechange"
)

// clickHouseEngine is what ClickHouse's descriptor says: a DateTime keeps no digits, and a
// type that declares no size is not stated.
var clickHouseEngine = typechange.Engine{}

// providerEngine is an engine no descriptor describes, such as an executable
// provider's.
var providerEngine = typechange.Engine{Undescribed: true}

// postgresMoneyEngine is PostgreSQL's descriptor with what money keeps after the point
// under the server's lc_monetary.
var postgresMoneyEngine = typechange.Engine{TimeDigits: 6, Bare: descriptor.BareTypes{
	Stated: true, FloatBits: 53, RealBits: 24, MoneyScale: 2,
}}

// TestEngineRounds_HappyPath holds each change that keeps fewer digits after the point to
// the kind of type it changes. A size one side leaves out is the engine's: a bare datetime
// keeps no digits on MySQL and a bare datetime2 seven on SQL Server.
func TestEngineRounds_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		engine   typechange.Engine
		oldType  string
		newType  string
		temporal bool
	}{
		{"a decimal's scale", mysqlEngine, "decimal(8,3)", "decimal(8,1)", false},
		{"a scale with more digits before the point", mysqlEngine, "decimal(8,3)", "decimal(12,2)", false},
		{"a scale to none", postgresEngine, "numeric(10,2)", "numeric(10)", false},
		{"any number to a size", postgresEngine, "numeric", "numeric(10,2)", false},
		{"a fraction to MySQL's bare decimal", mysqlEngine, "decimal(10,2)", "decimal", false},
		{"a decimal under an integer", mysqlEngine, "decimal(8,3)", "int", false},
		{"a decimal under an unsigned integer", mysqlEngine, "decimal(8,3)", "int unsigned", false},
		{"any number under an integer", postgresEngine, "numeric", "integer", false},
		{"SQL Server's decimal under bigint", sqlServerEngine, "decimal(18,2)", "bigint", false},
		{"Oracle's NUMBER", oracleEngine, "NUMBER(8,3)", "NUMBER(8,1)", false},
		{"SQL Server's money", sqlServerEngine, "money", "decimal(19,2)", false},
		{"PostgreSQL's money under one digit", postgresMoneyEngine, "money", "numeric(12,1)", false},
		{"ClickHouse's named decimal", clickHouseEngine, "Decimal64(4)", "Decimal64(2)", false},
		{"ClickHouse inside Nullable", clickHouseEngine, "Nullable(Decimal(8, 3))", "Nullable(Decimal(8, 1))", false},
		{"ClickHouse's decimal under an integer", clickHouseEngine, "Decimal(8, 3)", "Int32", false},
		{"a provider's bare decimal under an integer", providerEngine, "numeric", "bigint", false},
		{"a provider's bare decimal to a scale", providerEngine, "numeric", "numeric(10,2)", false},

		{"MySQL datetime to a bare datetime", mysqlEngine, "datetime(6)", "datetime", true},
		{"MySQL time", mysqlEngine, "time(6)", "time(3)", true},
		{"MySQL datetime to a timestamp", mysqlEngine, "datetime(6)", "timestamp", true},
		{"PostgreSQL timestamp", postgresEngine, "timestamp(6) without time zone", "timestamp(0)", true},
		{"PostgreSQL bare timestamptz", postgresEngine, "timestamptz", "timestamptz(3)", true},
		{"PostgreSQL timetz", postgresEngine, "time(6) with time zone", "timetz(3)", true},
		{"PostgreSQL interval", postgresEngine, "interval", "interval(0)", true},
		{"PostgreSQL interval fields", postgresEngine, "interval day to second(6)", "interval day to second(2)", true},
		{"PostgreSQL interval to whole hours", postgresEngine, "interval", "interval hour", true},
		{"PostgreSQL interval of whole seconds to days", postgresEngine, "interval(0)", "interval day", true},
		{"PostgreSQL interval to whole seconds", postgresEngine, "interval minute to second(6)", "interval minute to second(0)", true},
		{"SQL Server bare datetime2", sqlServerEngine, "datetime2", "datetime2(3)", true},
		{"SQL Server datetime2 under datetime", sqlServerEngine, "datetime2(7)", "datetime", true},
		{"SQL Server milliseconds under datetime", sqlServerEngine, "datetime2(3)", "datetime", true},
		{"SQL Server datetimeoffset", sqlServerEngine, "datetimeoffset(7)", "datetimeoffset(0)", true},
		{"SQL Server time", sqlServerEngine, "time(7)", "time(0)", true},
		{"SQL Server datetime to datetime2(0)", sqlServerEngine, "datetime", "datetime2(0)", true},
		{"SQL Server smalldatetime keeps whole minutes", sqlServerEngine, "datetime2(0)", "smalldatetime", true},
		{"ClickHouse DateTime64", clickHouseEngine, "DateTime64(6)", "DateTime64(3)", true},
		{"ClickHouse DateTime64 to DateTime", clickHouseEngine, "DateTime64(3)", "DateTime", true},
		{"ClickHouse bare DateTime64", clickHouseEngine, "DateTime64", "DateTime64(1)", true},
		{"Oracle timestamp", oracleEngine, "TIMESTAMP(6)", "TIMESTAMP(0)", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, rounds := test.engine.Rounds(test.oldType, test.newType)

			c.Assert(rounds, qt.IsTrue)
			c.Assert(got, qt.Equals, typechange.Rounding{Temporal: test.temporal})
		})
	}
}

// TestEngineRounds_FailurePath holds the changes that keep every digit after the point, and
// those that lose more than digits or that the types alone cannot answer.
func TestEngineRounds_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		engine  typechange.Engine
		oldType string
		newType string
	}{
		{"a higher scale", mysqlEngine, "decimal(8,1)", "decimal(8,3)"},
		{"the same scale with fewer digits before the point", mysqlEngine, "decimal(8,3)", "decimal(6,3)"},
		{"the same scale", mysqlEngine, "decimal(8,2)", "DECIMAL(10,2)"},
		{"a size to any number", postgresEngine, "numeric(10,2)", "numeric"},
		{"an engine that states nothing of a bare decimal", typechange.Engine{}, "decimal", "decimal(10,2)"},
		{"a scale to a provider's bare decimal", providerEngine, "numeric(10,2)", "numeric"},
		{"a float under a decimal", mysqlEngine, "double", "decimal(8,1)"},
		{"a decimal under a float", mysqlEngine, "decimal(8,3)", "double"},
		{"a whole decimal under an integer", mysqlEngine, "decimal(8,0)", "int"},
		{"MySQL's bare decimal under an integer", mysqlEngine, "decimal", "bigint"},
		{"PostgreSQL's money under its own digits", postgresMoneyEngine, "money", "numeric(12,3)"},
		{"an array of decimals", postgresEngine, "numeric(8,3)[]", "numeric(8,1)[]"},

		{"a higher precision", mysqlEngine, "datetime(0)", "datetime(6)"},
		{"the same precision respelled", postgresEngine, "timestamp(6) without time zone", "timestamp"},
		{"PostgreSQL bare timestamp to a precision of six", postgresEngine, "timestamp", "timestamp(6)"},
		{"a timestamp under a date loses more than digits", mysqlEngine, "datetime(6)", "date"},
		{"a timestamp under a time loses more than digits", postgresEngine, "timestamp(6)", "time(0)"},
		{"an array of timestamps", postgresEngine, "timestamp(6)[]", "timestamp(0)[]"},
		{"PostgreSQL interval to a finer field", postgresEngine, "interval hour", "interval"},
		{"SQL Server datetime to datetime2(3)", sqlServerEngine, "datetime", "datetime2(3)"},
		{"SQL Server hundredths under datetime", sqlServerEngine, "datetime2(2)", "datetime"},
		{"a string", mysqlEngine, "varchar(10)", "varchar(3)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, rounds := test.engine.Rounds(test.oldType, test.newType)

			c.Assert(rounds, qt.IsFalse)
			c.Assert(got, qt.Equals, typechange.Rounding{})
		})
	}
}

// TestEngineLoses_HappyPath holds the one recognition of a change that alters a
// stored value to each of its kinds: fewer digits after the point, fewer
// significant digits, the time of day, a time zone removed even where the
// digits stay, a float under a fixed scale, the date, and a value outside the
// new type's range. An array is read by its elements, on every kind.
func TestEngineLoses_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		engine  typechange.Engine
		oldType string
		newType string
		want    typechange.Loss
	}{
		{"a decimal's scale", postgresEngine, "numeric(8,3)", "numeric(8,1)", typechange.Loss{Kind: typechange.LossFraction}},
		{"a decimal under an integer", postgresEngine, "numeric(8,3)", "integer", typechange.Loss{Kind: typechange.LossFraction}},
		{"fewer fractional-second digits", postgresEngine, "timestamp(6)", "timestamp(0)",
			typechange.Loss{Temporal: true, Kind: typechange.LossFraction}},
		{"a zone removed with the digits kept", postgresEngine, "timestamptz(6)", "timestamp(6)",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone}},
		{"an offset removed", postgresEngine, "timetz", "time", typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone}},
		{"a zone and the time of day removed", postgresEngine, "timestamptz", "date",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone}},
		{"an offset and the time of day removed", sqlServerEngine, "datetimeoffset(7)", "date",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone}},

		{"a decimal under double precision", postgresEngine, "numeric(20,9)", "double precision",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"any number under float8", postgresEngine, "numeric", "float8", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"a decimal under real", postgresEngine, "numeric(8,3)", "real", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"bigint under double precision", postgresEngine, "bigint", "double precision",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"an integer under float4", postgresEngine, "integer", "float4", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"double precision under real", postgresEngine, "double precision", "real",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"MySQL's bare FLOAT is four bytes", mysqlEngine, "decimal(8,3)", "float", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"MySQL's bigint unsigned under double", mysqlEngine, "bigint unsigned", "double",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"SQL Server's money under float", sqlServerEngine, "money", "float", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"SQL Server's bigint under real", sqlServerEngine, "bigint", "real", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"ClickHouse's decimal under Float64", clickHouseEngine, "Decimal(20, 9)", "Float64",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"ClickHouse's Int64 under Float64", clickHouseEngine, "Int64", "Float64", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"ClickHouse's Int32 under Float32", clickHouseEngine, "Int32", "Float32", typechange.Loss{Kind: typechange.LossSignificantDigits}},
		{"a provider's bare decimal under float8", providerEngine, "numeric", "float8", typechange.Loss{Kind: typechange.LossSignificantDigits}},

		{"a double under a decimal", postgresEngine, "double precision", "numeric(20,9)", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"a double under a decimal of any size", postgresEngine, "float8", "numeric", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"real under an integer", postgresEngine, "real", "integer", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"MySQL's double under a decimal", mysqlEngine, "double", "decimal(20,9)", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"MySQL's float under an unsigned integer", mysqlEngine, "float", "int unsigned",
			typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"SQL Server's float under a decimal", sqlServerEngine, "float", "decimal(20,9)", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"SQL Server's real under money", sqlServerEngine, "real", "money", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"ClickHouse's Float64 under a decimal", clickHouseEngine, "Float64", "Decimal(20, 9)",
			typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"ClickHouse's Float32 under Int64", clickHouseEngine, "Float32", "Int64", typechange.Loss{Kind: typechange.LossFixedPoint}},
		{"ClickHouse's nullable Float64 under a nullable decimal", clickHouseEngine, "Nullable(Float64)", "Nullable(Decimal(20, 9))",
			typechange.Loss{Kind: typechange.LossFixedPoint}},

		{"a timestamp under a date", postgresEngine, "timestamp(6) without time zone", "date",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay}},
		{"MySQL's datetime under a date", mysqlEngine, "datetime(6)", "date", typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay}},
		{"MySQL's timestamp under a date", mysqlEngine, "timestamp", "date", typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay}},
		{"SQL Server's smalldatetime under a date", sqlServerEngine, "smalldatetime", "date",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay}},
		{"ClickHouse's DateTime64 under Date32", clickHouseEngine, "DateTime64(6)", "Date32",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay}},

		{"an array of decimals with a lower scale", postgresEngine, "numeric(8,3)[]", "numeric(8,1)[]",
			typechange.Loss{Kind: typechange.LossFraction, Array: true}},
		{"an array of timestamps with fewer digits", postgresEngine, "timestamp(6) without time zone[]", "timestamp(0)[]",
			typechange.Loss{Temporal: true, Kind: typechange.LossFraction, Array: true}},
		{"an array whose zone goes", postgresEngine, "timestamp with time zone[]", "timestamp[]",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone, Array: true}},
		{"an array of decimals under double precision", postgresEngine, "numeric[]", "double precision[]",
			typechange.Loss{Kind: typechange.LossSignificantDigits, Array: true}},
		{"an array of timestamps under dates", postgresEngine, "timestamp[]", "date[]",
			typechange.Loss{Temporal: true, Kind: typechange.LossTimeOfDay, Array: true}},
		{"an array of doubles under decimals", postgresEngine, "double precision[]", "numeric(20,9)[]",
			typechange.Loss{Kind: typechange.LossFixedPoint, Array: true}},
		{"a ClickHouse array of decimals", clickHouseEngine, "Array(Decimal(8, 3))", "Array(Decimal(8, 1))",
			typechange.Loss{Kind: typechange.LossFraction, Array: true}},
		{"a ClickHouse array of arrays of decimals", clickHouseEngine, "Array(Array(Decimal(8, 3)))", "Array(Array(Decimal(8, 1)))",
			typechange.Loss{Kind: typechange.LossFraction, Array: true}},
		{"a ClickHouse array of arrays of Nullable DateTime64", clickHouseEngine,
			"Array(Array(Nullable(DateTime64(6))))", "Array(Array(Nullable(DateTime64(3))))",
			typechange.Loss{Temporal: true, Kind: typechange.LossFraction, Array: true}},
		{"ClickHouse's Float32 under BFloat16", clickHouseEngine, "Float32", "BFloat16",
			typechange.Loss{Kind: typechange.LossSignificantDigits}},

		{"the values of a ClickHouse map", clickHouseEngine, "Map(String, Decimal(8, 3))", "Map(String, Decimal(8, 1))",
			typechange.Loss{Kind: typechange.LossFraction, Composite: "map"}},
		{"an element of a ClickHouse Nested", clickHouseEngine, "Nested(a Decimal(8, 3), b String)", "Nested(a Decimal(8, 1), b String)",
			typechange.Loss{Kind: typechange.LossFraction, Array: true, Composite: "tuple"}},
		{"the Nullable values of a ClickHouse map", clickHouseEngine, "Map(String, Nullable(Decimal(8, 3)))",
			"Map(String, Nullable(Decimal(8, 1)))", typechange.Loss{Kind: typechange.LossFraction, Composite: "map"}},
		{"the keys of a ClickHouse map", clickHouseEngine, "Map(DateTime64(6), String)", "Map(DateTime64(3), String)",
			typechange.Loss{Temporal: true, Kind: typechange.LossFraction, Composite: "map"}},
		{"an element of a ClickHouse tuple", clickHouseEngine, "Tuple(Decimal(8, 3), String)", "Tuple(Decimal(8, 1), String)",
			typechange.Loss{Kind: typechange.LossFraction, Composite: "tuple"}},
		{"a named element of a ClickHouse tuple", clickHouseEngine, "Tuple(a String, b Decimal(20, 9))",
			"Tuple(a String, b Float64)", typechange.Loss{Kind: typechange.LossSignificantDigits, Composite: "tuple"}},
		{"a ClickHouse tuple's elements reordered, paired by name", clickHouseEngine, "Tuple(a Decimal(8, 3), b Decimal(8, 1))",
			"Tuple(b Decimal(8, 3), a Decimal(8, 1))", typechange.Loss{Kind: typechange.LossFraction, Composite: "tuple"}},
		{"a ClickHouse tuple of other names, paired by position", clickHouseEngine, "Tuple(a Decimal(8, 3))",
			"Tuple(b Decimal(8, 1))", typechange.Loss{Kind: typechange.LossFraction, Composite: "tuple"}},
		{"an array in a ClickHouse tuple", clickHouseEngine, "Tuple(Array(Decimal(8, 3)))", "Tuple(Array(Decimal(8, 1)))",
			typechange.Loss{Kind: typechange.LossFraction, Array: true, Composite: "tuple"}},
		{"a map in a ClickHouse array", clickHouseEngine, "Array(Map(String, Decimal(8, 3)))",
			"Array(Map(String, Decimal(8, 1)))", typechange.Loss{Kind: typechange.LossFraction, Array: true, Composite: "map"}},
		{"a map in a ClickHouse tuple is named by the tuple", clickHouseEngine, "Tuple(Map(String, Decimal(8, 3)))",
			"Tuple(Map(String, Decimal(8, 1)))", typechange.Loss{Kind: typechange.LossFraction, Composite: "tuple"}},
		{"a type of a ClickHouse variant", clickHouseEngine, "Variant(Decimal(8, 3), String)", "Variant(Decimal(8, 1), String)",
			typechange.Loss{Kind: typechange.LossFraction, Composite: "variant"}},

		{"a timestamp under a time", postgresEngine, "timestamp(6) without time zone", "time(6)",
			typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"a zoned timestamp under a zoned time", postgresEngine, "timestamp with time zone", "timetz",
			typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"MySQL's datetime under a time", mysqlEngine, "datetime(6)", "time(6)", typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"MySQL's date under a time", mysqlEngine, "date", "time", typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"SQL Server's datetime2 under a time", sqlServerEngine, "datetime2(7)", "time(7)",
			typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"ClickHouse's DateTime under Time", clickHouseEngine, "DateTime", "Time", typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"ClickHouse's DateTime64 under Time64", clickHouseEngine, "DateTime64(3)", "Time64(3)",
			typechange.Loss{Temporal: true, Kind: typechange.LossDate}},
		{"an array of timestamps under times", postgresEngine, "timestamp[]", "time[]",
			typechange.Loss{Temporal: true, Kind: typechange.LossDate, Array: true}},

		{"ClickHouse's Int64 under Int8", clickHouseEngine, "Int64", "Int8", typechange.Loss{Kind: typechange.LossRange}},
		{"ClickHouse's Int64 under UInt64", clickHouseEngine, "Int64", "UInt64", typechange.Loss{Kind: typechange.LossRange}},
		{"ClickHouse's UInt64 under Int64", clickHouseEngine, "UInt64", "Int64", typechange.Loss{Kind: typechange.LossRange}},
		{"YDB's Uint64 under Uint32", providerEngine, "Uint64", "Uint32", typechange.Loss{Kind: typechange.LossRange}},
		{"YDB's Int64 under Uint64", providerEngine, "Int64", "Uint64", typechange.Loss{Kind: typechange.LossRange}},
		{"YDB's Uint8 under Int8", providerEngine, "Uint8", "Int8", typechange.Loss{Kind: typechange.LossRange}},
		{"ClickHouse's Nullable Int32 under Nullable UInt64", clickHouseEngine, "Nullable(Int32)", "Nullable(UInt64)",
			typechange.Loss{Kind: typechange.LossRange}},
		{"a ClickHouse array of Int64 under Int8", clickHouseEngine, "Array(Int64)", "Array(Int8)",
			typechange.Loss{Kind: typechange.LossRange, Array: true}},
		{"a ClickHouse tuple of Int64 under Int8", clickHouseEngine, "Tuple(Int64, String)", "Tuple(Int8, String)",
			typechange.Loss{Kind: typechange.LossRange, Composite: "tuple"}},
		{"SQL Server's int under bit", sqlServerEngine, "int", "bit", typechange.Loss{Kind: typechange.LossRange}},
		{"SQL Server's decimal under bit", sqlServerEngine, "decimal(8,3)", "bit", typechange.Loss{Kind: typechange.LossRange}},
		{"SQL Server's nvarchar under varchar", sqlServerEngine, "NVARCHAR(20)", "varchar(20)", typechange.Loss{Kind: typechange.LossCharacters}},
		{"SQL Server's nchar under char", sqlServerEngine, "nchar(5)", "char(5)", typechange.Loss{Kind: typechange.LossCharacters}},
		{"SQL Server's nvarchar(max) under text", sqlServerEngine, "nvarchar(max)", "text", typechange.Loss{Kind: typechange.LossCharacters}},
		{"SQL Server's datetime under varchar", sqlServerEngine, "datetime", "varchar(34)", typechange.Loss{Kind: typechange.LossTimeText}},
		{"SQL Server's smalldatetime under char", sqlServerEngine, "SMALLDATETIME", "char(25)", typechange.Loss{Kind: typechange.LossTimeText}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			loss, loses := test.engine.Loses(test.oldType, test.newType)
			c.Assert(loses, qt.IsTrue)
			c.Assert(loss, qt.Equals, test.want)
		})
	}
}

// TestEngineLoses_FailurePath leaves out each change that keeps every value it
// holds, and the zero Loss with it. A float keeps every value of a decimal of no
// more digits than its mantissa holds exactly, and of an integer no wider than
// it; an array under its element, or the reverse, is no change of an element.
func TestEngineLoses_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		engine  typechange.Engine
		oldType string
		newType string
	}{
		{"a wider scale", postgresEngine, "numeric(8,1)", "numeric(8,3)"},
		{"SQL Server's varchar under nvarchar", sqlServerEngine, "varchar(20)", "nvarchar(20)"},
		{"SQL Server's nvarchar under a longer nvarchar", sqlServerEngine, "nvarchar(20)", "nvarchar(40)"},
		{"nvarchar under varchar where the engine holds no code page", postgresEngine, "nvarchar(20)", "varchar(20)"},
		{"SQL Server's datetime under nvarchar", sqlServerEngine, "datetime", "nvarchar(25)"},
		{"a datetime under varchar where the engine holds no code page", postgresEngine, "datetime", "varchar(34)"},
		{"an array of arrays under an array", clickHouseEngine, "Array(Array(Decimal(8, 3)))", "Array(Decimal(8, 1))"},
		{"more fractional-second digits", postgresEngine, "timestamp(0)", "timestamp(6)"},
		{"a zone added", postgresEngine, "timestamp", "timestamptz"},
		{"an unrelated type", postgresEngine, "text", "varchar(10)"},
		{"fifteen digits under double precision", postgresEngine, "numeric(15,2)", "double precision"},
		{"six digits under real", postgresEngine, "numeric(6,3)", "real"},
		{"an integer under double precision", postgresEngine, "integer", "double precision"},
		{"smallint under real", postgresEngine, "smallint", "real"},
		{"real under double precision", postgresEngine, "real", "double precision"},
		{"MySQL's REAL is eight bytes", mysqlEngine, "int", "real"},
		{"an integer under a decimal", postgresEngine, "integer", "numeric(12,2)"},
		{"a float under text", postgresEngine, "double precision", "text"},
		{"a date under a timestamp", postgresEngine, "date", "timestamp"},
		{"a time under a date", postgresEngine, "time", "date"},
		{"an array under its element", postgresEngine, "numeric(8,3)[]", "numeric(8,1)"},
		{"an element under an array", postgresEngine, "timestamptz", "timestamp[]"},
		{"an array that keeps its digits", postgresEngine, "numeric(8,1)[]", "numeric(8,3)[]"},
		{"BFloat16 under Float32", clickHouseEngine, "BFloat16", "Float32"},
		{"a ClickHouse map whose values keep their digits", clickHouseEngine, "Map(String, Decimal(8, 1))",
			"Map(String, Decimal(8, 3))"},
		{"a ClickHouse tuple of more elements", clickHouseEngine, "Tuple(Decimal(8, 3))", "Tuple(Decimal(8, 1), String)"},
		{"a ClickHouse tuple's elements reordered by name, each keeping its type", clickHouseEngine,
			"Tuple(a Decimal(8, 3), b Decimal(8, 1))", "Tuple(b Decimal(8, 1), a Decimal(8, 3))"},
		{"a ClickHouse tuple sharing one name of two", clickHouseEngine, "Tuple(a Decimal(8, 3), b Decimal(8, 3))",
			"Tuple(a Decimal(8, 3), c Decimal(8, 1))"},
		{"a ClickHouse tuple under a map", clickHouseEngine, "Tuple(String, Decimal(8, 3))", "Map(String, Decimal(8, 1))"},
		{"a ClickHouse variant extended", clickHouseEngine, "Variant(Decimal(8, 3), String)",
			"Variant(Decimal(8, 3), String, Int64)"},
		{"a time under a timestamp", postgresEngine, "time", "timestamp"},
		{"ClickHouse's Int8 under Int64", clickHouseEngine, "Int8", "Int64"},
		{"YDB's Uint32 under Uint64", providerEngine, "Uint32", "Uint64"},
		{"YDB's Uint32 under Int64", providerEngine, "Uint32", "Int64"},
		{"PostgreSQL's int8 under int4, whose server refuses a value out of range", providerEngine, "int8", "int4"},
		{"ClickHouse's UInt32 under Int64", clickHouseEngine, "UInt32", "Int64"},
		{"PostgreSQL's bigint under integer, which the server refuses out of range", postgresEngine, "bigint", "integer"},
		{"MySQL's int under bit, which the server refuses out of range", mysqlEngine, "int", "bit"},
		{"SQL Server's bit under int", sqlServerEngine, "bit", "int"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			loss, loses := test.engine.Loses(test.oldType, test.newType)
			c.Assert(loses, qt.IsFalse)
			c.Assert(loss, qt.Equals, typechange.Loss{})
		})
	}
}

// TestEngineReads_HappyPath places each type this package reads the values of,
// and says whether it holds digits a type change can round or cut.
func TestEngineReads_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		engine typechange.Engine
		typ    string
		digits bool
	}{
		{"a decimal", postgresEngine, "numeric(8,3)", true},
		{"an unsized decimal", postgresEngine, "numeric", true},
		{"an integer", postgresEngine, "integer", true},
		{"double precision", postgresEngine, "double precision", true},
		{"a timestamp with a zone", postgresEngine, "timestamp(3) with time zone", true},
		{"an interval", postgresEngine, "interval hour", true},
		{"a date", postgresEngine, "date", true},
		{"an array of decimals", postgresEngine, "numeric(8,1)[]", true},
		{"text", postgresEngine, "text", false},
		{"a sized string", postgresEngine, "varchar(10)", false},
		{"bytes", postgresEngine, "bytea", false},
		{"bits", postgresEngine, "bit(8)", false},
		{"MySQL's unsigned integer", mysqlEngine, "int unsigned", true},
		{"MySQL's bare FLOAT", mysqlEngine, "float", true},
		{"MySQL's enum", mysqlEngine, "enum('a','b')", false},
		{"SQL Server's money", sqlServerEngine, "money", true},
		{"SQL Server's datetimeoffset", sqlServerEngine, "datetimeoffset(7)", true},
		{"ClickHouse's Nullable decimal", clickHouseEngine, "Nullable(Decimal(8, 3))", true},
		{"ClickHouse's LowCardinality string", clickHouseEngine, "LowCardinality(String)", false},
		{"ClickHouse's BFloat16", clickHouseEngine, "BFloat16", true},
		{"ClickHouse's UInt64", clickHouseEngine, "UInt64", true},
		{"ClickHouse's DateTime64 with a zone", clickHouseEngine, "DateTime64(3, 'UTC')", true},
		{"ClickHouse's map of decimals", clickHouseEngine, "Map(String, Decimal(8, 3))", true},
		{"ClickHouse's tuple of strings", clickHouseEngine, "Tuple(a String, b FixedString(8))", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.engine.Reads(test.typ), qt.IsTrue)
			c.Assert(test.engine.HoldsDigits(test.typ), qt.Equals, test.digits)
		})
	}
}

// TestEngineReads_FailurePath reads no values of a type this package has no
// rule for, so a change from or to one is not taken for a change that keeps
// every value: a boolean, a float of a size the engine does not state, a type
// ClickHouse holds values of any type in, a composite with such an element,
// which still holds digits where another element does, and MySQL's float of
// digits, which no CAST reads.
func TestEngineReads_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		engine typechange.Engine
		typ    string
		digits bool
	}{
		{"a boolean", postgresEngine, "boolean", false},
		{"a JSON type", postgresEngine, "jsonb", false},
		{"a domain", postgresEngine, "price", false},
		{"a float whose size the engine does not state", typechange.Engine{}, "float", false},
		{"ClickHouse's Dynamic", clickHouseEngine, "Dynamic", false},
		{"ClickHouse's Bool", clickHouseEngine, "Bool", false},
		{"a ClickHouse tuple with a Dynamic element", clickHouseEngine, "Tuple(Decimal(8, 3), Dynamic)", true},
		{"MySQL's DOUBLE of digits", mysqlEngine, "DOUBLE(10,2)", true},
		{"MySQL's FLOAT of digits", mysqlEngine, "float(10, 2)", true},
		{"MySQL's REAL of digits", mysqlEngine, "REAL(10,2)", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.engine.Reads(test.typ), qt.IsFalse)
			c.Assert(test.engine.HoldsDigits(test.typ), qt.Equals, test.digits)
		})
	}
}
