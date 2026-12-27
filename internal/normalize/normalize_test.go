package normalize_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/normalize"
)

func TestType(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		// VARCHAR variations
		{"varchar lowercase", "varchar", "varchar"},
		{"varchar uppercase", "VARCHAR", "varchar"},
		{"varchar with size", "VARCHAR(255)", "varchar"},
		{"varchar with small size", "varchar(100)", "varchar"},
		{"varchar2 oracle style", "VARCHAR2", "varchar"},
		{"varchar2 with size", "VARCHAR2(4000)", "varchar"},

		// TEXT variations
		{"text lowercase", "text", "text"},
		{"text uppercase", "TEXT", "text"},
		{"longtext mysql", "LONGTEXT", "longtext"},
		{"mediumtext mysql", "MEDIUMTEXT", "mediumtext"},
		{"tinytext mysql", "TINYTEXT", "tinytext"},

		// Integer variations
		{"int lowercase", "int", "integer"},
		{"int uppercase", "INT", "integer"},
		{"integer full", "INTEGER", "integer"},
		{"bigint", "BIGINT", "integer"},
		{"smallint", "SMALLINT", "integer"},
		{"mediumint mysql", "MEDIUMINT", "integer"},

		// SERIAL types (PostgreSQL auto-increment)
		{"serial lowercase", "serial", "integer"},
		{"serial uppercase", "SERIAL", "integer"},
		{"bigserial", "BIGSERIAL", "integer"},

		// Boolean variations
		{"bool lowercase", "bool", "boolean"},
		{"bool uppercase", "BOOL", "boolean"},
		{"boolean full", "BOOLEAN", "boolean"},
		{"tinyint mysql boolean", "TINYINT", "boolean"},
		{"tinyint with size", "TINYINT(1)", "boolean"},

		// Timestamp variations
		{"timestamp lowercase", "timestamp", "timestamp"},
		{"timestamp uppercase", "TIMESTAMP", "timestamp"},
		{"timestamp with timezone", "TIMESTAMP WITH TIME ZONE", "timestamptz"},
		{"timestamp without timezone", "TIMESTAMP WITHOUT TIME ZONE", "timestamp"},

		// Decimal variations
		{"decimal lowercase", "decimal", "decimal"},
		{"decimal uppercase", "DECIMAL", "decimal"},
		{"decimal with precision", "DECIMAL(10,2)", "decimal"},
		{"numeric", "NUMERIC", "decimal"},
		{"numeric with precision", "NUMERIC(5,2)", "decimal"},

		// PostgreSQL's own float names, folded to the spelling the renderer
		// writes. The two fold SEPARATELY: an 8-byte column narrowed to 4
		// loses precision, and one token for both would call that no change.
		{"float8 catalog name", "float8", "double precision"},
		{"float8 schema-qualified", "pg_catalog.float8", "double precision"},
		{"double precision as written", "DOUBLE PRECISION", "double precision"},
		{"float4 catalog name", "float4", "real"},
		{"real as written", "REAL", "real"},
		// An array is not its element type. Folding these would make a live
		// scalar equal to a desired array -- a change reported as none.
		{"float8 array", "float8[]", "double precision[]"},
		{"float4 array", "float4[]", "real[]"},
		// A range over float8 is not a float8, and PostgreSQL has both. A
		// substring rule would fold this one and compare a range column equal
		// to a double column.
		{"float8 range", "float8range", "float8range"},
		{"float8 multirange", "float8multirange", "float8multirange"},
		// A bare `float` is NOT folded: it means double precision on
		// PostgreSQL and four bytes on MySQL, so no cross-dialect rule for it
		// is right on both.
		{"bare float", "FLOAT", "float"},

		// PostgreSQL's internal names for four more types, folded onto the
		// spelling a document carries. The size is KEPT, unlike the varchar
		// arm: a `bit varying` width change is invisible to typechange, so
		// folding it away here would answer "no change" to a real narrowing.
		{"bpchar as the catalog spells it", "bpchar", "char"},
		{"bpchar with a width", "bpchar(8)", "char(8)"},
		{"char as a document spells it", "CHAR(8)", "char(8)"},
		{"character as information_schema spells it", "character(8)", "char(8)"},
		{"time as the catalog spells it", "time", "time"},
		{"time as a document spells it", "TIME WITHOUT TIME ZONE", "time"},
		{"timetz as the catalog spells it", "timetz", "timetz"},
		{"timetz as a document spells it", "time with time zone", "timetz"},
		{"varbit as the catalog spells it", "varbit(8)", "bit varying(8)"},
		{"bit varying as a document spells it", "BIT VARYING(8)", "bit varying(8)"},
		{"bit keeps its own width", "bit(4)", "bit(4)"},
		// A zoned time and an unzoned one are different types, and one token
		// for both would report a change between them as no change.
		{"the two time types do not fold together", "time", "time"},
		// An array is not its element type.
		{"a char array", "bpchar(8)[]", "char(8)[]"},
		{"a bit array", "varbit(8)[]", "bit varying(8)[]"},
		// A timestamp is not a time: the timestamp arm still wins.
		{"timestamp without time zone", "timestamp without time zone", "timestamp"},
		{"timestamp with time zone", "TIMESTAMP WITH TIME ZONE", "timestamptz"},

		// Unrecognized types (should return as-is, lowercased)
		{"enum type", "ENUM('a','b','c')", "enum('a','b','c')"},
		{"json type", "JSON", "json"},
		{"uuid type", "UUID", "uuid"},
		{"custom type", "MyCustomType", "mycustomtype"},

		// Edge cases
		{"empty string", "", ""},
		{"mixed case complex", "VarChar(255)", "varchar"},
		{"multiple keywords", "UNSIGNED BIGINT", "integer unsigned"},
		{"the width of an unsigned integer", "int(10) unsigned", "integer unsigned"},
		{"zerofill implies unsigned", "int(10) unsigned zerofill", "integer unsigned"},
		{"an unsigned decimal", "decimal(10,2) unsigned", "decimal unsigned"},
		{"timestamptz as PostgreSQL spells it", "timestamptz", "timestamptz"},
		{"a zone behind a precision", "TIMESTAMP(6) WITH TIME ZONE", "timestamptz"},
		{"a local zone is an instant of its own", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "timestamp with local time zone"},
		{"a local zone is distinct", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "timestamp with local time zone"},
		{"a precision", "timestamp(3)", "timestamp"},
		{"an interval is no integer", "interval", "interval"},
		{"an interval with a precision", "interval(3)", "interval"},
		{"a point is no integer", "point", "point"},
		{"a range is not its bound", "int4range", "int4range"},
		{"citext is no text", "citext", "citext"},
		{"a name holding a type's name", "paint_kind", "paint_kind"},
		{"an int array", "int[]", "integer[]"},
		{"the catalog's spelling of it", "integer[]", "integer[]"},
		{"its element name", "int4[]", "integer[]"},
		{"a bound is not kept", "int[3]", "integer[]"},
		{"nor are dimensions", "int[][]", "integer[]"},
		{"the standard's spelling", "INT ARRAY", "integer[]"},
		{"the standard's spelling with a bound", "int ARRAY[4]", "integer[]"},
		{"a text array", "text[]", "text[]"},
		{"a boolean array", "boolean[]", "boolean[]"},
		{"a timestamp array", "timestamp[]", "timestamp[]"},
		{"a timestamptz array", "timestamp with time zone[]", "timestamptz[]"},
		{"a decimal array", "numeric(7,2)[]", "decimal[]"},
		{"a varchar array", "character varying(10)[]", "varchar[]"},
		{"an enum array", "status[]", "status[]"},
		{"partial match", "varchar_custom", "varchar_custom"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := normalize.Type(tt.input)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestDefaultValue(t *testing.T) {
	tests := []struct {
		name         string
		defaultValue string
		typeName     string
		expected     string
	}{
		// Empty and NULL handling
		{"empty string", "", "varchar", ""},
		{"null uppercase", "NULL", "varchar", ""},
		{"null lowercase", "null", "varchar", ""},
		{"null mixed case", "Null", "varchar", ""},

		// Quote removal
		{"single quotes", "'hello'", "varchar", "hello"},
		{"double quotes", "\"world\"", "varchar", "world"},
		{"single quotes with spaces", "' hello world '", "varchar", " hello world "},
		{"double quotes with spaces", "\" test value \"", "varchar", " test value "},
		// A single-quoted literal loses its own quotes alone (stokaro/ptah#7733).
		{"a literal of two double quotes", "'\"\"'", "varchar", "\"\""},
		{"a literal of a quoted word", "'\"new\"'", "varchar", "\"new\""},
		{"an empty literal", "''", "varchar", ""},
		{"no quotes", "plain_value", "varchar", "plain_value"},

		// Boolean normalization for boolean types
		{"boolean true string", "true", "boolean", "true"},
		{"boolean false string", "false", "boolean", "false"},
		{"boolean one", "1", "boolean", "true"},
		{"boolean zero", "0", "boolean", "false"},
		{"boolean TRUE uppercase", "TRUE", "boolean", "true"},
		{"boolean FALSE uppercase", "FALSE", "boolean", "false"},
		{"boolean quoted true", "'true'", "boolean", "true"},
		{"boolean quoted one", "'1'", "boolean", "true"},
		{"boolean quoted zero", "\"0\"", "boolean", "false"},

		// Boolean values for non-boolean types (should not be normalized)
		{"one for integer", "1", "integer", "1"},
		{"zero for varchar", "0", "varchar", "0"},
		{"true for text", "true", "text", "true"},

		// Complex cases
		{"quoted null", "'NULL'", "varchar", "NULL"},
		{"double quoted null", "\"NULL\"", "varchar", "NULL"},
		{"nested quotes", "\"'value'\"", "varchar", "value"},
		{"special characters", "'special@#$%'", "varchar", "special@#$%"},
		{"decimal scale-only zeros", "0.0000", "decimal", "0"},
		{"decimal trailing zeros", "123.4500", "decimal", "123.45"},
		{"decimal leading zeros", "00123.4500", "decimal", "123.45"},
		{"negative decimal trailing zeros", "-00123.4500", "decimal", "-123.45"},
		{"timestamp current timestamp lowercase", "current_timestamp()", "timestamp", "CURRENT_TIMESTAMP"},
		{"a zoned timestamp's current timestamp", "current_timestamp()", "timestamptz", "CURRENT_TIMESTAMP"},
		{"timestamp current timestamp uppercase", "CURRENT_TIMESTAMP", "timestamp", "CURRENT_TIMESTAMP"},
		{"timestamp current timestamp without type", "CURRENT_TIMESTAMP()", "", "CURRENT_TIMESTAMP"},

		// Sequence-backed defaults: the introspected ::regclass form must
		// normalize to the declared nextval('seq') form (issue #675).
		{"nextval declared", "nextval('order_number_seq')", "integer", "nextval('order_number_seq')"},
		{"nextval regclass cast", "nextval('order_number_seq'::regclass)", "integer", "nextval('order_number_seq')"},
		{"nextval quoted regclass cast", "nextval('order_number_seq'::\"regclass\")", "integer", "nextval('order_number_seq')"},
		{"nextval pg_catalog regclass cast", "nextval('order_number_seq'::pg_catalog.regclass)", "integer", "nextval('order_number_seq')"},
		// A schema-qualified sequence name is preserved (not collapsed), so a
		// genuine cross-schema default is not masked.
		{"nextval schema qualified preserved", "nextval('app.order_number_seq'::regclass)", "integer", "nextval('app.order_number_seq')"},
		// A dotted, quoted sequence name must not be corrupted.
		{"nextval dotted quoted name", "nextval('\"my.seq\"'::regclass)", "integer", "nextval('\"my.seq\"')"},

		// Edge cases for boolean normalization
		{"unrecognized boolean value", "maybe", "boolean", "maybe"},
		{"numeric string for boolean", "123", "boolean", "123"},
		{"empty boolean", "", "boolean", ""},

		// Additional quote scenarios
		{"only single quote", "'", "varchar", ""},
		{"only double quote", "\"", "varchar", ""},
		{"mixed quotes start", "'value\"", "varchar", "value"},
		{"mixed quotes end", "\"value'", "varchar", "value"},

		// PostgreSQL type casting scenarios (the main fix for issue #32)
		{"text type cast", "'user'::text", "text", "user"},
		{"text type cast uppercase", "'ACTIVE'::TEXT", "text", "ACTIVE"},
		{"bigint type cast", "'0'::bigint", "integer", "0"},
		{"bigint type cast uppercase", "'123'::BIGINT", "integer", "123"},
		{"integer type cast", "'42'::integer", "integer", "42"},
		{"varchar type cast", "'hello'::varchar", "varchar", "hello"},
		{"boolean type cast true", "'true'::boolean", "boolean", "true"},
		{"boolean type cast false", "'false'::boolean", "boolean", "false"},
		{"boolean type cast one", "'1'::boolean", "boolean", "true"},
		{"boolean type cast zero", "'0'::boolean", "boolean", "false"},

		// PostgreSQL type casting with double quotes
		{"double quoted text cast", "\"user\"::text", "text", "user"},
		{"double quoted bigint cast", "\"0\"::bigint", "integer", "0"},

		// PostgreSQL type casting without quotes (expressions)
		{"unquoted type cast", "0::bigint", "integer", "0"},
		{"unquoted text cast", "active::text", "text", "active"},

		// Complex PostgreSQL type casting scenarios
		{"type cast with spaces", "'hello world'::text", "text", "hello world"},
		{"type cast with special chars", "'user@domain.com'::text", "text", "user@domain.com"},
		{"numeric type cast", "'123.45'::numeric", "decimal", "123.45"},
		{"timestamp type cast", "'2023-01-01'::timestamp", "timestamp", "2023-01-01"},

		// Edge cases for type casting
		{"multiple colons", "'value::with::colons'::text", "text", "value::with::colons"},
		{"type cast without value", "::text", "text", ""},
		{"malformed type cast", "'value':", "text", "value':"},
		{"type cast with schema", "'value'::public.custom_type", "custom_type", "value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := normalize.DefaultValue(tt.defaultValue, tt.typeName)
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func BenchmarkType(b *testing.B) {
	testCases := []string{
		"VARCHAR(255)",
		"BIGINT",
		"BOOLEAN",
		"TIMESTAMP WITH TIME ZONE",
		"DECIMAL(10,2)",
		"ENUM('a','b','c')",
	}

	for _, tc := range testCases {
		b.Run(tc, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				normalize.Type(tc)
			}
		})
	}
}

func BenchmarkDefaultValue(b *testing.B) {
	testCases := []struct {
		defaultValue string
		typeName     string
	}{
		{"'hello world'", "varchar"},
		{"1", "boolean"},
		{"NULL", "integer"},
		{"\"complex 'nested' value\"", "text"},
	}

	for _, tc := range testCases {
		b.Run(tc.defaultValue+"_"+tc.typeName, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				normalize.DefaultValue(tc.defaultValue, tc.typeName)
			}
		})
	}
}
