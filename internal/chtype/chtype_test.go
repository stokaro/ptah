package chtype_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chtype"
)

func TestMap_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		want     chtype.Mapping
	}{
		{name: "portable integer", declared: "INTEGER", want: chtype.Mapping{Type: "Int32"}},
		{name: "portable 64-bit integer", declared: "INT8", want: chtype.Mapping{Type: "Int64"}},
		{name: "portable bigint in lower case", declared: "bigint", want: chtype.Mapping{Type: "Int64"}},
		{name: "portable string with a length", declared: "VARCHAR(255)", want: chtype.Mapping{Type: "String"}},
		{name: "portable timestamp", declared: "DATETIME", want: chtype.Mapping{Type: "DateTime64(3)"}},
		{name: "portable timestamp with a time zone", declared: "TIMESTAMPTZ", want: chtype.Mapping{Type: "DateTime64(3, 'UTC')"}},
		{name: "portable decimal", declared: "DECIMAL", want: chtype.Mapping{Type: "Decimal(38, 10)"}},
		{name: "portable decimal with precision", declared: "NUMERIC(10,2)", want: chtype.Mapping{Type: "Decimal(10,2)"}},
		{name: "portable float", declared: "FLOAT", want: chtype.Mapping{Type: "Float64"}},
		{name: "portable JSON", declared: "JSONB", want: chtype.Mapping{Type: "String", JSON: true}},
		{name: "timestamp precision", declared: "TIMESTAMP(6)", want: chtype.Mapping{Type: "DateTime64(6)"}},
		{name: "timestamp with no fraction", declared: "TIMESTAMP(0)", want: chtype.Mapping{Type: "DateTime64(0)"}},
		{name: "datetime precision", declared: "datetime(6)", want: chtype.Mapping{Type: "DateTime64(6)"}},
		{name: "datetime precision in nanoseconds", declared: "DATETIME(9)", want: chtype.Mapping{Type: "DateTime64(9)"}},
		{name: "zoned timestamp precision", declared: "TIMESTAMP(6) WITH TIME ZONE",
			want: chtype.Mapping{Type: "DateTime64(6, 'UTC')"}},
		{name: "zoned timestamp precision with spaces", declared: "timestamp ( 6 )  with time  zone",
			want: chtype.Mapping{Type: "DateTime64(6, 'UTC')"}},
		{name: "timestamptz precision", declared: "TIMESTAMPTZ(6)", want: chtype.Mapping{Type: "DateTime64(6, 'UTC')"}},
		{name: "timestamp without time zone precision", declared: "TIMESTAMP(6) WITHOUT TIME ZONE",
			want: chtype.Mapping{Type: "DateTime64(6)"}},
		{name: "timestamp without time zone", declared: "TIMESTAMP WITHOUT TIME ZONE", want: chtype.Mapping{Type: "DateTime64(3)"}},
		{name: "integer display width", declared: "INT(11)", want: chtype.Mapping{Type: "Int32"}},
		{name: "unsigned integer with a display width", declared: "int(11) unsigned", want: chtype.Mapping{Type: "UInt32"}},
		{name: "unsigned bigint with a display width", declared: "BIGINT(20) UNSIGNED", want: chtype.Mapping{Type: "UInt64"}},
		{name: "signed integer with a display width", declared: "SMALLINT(5) SIGNED", want: chtype.Mapping{Type: "Int16"}},
		{name: "string with a length and more words", declared: "CHARACTER(10) VARYING", want: chtype.Mapping{Type: "String"}},
		// ClickHouse's own names, which upper-case into a portable name meaning
		// something else.
		{name: "native 8-bit integer", declared: "Int8", want: chtype.Mapping{Type: "Int8"}},
		{name: "native DateTime", declared: "DateTime", want: chtype.Mapping{Type: "DateTime"}},
		{name: "native DateTime with a time zone", declared: "DateTime('UTC')", want: chtype.Mapping{Type: "DateTime('UTC')"}},
		{name: "native bare Decimal", declared: "Decimal", want: chtype.Mapping{Type: "Decimal"}},
		{name: "native wrapper", declared: " Nullable(INT) ", want: chtype.Mapping{Type: "Nullable(INT)"}},
		{name: "native composite", declared: "LowCardinality(String)", want: chtype.Mapping{Type: "LowCardinality(String)"}},
		{name: "a JSON type with arguments", declared: "json(a UInt32)", want: chtype.Mapping{Type: "json(a UInt32)"}},
		{name: "native 512-bit decimal", declared: "Decimal512(3)", want: chtype.Mapping{Type: "Decimal512(3)"}},
		{name: "native time with fractions", declared: "Time64(3)", want: chtype.Mapping{Type: "Time64(3)"}},
		{name: "unknown spelling", declared: "GEOGRAPHY", want: chtype.Mapping{Type: "GEOGRAPHY", Unrecognized: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chtype.Map(tt.declared)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

func TestMap_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		wantErr  string
	}{
		{name: "empty", declared: " ", wantErr: `clickhouse: column type is empty`},
		{name: "serial", declared: "BIGSERIAL", wantErr: `clickhouse: BIGSERIAL has no auto-increment equivalent.*`},
		{name: "time", declared: "TIME", wantErr: `clickhouse: TIME has no equivalent on every ClickHouse release Ptah supports; name the type .*`},
		{name: "timestamp precision past nanoseconds", declared: "TIMESTAMP(10)",
			wantErr: `clickhouse: TIMESTAMP\(10\): DateTime64 holds a precision from 0 to 9 digits; .*`},
		{name: "negative precision", declared: "DATETIME(-1)", wantErr: `clickhouse: DATETIME\(-1\): DateTime64 holds .*`},
		{name: "two precisions", declared: "TIMESTAMP(6,2)", wantErr: `clickhouse: TIMESTAMP\(6,2\): DateTime64 holds .*`},
		{name: "empty precision", declared: "TIMESTAMP()", wantErr: `clickhouse: TIMESTAMP\(\): DateTime64 holds .*`},
		{name: "time zone in place of a precision", declared: "DATETIME('UTC')",
			wantErr: `clickhouse: DATETIME\('UTC'\): DateTime64 holds .*`},
		{name: "local time zone", declared: "TIMESTAMP(6) WITH LOCAL TIME ZONE",
			wantErr: `clickhouse: TIMESTAMP\(6\) WITH LOCAL TIME ZONE has no ClickHouse mapping; name the type .*`},
		{name: "timestamptz without a time zone", declared: "TIMESTAMPTZ(3) WITHOUT TIME ZONE",
			wantErr: `clickhouse: TIMESTAMPTZ\(3\) WITHOUT TIME ZONE has no ClickHouse mapping.*`},
		{name: "array of timestamps", declared: "timestamp(6)[]", wantErr: `clickhouse: TIMESTAMP\(6\)\[\] has no ClickHouse mapping.*`},
		{name: "array of strings", declared: "VARCHAR(10)[]", wantErr: `clickhouse: VARCHAR\(10\)\[\] has no ClickHouse mapping.*`},
		{name: "array of decimals", declared: "NUMERIC(10,2)[]", wantErr: `clickhouse: NUMERIC\(10,2\)\[\] has no ClickHouse mapping.*`},
		{name: "array spelled ARRAY", declared: "INTEGER(1) ARRAY", wantErr: `clickhouse: INTEGER\(1\) ARRAY has no ClickHouse mapping.*`},
		{name: "zerofill", declared: "INT(11) UNSIGNED ZEROFILL",
			wantErr: `clickhouse: INT\(11\) UNSIGNED ZEROFILL has no ClickHouse mapping.*`},
		{name: "unsigned float", declared: "DOUBLE(10,2) UNSIGNED",
			wantErr: `clickhouse: DOUBLE\(10,2\) UNSIGNED has no ClickHouse mapping.*`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chtype.Map(tt.declared)
			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			c.Assert(got, qt.Equals, chtype.Mapping{})
		})
	}
}
