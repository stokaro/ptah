// Package chtype reads ClickHouse column types for the renderer that writes
// them, the parser and reader that ask whether a column admits NULL, and the
// schema comparison that asks whether a live column already has the declared
// type.
//
// They have to give one answer. When the comparison folded types by family
// instead, Int32 and Int64 were both "integer", and a column declared Int64
// over a live Int32 recorded no change (stokaro/ptah#4105).
package chtype

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Mapping is the ClickHouse type a declared type becomes.
type Mapping struct {
	// Type is the ClickHouse type expression the renderer writes.
	Type string
	// JSON is set when the declaration was the portable JSON or JSONB, which
	// the renderer writes as String.
	JSON bool
	// Unrecognized is set when the declaration named no known SQL type and does
	// not look like a native ClickHouse one, so it was passed through verbatim.
	Unrecognized bool
}

// directTypeMap is a lookup table of base SQL type names (UPPER, parameter
// stripped) to their direct ClickHouse equivalents. Types whose mapping
// depends on parameters or warrants a notice are handled in Map rather than
// going through this table.
var directTypeMap = map[string]string{
	"TEXT": "String", "VARCHAR": "String", "CHAR": "String",
	"CHARACTER": "String", "STRING": "String",
	"CHARACTER VARYING": "String", "CITEXT": "String",
	"BYTEA": "String", "BLOB": "String",
	"BOOLEAN": "Bool", "BOOL": "Bool",
	"SMALLINT": "Int16", "INT2": "Int16",
	"INTEGER": "Int32", "INT": "Int32", "INT4": "Int32",
	"BIGINT": "Int64", "INT8": "Int64",
	"REAL": "Float32", "FLOAT4": "Float32",
	"DOUBLE": "Float64", "DOUBLE PRECISION": "Float64",
	"FLOAT": "Float64", "FLOAT8": "Float64",
	"DATE": "Date",
	"UUID": "UUID",
}

// Map translates a generic SQL column type spelling into the ClickHouse
// equivalent. Type names not recognized are returned verbatim; callers may
// legitimately write native ClickHouse type names in their annotations (e.g.
// `LowCardinality(String)`), and this function must not mangle them.
//
// The matcher is intentionally narrow: it splits the type on '(' so a
// `VARCHAR(255)` still maps to `String`, but anything that doesn't look like a
// known SQL type is passed through untouched. What follows the parameter list
// is part of the type, so it is read too and never dropped.
func Map(t string) (Mapping, error) {
	upper := strings.ToUpper(strings.TrimSpace(t))
	if upper == "" {
		return Mapping{}, fmt.Errorf("clickhouse: column type is empty")
	}

	// Strip parametrisation for the base lookup, keeping it around for the
	// (small number of) types where the precision actually matters.
	base := upper
	var params string
	if idx := strings.Index(upper, "("); idx >= 0 {
		base = strings.TrimSpace(upper[:idx])
		params = strings.TrimSpace(upper[idx:])
	}

	if nativeFamilies[familyName(t)] {
		return Mapping{Type: strings.TrimSpace(t)}, nil
	}

	suffix := afterParameters(params)
	if direct, ok := directTypeMap[base]; ok {
		return mapDirect(upper, direct, suffix)
	}

	switch base {
	case "SERIAL", "BIGSERIAL", "SMALLSERIAL":
		return Mapping{}, fmt.Errorf("clickhouse: %s has no auto-increment equivalent; use UUID/Int64 + an explicit value or use a ReplacingMergeTree pattern", upper)
	case "NUMERIC", "DECIMAL":
		if suffix != "" {
			return Mapping{}, unmapped(upper)
		}
		if params == "" {
			return Mapping{Type: "Decimal(38, 10)"}, nil
		}
		return Mapping{Type: "Decimal" + params}, nil
	case "TIMESTAMP", "TIMESTAMPTZ", "DATETIME", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE":
		return mapTimestamp(upper)
	case "TIME":
		// 24.10 stores a column declared TIME as Int64, and has no type for a
		// time of day; surface this rather than silently pick something lossy.
		return Mapping{}, fmt.Errorf("clickhouse: TIME has no equivalent on every ClickHouse release Ptah supports; " +
			"name the type to use in platform.clickhouse.type, such as Time, String or DateTime64(3)")
	case "JSON", "JSONB":
		// A JSON type with arguments is ClickHouse's own: no other engine
		// takes any, and String would lose them.
		if base == "JSON" && params != "" {
			return Mapping{Type: strings.TrimSpace(t)}, nil
		}
		// The portable JSON is a String, which holds a document as it was
		// written. ClickHouse's JSON does not: it drops the order of the keys
		// and stores each path in a column of its own. A source that names
		// ClickHouse's type never reaches this map; see
		// descriptor.Preparation.OwnTypeNames.
		return Mapping{Type: "String", JSON: true}, nil
	}

	// Pass through native ClickHouse types untouched. Flag pass-throughs that
	// don't look like a CH-native composite type so users see when an unknown
	// spelling has been forwarded as-is.
	return Mapping{Type: t, Unrecognized: !looksNative(t)}, nil
}

// timestampName reads a portable timestamp: the name, an optional precision and
// an optional time zone clause.
var timestampName = regexp.MustCompile(
	`^(TIMESTAMPTZ|TIMESTAMP|DATETIME)(\s*\([^()]*\))?(?:\s+(WITH|WITHOUT)\s+TIME\s+ZONE)?$`)

// mapTimestamp writes a portable timestamp as a DateTime64 with the declared
// number of fractional-second digits, or three where none is declared. A type
// with a time zone is pinned to UTC, so that reading it back against a zoneless
// DateTime64 does not lose the fact that it has one.
func mapTimestamp(upper string) (Mapping, error) {
	parts := timestampName.FindStringSubmatch(upper)
	if parts == nil || parts[1] == "TIMESTAMPTZ" && parts[3] == "WITHOUT" {
		return Mapping{}, unmapped(upper)
	}
	digits := uint64(3)
	if parts[2] != "" {
		declared := strings.TrimSpace(strings.Trim(strings.TrimSpace(parts[2]), "()"))
		parsed, err := strconv.ParseUint(declared, 10, 8)
		if err != nil || parsed > maxTimeDigits {
			return Mapping{}, fmt.Errorf("clickhouse: %s: DateTime64 holds a precision from 0 to %d digits; "+
				"declare one of those, or name the type to use in platform.clickhouse.type", upper, maxTimeDigits)
		}
		digits = parsed
	}
	if parts[1] == "TIMESTAMPTZ" || parts[3] == "WITH" {
		return Mapping{Type: fmt.Sprintf("DateTime64(%d, 'UTC')", digits)}, nil
	}
	return Mapping{Type: fmt.Sprintf("DateTime64(%d)", digits)}, nil
}

// maxTimeDigits is the finest precision DateTime64 holds, nanoseconds.
const maxTimeDigits = 9

// afterParameters returns what follows the parameter list in params, the part
// of a type that starts at its first parenthesis.
func afterParameters(params string) string {
	if params == "" {
		return ""
	}
	return strings.TrimSpace(params[strings.LastIndex(params, ")")+1:])
}

// mapDirect applies the lookup table's answer to a type that may carry text
// after its parameter list. A string is String whatever follows, unless that
// makes it an array. An integer takes the SIGNED and UNSIGNED that ClickHouse
// reads too. Anything else says something the table's type does not.
func mapDirect(upper, direct, suffix string) (Mapping, error) {
	integer := strings.HasPrefix(direct, "Int")
	switch {
	case suffix == "", direct == "String" && !strings.HasPrefix(suffix, "[") && !strings.HasPrefix(suffix, "ARRAY"):
		return Mapping{Type: direct}, nil
	case integer && suffix == "SIGNED":
		return Mapping{Type: direct}, nil
	case integer && suffix == "UNSIGNED":
		return Mapping{Type: "U" + direct}, nil
	}
	return Mapping{}, unmapped(upper)
}

// unmapped refuses a portable type the map cannot write without changing it.
func unmapped(upper string) error {
	return fmt.Errorf("clickhouse: %s has no ClickHouse mapping; name the type to use in platform.clickhouse.type", upper)
}

// looksNative is a heuristic that recognizes common ClickHouse-native type
// spellings (LowCardinality, Array, Map, Nullable, Enum8/16, FixedString,
// Tuple, Nested, ...). It only needs to avoid false-positively warning on
// legitimate native types; precise validation is the database's job.
func looksNative(t string) bool {
	t = strings.TrimSpace(t)
	if t == "" {
		return false
	}
	// Native CH types are conventionally PascalCase; treat the presence of an
	// uppercase letter followed by lowercase as a strong hint.
	for i := 0; i < len(t)-1; i++ {
		if t[i] >= 'A' && t[i] <= 'Z' && t[i+1] >= 'a' && t[i+1] <= 'z' {
			return true
		}
	}
	return false
}

// nativeFamilies are ClickHouse's own type family names, spelled the way
// ClickHouse spells them, read from system.data_type_families on 24.10.4 and
// 26.9.8.
//
// A declaration that names one of them exactly is that type, and the portable
// map above does not see it. The map matches upper case, and three native
// spellings upper-case into a portable name meaning something else: measured on
// 26.9.8, a schema file declaring Int8 created an Int64 column, DateTime and
// DateTime('UTC') a DateTime64(3) one, and a bare Decimal a Decimal(38, 10) one
// where ClickHouse makes Decimal(10, 0). The portable spellings INT8, DATETIME
// and DECIMAL keep their mapping.
//
// JSON and Time are left out on purpose, because each is a portable name too:
// the map writes a declared JSON as String and refuses TIME. The ClickHouse
// descriptor lists both in Preparation.OwnTypeNames, so a ClickHouse SQL file
// and platform.clickhouse.type name ClickHouse's own type with them.
var nativeFamilies = map[string]bool{
	"AggregateFunction": true, "Array": true, "BFloat16": true, "Bool": true,
	"Date": true, "Date32": true, "DateTime": true, "DateTime32": true, "DateTime64": true,
	"Decimal": true, "Decimal32": true, "Decimal64": true, "Decimal128": true, "Decimal256": true, "Decimal512": true,
	"Dynamic": true, "Enum": true, "Enum8": true, "Enum16": true, "FixedString": true,
	"Float32": true, "Float64": true, "Geometry": true,
	"Int8": true, "Int16": true, "Int32": true, "Int64": true, "Int128": true, "Int256": true, "Int512": true,
	"IntervalDay": true, "IntervalHour": true, "IntervalMicrosecond": true,
	"IntervalMillisecond": true, "IntervalMinute": true, "IntervalMonth": true,
	"IntervalNanosecond": true, "IntervalQuarter": true, "IntervalSecond": true,
	"IntervalWeek": true, "IntervalYear": true, "IPv4": true, "IPv6": true,
	"LineString": true, "LowCardinality": true, "Map": true, "MultiLineString": true,
	"MultiPoint": true, "MultiPolygon": true, "Nested": true, "Nothing": true,
	"Nullable": true, "Object": true, "Point": true, "Polygon": true, "QBit": true,
	"Ring": true, "SimpleAggregateFunction": true, "String": true, "Time64": true, "Tuple": true,
	"UInt8": true, "UInt16": true, "UInt32": true, "UInt64": true, "UInt128": true,
	"UInt256": true, "UInt512": true, "UUID": true, "Variant": true,
}

// familyName is the type name before its parameter list, as written.
func familyName(t string) string {
	t = strings.TrimSpace(t)
	if idx := strings.Index(t, "("); idx >= 0 {
		return strings.TrimSpace(t[:idx])
	}
	return t
}
