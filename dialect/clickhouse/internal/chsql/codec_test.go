package chsql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/internal/chsql"
)

// TestSameCodec_HappyPath pairs a declared codec list with the spelling
// system.tables.create_table_query printed for it on 24.10 or 26.11.
func TestSameCodec_HappyPath(t *testing.T) {
	tests := []struct {
		name, declared, held string
	}{
		{name: "as written", declared: "ZSTD(3)", held: "ZSTD(3)"},
		{name: "the server fills in a level", declared: "ZSTD", held: "ZSTD(1)"},
		{name: "the level of LZ4HC", declared: "LZ4HC", held: "LZ4HC(0)"},
		{name: "the level of FPC", declared: "fpc", held: "FPC(12)"},
		{name: "a level the held list leaves out", declared: "ZSTD(1)", held: "ZSTD"},
		{name: "an empty list of arguments", declared: "Delta(), ZSTD()", held: "Delta(8), ZSTD(1)"},
		{name: "the server fills in a width by type", declared: "Delta, ZSTD", held: "Delta(8), ZSTD(1)"},
		{name: "a codec with no arguments on either side", declared: "Gorilla", held: "Gorilla"},
		{name: "26.11 fills in Gorilla's width", declared: "Gorilla", held: "Gorilla(4)"},
		{name: "a name in another case", declared: "zstd(1)", held: "ZSTD(1)"},
		{name: "spacing", declared: "Delta(8),ZSTD( 1 )", held: "Delta(8), ZSTD(1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameCodec(test.declared, test.held), qt.IsTrue)
		})
	}
}

// TestSameCodec_FailurePath keeps apart the lists a server holds differently.
func TestSameCodec_FailurePath(t *testing.T) {
	tests := []struct {
		name, declared, held string
	}{
		{name: "another level", declared: "ZSTD(3)", held: "ZSTD(1)"},
		{name: "a level set before, and none declared", declared: "ZSTD", held: "ZSTD(19)"},
		{name: "a level of LZ4HC set before", declared: "LZ4HC", held: "LZ4HC(12)"},
		{name: "a level of FPC set before", declared: "FPC", held: "FPC(5)"},
		{name: "a level set before behind a filter", declared: "Delta, ZSTD", held: "Delta(8), ZSTD(3)"},
		{name: "a level and a window", declared: "ZSTD", held: "ZSTD(1, 24)"},
		{name: "another codec", declared: "LZ4", held: "ZSTD(1)"},
		{name: "a codec more", declared: "Delta, ZSTD", held: "ZSTD(1)"},
		{name: "a codec less", declared: "ZSTD", held: "Delta(8), ZSTD(1)"},
		{name: "another order", declared: "ZSTD, Delta", held: "Delta(8), ZSTD(1)"},
		{name: "arguments the server does not hold", declared: "Delta(4)", held: "Delta"},
		{name: "an empty declaration", declared: "", held: "ZSTD(1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameCodec(test.declared, test.held), qt.IsFalse)
		})
	}
}

// TestSameColumnTTL_HappyPath pairs a declared column TTL with the spelling
// 24.10 and 26.11 print for it.
func TestSameColumnTTL_HappyPath(t *testing.T) {
	tests := []struct {
		name, declared, held string
	}{
		{name: "as written", declared: "d + toIntervalDay(1)", held: "d + toIntervalDay(1)"},
		{name: "an interval literal", declared: "d + INTERVAL 1 DAY", held: "d + toIntervalDay(1)"},
		{name: "a redundant parenthesis", declared: "d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE", held: "(d + toIntervalSecond(1)) + toIntervalMinute(30)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameColumnTTL(test.declared, test.held), qt.IsTrue)
		})
	}
}

// TestSameColumnTTL_FailurePath keeps apart expressions that differ.
func TestSameColumnTTL_FailurePath(t *testing.T) {
	tests := []struct {
		name, declared, held string
	}{
		{name: "another interval", declared: "d + INTERVAL 2 DAY", held: "d + toIntervalDay(1)"},
		{name: "another column", declared: "e + INTERVAL 1 DAY", held: "d + toIntervalDay(1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameColumnTTL(test.declared, test.held), qt.IsFalse)
		})
	}
}
