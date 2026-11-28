package mysqlname

import (
	"strings"
	"unicode"
)

// Lowered is name as a server that folds database and table names stores it
// and looks it up: each character the server lower-cases replaced by its lower
// case, and every other character kept.
//
// The server lower-cases a name with an older case table than Go's, so
// [strings.ToLower] joins names the server keeps apart. Measured on MySQL
// 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3, all with
// lower_case_table_names=1, over every character of the Basic Multilingual
// Plane, the range a MySQL identifier may use: the server stores a view named
// with a character as LOWER(... COLLATE utf8mb3_general_ci) of it, all four
// change the same 696 characters, and each of them lowers to the character
// [unicode.ToLower] answers. Go lowers 485 more that the server keeps as they
// are, among them ẞ (U+1E9E), ϴ (U+03F4) and Ꞵ (U+A7B4): the server holds the
// tables ẞ and ß apart, and a pattern lowered by Go's rule meets both. İ, the
// Kelvin sign, the Angstrom sign and the Ohm sign are among the 696, and lower
// to i, k, å and ω on both.
//
// It is not a case fold either: [strings.EqualFold] would also join s and ſ,
// which the server keeps apart.
func Lowered(name string) string {
	return strings.Map(serverLower, name)
}

// serverLower is r as a server that folds names stores it.
func serverLower(r rune) rune {
	if unicode.Is(serverLowered, r) {
		return unicode.ToLower(r)
	}
	return r
}

// serverLowered is the set of characters a server that folds names
// lower-cases, as [Lowered] measured it.
var serverLowered = &unicode.RangeTable{
	R16: []unicode.Range16{
		{0x0041, 0x005a, 1}, {0x00c0, 0x00d6, 1}, {0x00d8, 0x00de, 1},
		{0x0100, 0x0136, 2}, {0x0139, 0x0147, 2}, {0x014a, 0x0178, 2},
		{0x0179, 0x017d, 2}, {0x0181, 0x0182, 1}, {0x0184, 0x0186, 2},
		{0x0187, 0x0189, 2}, {0x018a, 0x018b, 1}, {0x018e, 0x0191, 1},
		{0x0193, 0x0194, 1}, {0x0196, 0x0198, 1}, {0x019c, 0x019d, 1},
		{0x019f, 0x01a0, 1}, {0x01a2, 0x01a6, 2}, {0x01a7, 0x01a9, 2},
		{0x01ac, 0x01ae, 2}, {0x01af, 0x01b1, 2}, {0x01b2, 0x01b3, 1},
		{0x01b5, 0x01b7, 2}, {0x01b8, 0x01b8, 1}, {0x01bc, 0x01bc, 1},
		{0x01c4, 0x01c5, 1}, {0x01c7, 0x01c8, 1}, {0x01ca, 0x01cb, 1},
		{0x01cd, 0x01db, 2}, {0x01de, 0x01ee, 2}, {0x01f1, 0x01f2, 1},
		{0x01f4, 0x01f6, 2}, {0x01f7, 0x01f8, 1}, {0x01fa, 0x021e, 2},
		{0x0222, 0x0232, 2}, {0x0386, 0x0388, 2}, {0x0389, 0x038a, 1},
		{0x038c, 0x038e, 2}, {0x038f, 0x0391, 2}, {0x0392, 0x03a1, 1},
		{0x03a3, 0x03ab, 1}, {0x03da, 0x03ee, 2}, {0x0400, 0x042f, 1},
		{0x0460, 0x0480, 2}, {0x048c, 0x04be, 2}, {0x04c1, 0x04c3, 2},
		{0x04c7, 0x04c7, 1}, {0x04cb, 0x04cb, 1}, {0x04d0, 0x04f4, 2},
		{0x04f8, 0x04f8, 1}, {0x0531, 0x0556, 1}, {0x1e00, 0x1e94, 2},
		{0x1ea0, 0x1ef8, 2}, {0x1f08, 0x1f0f, 1}, {0x1f18, 0x1f1d, 1},
		{0x1f28, 0x1f2f, 1}, {0x1f38, 0x1f3f, 1}, {0x1f48, 0x1f4d, 1},
		{0x1f59, 0x1f5f, 2}, {0x1f68, 0x1f6f, 1}, {0x1f88, 0x1f8f, 1},
		{0x1f98, 0x1f9f, 1}, {0x1fa8, 0x1faf, 1}, {0x1fb8, 0x1fbc, 1},
		{0x1fc8, 0x1fcc, 1}, {0x1fd8, 0x1fdb, 1}, {0x1fe8, 0x1fec, 1},
		{0x1ff8, 0x1ffc, 1}, {0x2126, 0x2126, 1}, {0x212a, 0x212b, 1},
		{0x2160, 0x216f, 1}, {0x24b6, 0x24cf, 1}, {0xff21, 0xff3a, 1},
	},
	LatinOffset: 3,
}
