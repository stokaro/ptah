package chsql

import (
	"strings"
)

// SameCodec reports whether a declared codec list, the text inside CODEC(...),
// is the one the server holds, as system.tables.create_table_query prints it.
//
// The lists hold the same codecs in the same order. A codec's name compares
// without regard to case, since a server that takes `zstd` stores `ZSTD`. A
// codec the declaration writes with arguments holds exactly those arguments,
// compared by tokens. One it writes without arguments has the level of
// [codecLevels] where the codec takes one, and otherwise holds whatever
// arguments the server filled in: the server fills them in by the column's
// type and by its release line, so no one spelling is right for every server.
// Measured, `Delta` on an Int32 is stored as `Delta(4)` on 24.10 and 26.11, and
// `Gorilla` on a Float32 as `Gorilla` on 24.10 and as `Gorilla(4)` on 26.11.
func SameCodec(declared, held string) bool {
	want := splitList(declared, significant(declared))
	have := splitList(held, significant(held))
	if len(want) == 0 || len(want) != len(have) {
		return false
	}
	for i := range want {
		if !sameCodecItem(want[i].tokens, have[i].tokens) {
			return false
		}
	}
	return true
}

// codecLevels is the level a codec has when a statement writes none, by its name
// in upper case. It is the same for every column type: ClickHouse 24.10 and 26.12
// store `ZSTD` as `ZSTD(1)`, `LZ4HC` as `LZ4HC(0)`, and `FPC` as `FPC(12)` on a
// Float32 and on a Float64. Another level was set by a statement that wrote it.
var codecLevels = map[string]string{"ZSTD": "1", "LZ4HC": "0", "FPC": "12"}

// statedCodec is codec with the level it has where it writes none, and without
// an empty list of arguments, which says the same as no list.
func statedCodec(codec []string) []string {
	if len(codec) == 3 && codec[1] == "(" && codec[2] == ")" {
		codec = codec[:1]
	}
	if len(codec) != 1 {
		return codec
	}
	if level, leveled := codecLevels[strings.ToUpper(codec[0])]; leveled {
		return []string{codec[0], "(", level, ")"}
	}
	return codec
}

// sameCodecItem compares one codec of each list by the rule [SameCodec]
// states.
func sameCodecItem(declared, held []string) bool {
	declared, held = statedCodec(declared), statedCodec(held)
	if len(declared) == 0 || len(held) == 0 || !strings.EqualFold(declared[0], held[0]) {
		return false
	}
	if len(declared) == 1 {
		return true
	}
	if len(declared) != len(held) {
		return false
	}
	for i := 1; i < len(declared); i++ {
		if declared[i] != held[i] {
			return false
		}
	}
	return true
}

// SameColumnTTL reports whether a declared column TTL expression is the one
// the server holds. The two compare by tokens, or as the operations they group
// under ClickHouse's precedence, which is how the server stores them:
// `d + INTERVAL 1 DAY` is stored as `d + toIntervalDay(1)`.
func SameColumnTTL(declared, held string) bool {
	if SameExpression(declared, held) {
		return true
	}
	readDeclared, okDeclared := ttlExpression(declared)
	readHeld, okHeld := ttlExpression(held)
	return okDeclared && okHeld && readDeclared == readHeld
}
