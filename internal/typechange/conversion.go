package typechange

import (
	"slices"
	"strings"
)

// Conversion is what converting a column from held to declared does to its
// values on e: the [Loss] where it loses one, as [Engine.Loses] reads the two,
// and unread where the conversion is one this package cannot answer for. That
// is a conversion between two spellings that differ, where either type holds
// numbers or times ([Engine.HoldsDigits]) and the other is a type this package
// reads no values of ([Engine.Reads]) or is not one of the dialect's own, or
// the two are ClickHouse composites whose elements the server converts by a
// rule this package does not read, such as Tuples whose names differ. Text or
// bytes under a type that holds numbers or times is unread too: the server
// parses each value, and the digits it rounds or cuts are in the text, which no
// type of the column states ([Engine.UnreadReason]).
// MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) are read where they are held,
// as the float the server stores, and are unread where declared, except under
// one stored the same way that keeps every value.
//
// builtIns are the names the dialect's own types begin with
// ([descriptor.Rounding.BuiltIns]); empty reads every name as the dialect's
// own. A type that begins with another name is the user's, such as a domain
// named like a type another dialect has, and is read as no type at all: a
// conversion from or to one is never a loss, and is unread where the other
// type holds digits. A saved plan's statements and the comparison of a
// declared schema with a database read every conversion through this one
// function, so the two cannot answer one conversion differently.
func (e Engine) Conversion(builtIns []string, held, declared string) (loss Loss, loses, unread bool) {
	if digitFloatHolds(held, declared) {
		return Loss{}, false, false
	}
	if _, declaredDigits := digitFloatOf(declared); !declaredDigits {
		held = storedFloat(held)
	}
	heldOwn, declaredOwn := ownType(builtIns, held), ownType(builtIns, declared)
	parsed := heldOwn && declaredOwn && e.parsesText(held, declared)
	read := heldOwn && declaredOwn && e.readsHeld(held) && e.Reads(declared) && !convertsUnread(held, declared) && !parsed &&
		!e.unreadTimeAndFraction(held, declared)
	if read {
		if loss, loses = e.Loses(held, declared); loses {
			return loss, true, false
		}
	}
	if spellingKey(held) == spellingKey(declared) {
		return Loss{}, false, false
	}
	digits := heldOwn && e.HoldsDigits(held) || declaredOwn && e.HoldsDigits(declared) || parsed
	return Loss{}, false, digits && !read
}

// parsesText reports text or bytes, read through the engine's readings
// ([Engine.Reading]), under a type that holds numbers or times. Measured with
// '0.1234567891', '1.2345', '1.5' and '2024-01-01 10:00:00.6' stored as text:
// YDB 26.2.1.14 reads the first as 0.12345679 under Float; MySQL 26.10 and
// MariaDB 12.3 store 0.123457 under FLOAT and 1.23 under DECIMAL(8,2), MySQL 2
// under INT where MariaDB refuses, and MySQL 10:00:01 under DATETIME where
// MariaDB stores 10:00:00; ClickHouse 26.11 stores 0.12345679, 1.23 and
// 10:00:00 under Float32, Decimal(8, 2) and DateTime; SQL Server 2025 stores
// 0.12345679 under real, 1.23 under decimal(8,2) and 10:00:01 under
// datetime2(0). PostgreSQL 19 converts no text in place without a USING
// clause, and its cast rounds the same way. SQLite 3.54 keeps 17 significant
// digits of 0.12345678901234567891 under REAL and under INTEGER alike, and
// states no size of its REAL, so a float this package reads no size of counts
// as a number here too.
func (e Engine) parsesText(held, declared string) bool {
	element, _ := unwrappedType(e.Reading(held))
	s := parseSpec(element)
	if s.kind != "string" && s.kind != "binary" {
		return false
	}
	if e.HoldsDigits(declared) {
		return true
	}
	declaredElement, _ := unwrappedType(declared)
	return slices.Contains(floatNames, parseSpec(declaredElement).name)
}

// floatNames are the names of a floating-point type [Engine.floatBits] reads,
// stated size or not.
var floatNames = []string{"bfloat16", "float4", "float32", "binary_float", "float8", "float64", "binary_double", "double", "real", "float"}

// readsHeld is [Engine.Reads] for the type a column holds, which also reads a
// bare decimal of a size the engine does not state ([heldNumericOf]).
func (e Engine) readsHeld(typ string) bool {
	if e.Reads(typ) {
		return true
	}
	element, _ := unwrappedType(e.Reading(typ))
	return unsizedDecimal(parseSpec(element), &e)
}

// OwnType reports whether typ is one of the dialect's own types, by the names
// they begin with ([descriptor.Rounding.BuiltIns]): a type that begins with
// another name is the user's, such as a domain. An empty builtIns reads every
// type as the dialect's own.
func OwnType(builtIns []string, typ string) bool {
	return ownType(builtIns, typ)
}

// ownType reports whether typ begins with one of builtIns, compared in lower
// case, or builtIns is empty. A quoted name is never one.
func ownType(builtIns []string, typ string) bool {
	if len(builtIns) == 0 {
		return true
	}
	name := strings.ToLower(strings.TrimSpace(typ))
	if end := strings.IndexAny(name, " (["); end >= 0 {
		name = name[:end]
	}
	return slices.Contains(builtIns, name)
}

// spellingKey is a type spelling in lower case with its spaces taken out, so
// two spellings of one type that differ in nothing else compare equal.
func spellingKey(typ string) string {
	return strings.Join(strings.Fields(strings.ToLower(typ)), "")
}
