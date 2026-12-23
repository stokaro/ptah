package typechange

import (
	"slices"
	"strings"

	"ptah.run/internal/chtype"
)

// Conversion is what converting a column from held to declared does to its
// values on e: the [Loss] where it loses one, as [Engine.Loses] reads the two,
// and unread where the conversion is one this package cannot answer for. That
// is a conversion between two spellings that differ, where either type holds
// numbers or times ([Engine.HoldsDigits]) and the other is a type this package
// reads no values of ([Engine.Reads]) or is not one of the dialect's own, or
// the two are ClickHouse composites whose elements the server converts by a
// rule this package does not read, such as Tuples whose names differ. Text or
// bytes under a type the server parses text into is unread too, alone or as an
// element of a composite: a type that holds numbers or times, MySQL's YEAR, or
// a BIT that holds a boolean. The server parses each value, and the digits it
// rounds or cuts are in the text, which no type of the column states
// ([Engine.UnreadReason]). So is another type under a JSON type that drops the
// null values of a document, and a JSON type under one that skips or converts
// more of its paths ([Engine.LossyJSON]). The names of those paths keep their
// case, so two JSON types that differ in nothing else are two types.
// MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) are read where they are held,
// as the float the server stores, and are unread where declared, except under
// one stored the same way that keeps every value.
//
// builtIns are the names the dialect's own types begin with
// ([descriptor.Rounding.BuiltIns]); empty reads every name as the dialect's
// own. A type that begins with another name is the user's, such as a domain
// named like a type another dialect has, and is read as no type at all: a
// conversion from or to one is never a loss, and is unread where the other
// type holds digits.
//
// The two types are read as written, so declared must already be the type the
// server stores, such as MySQL's TINYINT for BOOLEAN. A saved plan's statements
// and the comparison of a declared schema with a database read every conversion
// through this one function, each with the declared type read through the one
// function that replaces a dialect's type synonyms (internal/storedtype), so
// the two cannot answer one conversion differently.
func (e Engine) Conversion(builtIns []string, held, declared string) (loss Loss, loses, unread bool) {
	if digitFloatHolds(held, declared) {
		return Loss{}, false, false
	}
	if _, declaredDigits := digitFloatOf(declared); !declaredDigits {
		held = storedFloat(held)
	}
	heldOwn, declaredOwn := ownType(builtIns, held), ownType(builtIns, declared)
	parsed := heldOwn && declaredOwn && e.parsesValues(held, declared)
	read := heldOwn && declaredOwn && e.readsHeld(held) && e.Reads(declared) && !convertsUnread(held, declared) && !parsed &&
		!e.unreadTimeAndFraction(held, declared)
	if read {
		if loss, loses = e.Loses(held, declared); loses {
			return loss, true, false
		}
	}
	if !parsed && spellingKey(held) == spellingKey(declared) {
		return Loss{}, false, false
	}
	digits := heldOwn && e.HoldsDigits(held) || declaredOwn && e.HoldsDigits(declared) || parsed
	return Loss{}, false, digits && !read
}

// parsesValues reports a change whose values the server parses, as a number or a
// time ([Engine.parsesText]) or as a JSON document ([Engine.losesDocument]), and
// keeps less of than the column held.
func (e Engine) parsesValues(held, declared string) bool {
	return e.parsesText(held, declared) || e.losesDocument(held, declared)
}

// parsesText reports text or bytes, read through the engine's readings
// ([Engine.Reading]), under a type the server parses text into
// ([Engine.parsesInto]), alone, as an array's element, or as an element of a
// ClickHouse composite under the element it pairs with ([compositePairs]).
// Measured with '0.1234567891', '1.2345', '1.5' and '2024-01-01 10:00:00.6'
// stored as text: YDB 26.2.1.14 reads the first as 0.12345679 under Float;
// MySQL 26.10 and MariaDB 12.3 store 0.123457 under FLOAT and 1.23 under
// DECIMAL(8,2), MySQL 2 under INT where MariaDB refuses, and MySQL 10:00:01
// under DATETIME where MariaDB stores 10:00:00; ClickHouse 26.11 stores
// 0.12345679, 1.23 and 10:00:00 under Float32, Decimal(8, 2) and DateTime, and
// map('k', '0.1234567891') as {'k':0.12345679} under Map(String, Float32) and
// tuple('0.1234567891') as (0.12345679) under Tuple(Float32); SQL Server 2025
// stores 0.12345679 under real, 1.23 under decimal(8,2) and 10:00:01 under
// datetime2(0). PostgreSQL 19 converts no text in place without a USING
// clause, and its cast rounds the same way. SQLite 3.54 keeps 17 significant
// digits of 0.12345678901234567891 under REAL and under INTEGER alike, and
// states no size of its REAL, so a float this package reads no size of counts
// as a number here too.
func (e Engine) parsesText(held, declared string) bool {
	element, heldArray := unwrappedType(e.Reading(held))
	declaredElement, declaredArray := unwrappedType(e.Reading(declared))
	if pairing, composite := compositePairs(element, declaredElement); composite && pairing.paired && heldArray == declaredArray {
		return slices.ContainsFunc(pairing.pairs, func(pair memberPair) bool { return e.parsesText(pair.old, pair.updated) })
	}
	s := parseSpec(element)
	if s.kind != "string" && s.kind != "binary" {
		return false
	}
	return e.parsesInto(declared)
}

// losesDocument reports a change that gives a column, or an element the server
// converts, a JSON type that keeps less than the column held
// ([Engine.LossyJSON]): a JSON type under one whose arguments skip or convert a
// path the first keeps ([chtype.NarrowsJSON]), and any other type under a JSON
// type, or under a composite that holds one. Measured on ClickHouse 26.12.4, a
// null is gone from a String, a Map(String, Nullable(String)) and a Dynamic
// under JSON, and from the element a of Tuple(a String) under
// Tuple(a JSON, c String).
func (e Engine) losesDocument(held, declared string) bool {
	if !e.LossyJSON || !holdsDocument(declared) {
		return false
	}
	element, _ := unwrappedType(held)
	declaredElement, _ := unwrappedType(declared)
	if chtype.IsJSON(element) && chtype.IsJSON(declaredElement) {
		return chtype.NarrowsJSON(element, declaredElement)
	}
	pairs, paired := documentPairs(element, declaredElement)
	return !paired || slices.ContainsFunc(pairs, func(pair memberPair) bool { return e.losesDocument(pair.old, pair.updated) })
}

// holdsDocument reports a JSON type, or a composite or an array that holds one.
func holdsDocument(typ string) bool {
	element, _ := unwrappedType(typ)
	_, members, _ := compositeOf(element)
	return chtype.IsJSON(element) || slices.ContainsFunc(members, holdsDocument)
}

// documentPairs is [compositePairs] for a declared type that holds a document,
// and also pairs what that leaves unpaired and the server does convert element
// by element: the elements two named Tuples share, where one has an element the
// other lacks, and the types of a Variant that the other one has too. The server
// refuses to convert two unnamed Tuples of different lengths. paired is false for
// any other two types.
func documentPairs(held, declared string) (pairs []memberPair, paired bool) {
	pairing, composite := compositePairs(held, declared)
	declaredName, declaredElements, declaredComposite := Composite(declared)
	if !composite || !declaredComposite || !strings.EqualFold(pairing.name, declaredName) {
		return nil, false
	}
	_, heldElements, _ := Composite(held)
	if pairing.name == "variant" {
		return nil, !slices.ContainsFunc(heldElements, func(element Element) bool {
			return !slices.ContainsFunc(declaredElements, func(other Element) bool {
				return chtype.Canonical(other.Type) == chtype.Canonical(element.Type)
			})
		})
	}
	if pairing.paired {
		return pairing.pairs, true
	}
	for _, element := range heldElements {
		if i := slices.IndexFunc(declaredElements, func(other Element) bool { return other.Name == element.Name }); i >= 0 {
			pairs = append(pairs, memberPair{old: element.Type, updated: declaredElements[i].Type})
		}
	}
	return pairs, true
}

// parsesInto reports a type the server parses text into and keeps only what
// the type holds of the value the text states: one that holds numbers or times
// ([Engine.HoldsDigits]), a float of a size this package does not read, MySQL's
// YEAR, and a bare BIT on an engine whose BIT holds a boolean
// ([Engine.BitStoresBoolean]). Measured on MySQL 26.10 in strict mode, MODIFY
// stores VARCHAR '5' as 2005, '69' as 2069 and '70' as 1970 under YEAR, and on
// SQL Server 2025 ALTER COLUMN stores varchar '5', '-2', ' 7' and 'true' as 1
// under bit, each without an error. MySQL's BOOLEAN is not one here: the
// server stores it as TINYINT, which a caller reads it as before it asks.
func (e Engine) parsesInto(declared string) bool {
	if e.HoldsDigits(declared) {
		return true
	}
	element, _ := unwrappedType(declared)
	s := parseSpec(element)
	return slices.Contains(floatNames, s.name) || s.name == "year" || e.BitStoresBoolean && s.name == "bit" && s.bare()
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
