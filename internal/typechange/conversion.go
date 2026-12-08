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
// rule this package does not read, such as Tuples whose names differ.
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
	read := heldOwn && declaredOwn && e.readsHeld(held) && e.Reads(declared) && !convertsUnread(held, declared)
	if read {
		if loss, loses = e.Loses(held, declared); loses {
			return loss, true, false
		}
	}
	if spellingKey(held) == spellingKey(declared) {
		return Loss{}, false, false
	}
	digits := heldOwn && e.HoldsDigits(held) || declaredOwn && e.HoldsDigits(declared)
	return Loss{}, false, digits && !read
}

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
