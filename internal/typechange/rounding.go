package typechange

import (
	"strings"

	"ptah.run/internal/normalize"
)

// Rounding is a type change that keeps fewer digits after the point than the type the
// column holds: a decimal with a lower scale, a decimal under an integer, or a temporal
// type with a lower fractional-second precision or, for an interval, a coarser last
// field.
//
// A server that converts the column stores each value at the new type's digits, and
// most do it without an error. Measured with a stored 1234.567 under DECIMAL(8,1) and
// 10:00:00.987654 under a precision of 0: MySQL 8.4 reads 1234.6 and 10:00:01 back,
// MariaDB 11.8 1234.6 and 10:00:00, PostgreSQL 18 and SQL Server 2022 1234.6 and
// 10:00:01, ClickHouse 26.10 1234.5 and 10:00:00, each with the statement reporting
// success, and on MySQL and MariaDB under a strict sql_mode as well. CockroachDB 26.4
// rounds between two sized decimals and refuses a value an unsized decimal holds beyond
// the new scale. Oracle 23.26 refuses the change while the column holds a row
// (ORA-01440, ORA-30082), whether or not a value has the digits.
type Rounding struct {
	// Temporal reports a temporal type. False reports a decimal, under a decimal or an
	// integer.
	Temporal bool
}

// Rounds reports whether changing from oldType to newType keeps fewer digits after the
// point, as the engine reads a type that declares no size, and which kind of type it is.
//
// It answers within one kind of type: two decimals, a decimal and an integer, or two
// temporal types whose values are made of the same fields. A timestamp under a date
// loses its time of day, a decimal under a float keeps fewer significant digits rather
// than a lower scale, and a float under a decimal has no scale to lower, so none is a
// rounding here; [Engine.Loses] reads each.
// A type whose digits neither its spelling nor the engine states is not a rounding
// either, and neither is an array: what the question is asked of is a value, and an
// array holds several. [Engine.Loses] reads an array by its elements.
func (e Engine) Rounds(oldType, newType string) (Rounding, bool) {
	if old, ok := parseTemporal(oldType); ok {
		updated, ok := parseTemporal(newType)
		if !ok || old.array || updated.array || old.family != updated.family {
			return Rounding{}, false
		}
		_, fewer := fewerFractionDigits(old, updated, &e)
		// An interval that ends at a coarser field clears what lies below it, which
		// is the same loss as fewer digits: '1 day 02:03:04' under `interval hour`
		// reads '1 day 02:00:00' on PostgreSQL 18.
		coarser := old.family == familyInterval && updated.smallest > old.smallest
		if !fewer && !coarser {
			return Rounding{}, false
		}
		return Rounding{Temporal: true}, true
	}
	if _, isArray := unwrappedType(oldType); isArray {
		return Rounding{}, false
	}
	pair, ok := elementSpecs(oldType, newType)
	if !ok || pair.old.kind != "decimal" {
		return Rounding{}, false
	}
	old, oldOK := numericOf(pair.oldRaw, pair.old, &e)
	updated, newOK := numericOf(pair.newRaw, pair.updated, &e)
	if !oldOK || !newOK {
		return Rounding{}, false
	}
	switch {
	case updated.kind == numericDecimal && pair.updated.kind == "decimal":
		return Rounding{}, fewerScaleDigits(old.decimal, updated.decimal)
	case updated.kind == numericInteger:
		return Rounding{}, fewerScaleDigits(old.decimal, integerScale)
	default:
		return Rounding{}, false
	}
}

// LossKind is what a type change takes from a value it converts without an
// error.
type LossKind int

const (
	// LossFraction is fewer digits after the point: a decimal with a lower
	// scale or under an integer, a temporal type with a lower fractional-second
	// precision, or an interval that ends at a coarser field ([Engine.Rounds]).
	LossFraction LossKind = iota + 1
	// LossSignificantDigits is fewer significant digits: a decimal, an integer
	// or a floating-point number under a floating-point type whose mantissa
	// cannot hold every value of the type the column holds.
	LossSignificantDigits
	// LossTimeOfDay is a zone-free timestamp or datetime under a date, which
	// keeps the day and removes the time of day.
	LossTimeOfDay
	// LossTimeZone is a time zone or offset removed ([DropsTimeZone]).
	LossTimeZone
	// LossFixedPoint is a floating-point number under a decimal or an
	// integer, which keeps a fixed number of digits after the point. A float
	// holds values no such scale keeps, such as 0.1234567890123 under
	// numeric(20,9) or 1.5 under an integer, so whether a value changes
	// depends on the value rather than on the two types.
	LossFixedPoint
	// LossRange is a value outside the range of the new type, which the
	// server stores as another value: an integer under a fixed-width integer
	// of fewer values or of the other sign ([Engine.Narrows]), which
	// ClickHouse wraps, and a number under a boolean BIT
	// ([Engine.BitStoresBoolean]), which stores every value other than 0 as
	// 1.
	LossRange
	// LossDate is a timestamp, a datetime or a date under a time of day, which
	// removes the date from every value.
	LossDate
)

// Loss is a column type change that changes a value the column holds without an
// error, of a kind a scan of the rows can read: see [Engine.Loses].
type Loss struct {
	// Temporal reports a temporal type. False reports a number: a decimal under
	// a decimal, an integer or a floating-point type, or an integer or a
	// floating-point number under a floating-point type.
	Temporal bool
	// Kind is what the change takes from a value.
	Kind LossKind
	// Array reports an array whose elements change by Kind. Both types are
	// arrays: an array under its element type, or the reverse, is not a
	// change of this sort.
	Array bool
	// Composite is the name, in lower case, of the outermost Map, Tuple or
	// Variant the changed values sit in, and empty where they sit in none.
	// Both types are that composite, with as many elements, and an element of
	// one changes by Kind under the element of the other at its position.
	Composite string
}

// Loses reports whether converting a column of oldType to newType changes a value
// it holds without an error, as this engine reads the two types, and what it
// takes from the value: digits after the point ([Engine.Rounds]), significant
// digits, the time of day, the date, a time zone or offset ([DropsTimeZone]),
// the digits a fixed scale has no room for under a floating-point type, or a
// value outside the range of the new type ([LossRange]). A change
// that removes a zone is that kind whatever else it removes, so a timestamptz
// under a date is a removed zone. An array is read by its elements, where both
// types are arrays to the same depth: Array(Array(Decimal(8, 3))) under
// Array(Array(Decimal(8, 1))) loses what its innermost elements lose. A
// ClickHouse Map, Tuple or Variant is read element by element too, where both
// types are the same composite with as many elements: Map(String, Decimal(8,
// 3)) under Map(String, Decimal(8, 1)) loses what its values lose.
//
// It is the one recognition of such a change. The comparison records what it
// answers, a saved plan's record is held to it, and a saved plan's statements
// are read through it, so a change is classified the same way when it is
// planned, saved and run.
func (e Engine) Loses(oldType, newType string) (Loss, bool) {
	array := false
	for {
		oldElement, oldArray := arrayElementOf(oldType)
		newElement, newArray := arrayElementOf(newType)
		if oldArray != newArray {
			return Loss{}, false
		}
		if !oldArray {
			break
		}
		array = true
		oldType, newType = oldElement, newElement
	}
	loss, loses, composite := e.losesComposite(oldType, newType)
	if !composite {
		loss, loses = e.losesElement(oldType, newType)
	}
	if !loses {
		return Loss{}, false
	}
	loss.Array = loss.Array || array
	return loss, true
}

// losesComposite reads two types as a ClickHouse composite, element by
// element, and reports whether oldType is one. Two composites of different
// names or element counts change no value by a kind this package reads: the
// server converts neither to the other, or converts by a rule of its own.
func (e Engine) losesComposite(oldType, newType string) (loss Loss, loses, composite bool) {
	name, oldElements, ok := compositeOf(oldType)
	if !ok {
		return Loss{}, false, false
	}
	newName, newElements, newOK := compositeOf(newType)
	if !newOK || newName != name || len(newElements) != len(oldElements) {
		return Loss{}, false, true
	}
	for i := range oldElements {
		if loss, loses := e.Loses(oldElements[i], newElements[i]); loses {
			loss.Composite = name
			return loss, true, true
		}
	}
	return Loss{}, false, true
}

func (e Engine) losesElement(oldType, newType string) (Loss, bool) {
	if DropsTimeZone(oldType, newType) {
		return Loss{Temporal: true, Kind: LossTimeZone}, true
	}
	if rounding, rounds := e.Rounds(oldType, newType); rounds {
		return Loss{Temporal: rounding.Temporal, Kind: LossFraction}, true
	}
	if dropsTimeOfDay(oldType, newType) {
		return Loss{Temporal: true, Kind: LossTimeOfDay}, true
	}
	if dropsDate(oldType, newType) {
		return Loss{Temporal: true, Kind: LossDate}, true
	}
	if e.outOfRange(oldType, newType) {
		return Loss{Kind: LossRange}, true
	}
	if e.fewerSignificantDigits(oldType, newType) {
		return Loss{Kind: LossSignificantDigits}, true
	}
	if e.floatUnderFixedPoint(oldType, newType) {
		return Loss{Kind: LossFixedPoint}, true
	}
	return Loss{}, false
}

// arrayElementOf is the element type of an array spelled with brackets or as
// ClickHouse's Array, and raw itself for any other type.
func arrayElementOf(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if hasWrapper(trimmed, "array(") {
		return strings.TrimSpace(trimmed[len("array(") : len(trimmed)-1]), true
	}
	return normalize.ArrayElement(trimmed)
}

// dropsTimeOfDay reports a zone-free timestamp or datetime under a date. Measured
// on PostgreSQL 19, CockroachDB 26.4, YugabyteDB 2026.1, MariaDB 12.3, SQL Server
// 2025 and ClickHouse 26.11, the conversion keeps the date of '2024-01-01
// 10:00:00.5' and drops the time without an error; MySQL 26.10 rounds the
// fraction first, so '2024-01-01 23:59:59.5' becomes 2024-01-02 with a note.
// ClickHouse stores '1969-12-31 23:59:59.999999' under Date as 2149-06-06.
func dropsTimeOfDay(oldType, newType string) bool {
	old, oldOK := parseTemporal(oldType)
	updated, newOK := parseTemporal(newType)
	return oldOK && newOK && !old.array && !updated.array && old.family == familyDateTime &&
		updated.family == familyDate && !old.holdsTimeZone()
}

// dropsDate reports a timestamp, a datetime or a date under a time of day,
// with or without a zone. Measured on PostgreSQL 19 (time(6)), MySQL 26.10
// and MariaDB 12.3 (TIME(6)), SQL Server 2025 (time(7)) and ClickHouse 26.11
// (Time64(3)), the conversion keeps '10:00:00.5' of '2024-01-01 10:00:00.5'
// without an error, and MySQL and MariaDB store a date as 00:00:00 under
// TIME. PostgreSQL and SQL Server refuse a date under a time.
func dropsDate(oldType, newType string) bool {
	old, oldOK := parseTemporal(oldType)
	updated, newOK := parseTemporal(newType)
	return oldOK && newOK && !old.array && !updated.array &&
		(old.family == familyDateTime || old.family == familyDate) && updated.family == familyTime
}

// outOfRange reports an integer under a fixed-width integer that does not
// hold every value of the integer's type, and a number under a BIT that holds
// a boolean. Measured on ClickHouse 26.11, MODIFY COLUMN stores 300 as 44
// under Int8 without an error, and on SQL Server 2025 ALTER COLUMN stores 5
// as 1 under bit. The other engines refuse an integer out of range with an
// error, so a narrowing of their integers is no change of this kind.
func (e Engine) outOfRange(oldType, newType string) bool {
	if oldInt, newInt, ok := fixedWidthIntegers(oldType, newType); ok {
		return fixedWidthNarrows(oldInt, newInt)
	}
	if !e.BitStoresBoolean {
		return false
	}
	pair, ok := elementSpecs(oldType, newType)
	if !ok || pair.updated.name != "bit" || !pair.updated.bare() {
		return false
	}
	_, number := numericOf(pair.oldRaw, pair.old, &e)
	return number
}

// fewerSignificantDigits reports a number under a floating-point type whose
// mantissa cannot hold every value of the number's type, as [Engine.Narrows]
// reads the two: a decimal of more digits than the mantissa keeps exactly, an
// integer wider than the mantissa, or a wider floating-point type. Measured on
// PostgreSQL 19, 1234567890.123456789 reads 1234567890.1234567 under double
// precision and 16777217 reads 1.6777216e+07 under real, on MySQL 26.10 and
// SQL Server 2025 as well, each without an error.
func (e Engine) fewerSignificantDigits(oldType, newType string) bool {
	pair, ok := elementSpecs(oldType, newType)
	if !ok {
		return false
	}
	old, oldOK := numericOf(pair.oldRaw, pair.old, &e)
	updated, newOK := numericOf(pair.newRaw, pair.updated, &e)
	return oldOK && newOK && updated.kind == numericFloat && numericNarrows(old, updated)
}

// floatUnderFixedPoint reports a floating-point type under a decimal or an
// integer. Measured on PostgreSQL 19, 0.1234567890123 reads 0.123456789 under
// numeric(20,9), 1.5 and 2.5 both read 2 under integer, and a real 2.75 reads
// 2.8 under numeric(6,1), each without an error. MySQL's FLOAT(10,2) reads as
// the decimal its digits describe and is left out: CAST has no spelling for it.
func (e Engine) floatUnderFixedPoint(oldType, newType string) bool {
	pair, ok := elementSpecs(oldType, newType)
	if !ok {
		return false
	}
	old, oldOK := numericOf(pair.oldRaw, pair.old, &e)
	updated, newOK := numericOf(pair.newRaw, pair.updated, &e)
	fixed := updated.kind == numericInteger || (updated.kind == numericDecimal && pair.updated.kind == "decimal")
	return oldOK && newOK && old.kind == numericFloat && fixed
}
