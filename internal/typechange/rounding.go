package typechange

import (
	"slices"
	"strings"

	"ptah.run/internal/normalize"
	"ptah.run/internal/sqlservertype"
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
// either, except a bare decimal the column holds on an engine no descriptor
// describes, which may hold any fraction ([heldNumericOf]); and neither is an
// array: what the question is asked of is a
// value, and an array holds several. [Engine.Loses] reads an array by its elements.
func (e Engine) Rounds(oldType, newType string) (Rounding, bool) {
	return e.rounds(e.Reading(oldType), e.Reading(newType))
}

// rounds is [Engine.Rounds] for two types already read ([Engine.Reading]).
func (e Engine) rounds(oldType, newType string) (Rounding, bool) {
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
	old, oldOK := heldNumericOf(pair.oldRaw, pair.old, &e)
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
	// ClickHouse wraps, a number under a boolean BIT
	// ([Engine.BitStoresBoolean]), which stores every value other than 0 as
	// 1, and a wide date, datetime or interval under a narrower one, which
	// ClickHouse wraps and YDB reads as NULL ([narrowsRange]).
	LossRange
	// LossDate is a timestamp, a datetime or a date under a time of day, which
	// removes the date from every value.
	LossDate
	// LossTimeAsNumber is a temporal or interval type under a number. The
	// server stores each value as a number of its own reckoning, such as
	// seconds since an epoch, days, or the digits of the date and time, and
	// rounds or cuts what the number has no room for, so whether a value
	// changes depends on the value, the engine and the number
	// ([Engine.Loses]).
	LossTimeAsNumber
	// LossNumberAsTime is a number under a temporal or interval type. The
	// server reads each number in its own reckoning, such as the digits of a
	// date and time, seconds since an epoch or days, and rounds or cuts what
	// the time does not keep ([Engine.Loses]).
	LossNumberAsTime
	// LossCharacters is a national character type under one that holds the
	// characters of a code page ([Engine.CodePageText]): nvarchar under
	// varchar on SQL Server. Measured on SQL Server 2025, N'Привет Ω' is
	// stored as '?????? O' under varchar(20) of the default collation, with
	// no error.
	LossCharacters
	// LossTimeText is a datetime or smalldatetime under a char or varchar
	// type of an engine whose char and varchar hold a code page
	// ([Engine.CodePageText]): SQL Server writes the value with the month
	// name of the session's language, and the column holds the bytes of the
	// code page of the database's default collation
	// (sqlservertype.TextInSessionLanguage). Measured on SQL Server 2025 with
	// a Bulgarian login, varchar(25) of a UTF-8 collation keeps the first 16
	// of the 25 characters of 2020-09-01 12:34, and
	// SQL_Latin1_General_CP1_CI_AS keeps "?????????  1 2020 12:34PM", with no
	// error.
	LossTimeText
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
	// one changes by Kind under the element of the other it pairs with: the
	// element of its name in a named Tuple, and of its position otherwise.
	Composite string
}

// Loses reports whether converting a column of oldType to newType changes a value
// it holds without an error, as this engine reads the two types, and what it
// takes from the value: digits after the point ([Engine.Rounds]), significant
// digits, the time of day, the date, a time zone or offset ([DropsTimeZone]),
// the digits a fixed scale has no room for under a floating-point type, a
// value outside the range of the new type ([LossRange]), or what a number has
// no room for of a time it holds ([LossTimeAsNumber]). A change
// that removes a zone is that kind whatever else it removes, so a timestamptz
// under a date is a removed zone. An array is read by its elements, where both
// types are arrays to the same depth: Array(Array(Decimal(8, 3))) under
// Array(Array(Decimal(8, 1))) loses what its innermost elements lose. A
// ClickHouse Map, Tuple or Variant is read element by element too, where both
// types are the same composite with as many elements: Map(String, Decimal(8,
// 3)) under Map(String, Decimal(8, 1)) loses what its values lose. A named
// Tuple's elements pair by name, as the server converts them.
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
	oldType, newType = e.Reading(oldType), e.Reading(newType)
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
// element as [compositePairs] pairs them, and reports whether oldType is one.
// Two composites whose elements do not pair change no value by a kind this
// package reads: the server converts them by a rule of its own, which
// [Engine.Conversion] reads as unread where either type holds digits.
func (e Engine) losesComposite(oldType, newType string) (loss Loss, loses, composite bool) {
	pairing, composite := compositePairs(oldType, newType)
	if !composite || !pairing.paired {
		return Loss{}, false, composite
	}
	for _, pair := range pairing.pairs {
		if loss, loses := e.Loses(pair.old, pair.updated); loses {
			loss.Composite = pairing.name
			return loss, true, true
		}
	}
	return Loss{}, false, true
}

// memberPair is an element of an old composite and the element of the new
// one the server converts it to.
type memberPair struct {
	old, updated string
}

// pairing is how [compositePairs] pairs the elements of two composites.
type pairing struct {
	// name is the old composite's name, in lower case.
	name string
	// pairs are its elements, each with the new element it converts to.
	pairs []memberPair
	// paired is false where the server converts the elements by a rule this
	// package does not read, and pairs is then empty.
	paired bool
}

// compositePairs reads oldType as a ClickHouse composite and pairs its
// elements with those of newType as the server converts them. Two Tuples that
// both name their elements and share a name pair them by name, since
// ClickHouse converts such Tuples by name: measured on 26.11, MODIFY COLUMN and
// CAST both store (1.234, 5.6) of Tuple(a Decimal(8, 3), b Decimal(8, 1)) as
// (5.6, 1.2) under Tuple(b Decimal(8, 3), a Decimal(8, 1)). Any other two
// composites pair them by position, as the server converts Tuples where either
// names none or the two share no name: measured on 26.11, (7, 'x') of
// Tuple(a Int32, b String) stays (7, 'x') under Tuple(x Int32, y String), and
// under Tuple(Int64, String). paired is false where the server converts by a
// rule this package does not read: a composite of another name or none, a
// different number of elements, or Tuples paired by name whose names differ,
// where the server drops an element the new type does not name and gives one
// the old type lacks its default, so Tuple(a Decimal(8, 3)) under
// Tuple(a Decimal(8, 1), b String) stores (1.234) as 1.2 and an empty string.
// The second result is false where oldType is no composite.
func compositePairs(oldType, newType string) (pairing, bool) {
	oldName, oldElements, ok := Composite(oldType)
	if !ok {
		return pairing{}, false
	}
	unpaired := pairing{name: strings.ToLower(oldName)}
	newName, newElements, newOK := Composite(newType)
	if !newOK || !strings.EqualFold(newName, oldName) || len(newElements) != len(oldElements) {
		return unpaired, true
	}
	if unpaired.name != "tuple" || !allNamed(oldElements) || !allNamed(newElements) || !sharesName(oldElements, newElements) {
		positional := pairing{name: unpaired.name, paired: true}
		for i := range oldElements {
			positional.pairs = append(positional.pairs, memberPair{old: oldElements[i].Type, updated: newElements[i].Type})
		}
		return positional, true
	}
	named := pairing{name: unpaired.name, paired: true}
	for _, element := range oldElements {
		i := slices.IndexFunc(newElements, func(updated Element) bool { return updated.Name == element.Name })
		if i < 0 {
			return unpaired, true
		}
		named.pairs = append(named.pairs, memberPair{old: element.Type, updated: newElements[i].Type})
	}
	return named, true
}

// sharesName reports whether an element of old carries the name of an element
// of updated.
func sharesName(old, updated []Element) bool {
	return slices.ContainsFunc(old, func(element Element) bool {
		return slices.ContainsFunc(updated, func(other Element) bool { return other.Name == element.Name })
	})
}

// allNamed reports whether every element carries a name.
func allNamed(elements []Element) bool {
	return !slices.ContainsFunc(elements, func(element Element) bool { return element.Name == "" })
}

// The reasons [UnreadReason] names.
const (
	unpairedTuples  = "the server converts Tuples whose element names do not match by a rule Ptah does not read"
	signedUInt256   = "a negative value stored under UInt256 reads back as itself, so no condition can count it"
	declaredDigits  = "MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) round a value on every write, and no CAST reads them"
	timeAndFraction = "a time and a float or a decimal, which no condition the provider states can read back"
	parsedText      = "the server parses text into a number or a time and rounds or cuts the digits the new type " +
		"does not keep, which no type of the column states"
	parsedDocument = "the server stores the JSON document it parses without its null values, and without the " +
		"paths the type's arguments skip"
	noUnreadReason = ""
)

// convertsUnread reports two types whose values the server converts by a rule
// this package does not read, or that no condition can read ([unreadShape]).
func convertsUnread(oldType, newType string) bool {
	return unreadShape(oldType, newType) != noUnreadReason
}

// UnreadReason names why [Engine.Conversion] answers a conversion from held to
// declared unread, where the reason is the shape of the two types: ClickHouse
// Tuples whose elements do not pair, a signed integer under UInt256, a MySQL
// float of digits declared, text or bytes under a type that holds numbers or
// times, or a value under a JSON type that drops part of it. It is empty for any other
// conversion, such as one from or to a type the dialect does not know.
func (e Engine) UnreadReason(held, declared string) string {
	if reason := unreadShape(held, declared); reason != noUnreadReason {
		return reason
	}
	if _, digits := digitFloatOf(declared); digits && !digitFloatHolds(held, declared) {
		return declaredDigits
	}
	if e.losesDocument(held, declared) {
		return parsedDocument
	}
	if e.parsesText(held, declared) {
		return parsedText
	}
	if e.unreadTimeAndFraction(held, declared) {
		return timeAndFraction
	}
	return noUnreadReason
}

// unreadShape names two types whose values the server converts by a rule this
// package does not read, or that no condition can read: two composites, at one
// depth of arrays, the old one a Tuple whose elements do not pair
// ([compositePairs]), or whose paired elements are such types in turn; and a
// signed integer under UInt256 ([signedUnderUInt256]). A Variant of other
// members is not one: the server keeps each value under the member of its
// type, or refuses it. It is empty for any other two types.
func unreadShape(oldType, newType string) string {
	for {
		oldElement, oldArray := arrayElementOf(oldType)
		newElement, newArray := arrayElementOf(newType)
		if oldArray != newArray {
			return noUnreadReason
		}
		if !oldArray {
			break
		}
		oldType, newType = oldElement, newElement
	}
	if signedUnderUInt256(oldType, newType) {
		return signedUInt256
	}
	if _, _, newComposite := Composite(newType); !newComposite {
		return noUnreadReason
	}
	paired, composite := compositePairs(oldType, newType)
	if !composite || !paired.paired {
		if composite && paired.name == "tuple" {
			return unpairedTuples
		}
		return noUnreadReason
	}
	for _, pair := range paired.pairs {
		if reason := unreadShape(pair.old, pair.updated); reason != noUnreadReason {
			return reason
		}
	}
	return noUnreadReason
}

// signedUnderUInt256 reports a signed ClickHouse integer under UInt256, which
// the round trip cannot read: the integer is read back as an Int256, and a
// negative value stored as a UInt256 reads back as the same negative value.
// Measured on 26.11, MODIFY COLUMN stores -1 of an Int256 as 2^256 - 1 under
// UInt256 without an error, and CAST(CAST(-1 AS UInt256) AS Int256) is -1.
func signedUnderUInt256(oldType, newType string) bool {
	oldInt, newInt, ok := fixedWidthIntegers(oldType, newType)
	return ok && !oldInt.unsigned && newInt.unsigned && newInt.bits == 256
}

func (e Engine) losesElement(oldType, newType string) (Loss, bool) {
	if DropsTimeZone(oldType, newType) {
		return Loss{Temporal: true, Kind: LossTimeZone}, true
	}
	if rounding, rounds := e.rounds(oldType, newType); rounds {
		return Loss{Temporal: rounding.Temporal, Kind: LossFraction}, true
	}
	if dropsTimeOfDay(oldType, newType) {
		return Loss{Temporal: true, Kind: LossTimeOfDay}, true
	}
	if dropsDate(oldType, newType) {
		return Loss{Temporal: true, Kind: LossDate}, true
	}
	if narrowsRange(oldType, newType) {
		return Loss{Temporal: true, Kind: LossRange}, true
	}
	if e.timeAsNumber(oldType, newType) {
		return Loss{Temporal: true, Kind: LossTimeAsNumber}, true
	}
	if e.numberAsTime(oldType, newType) {
		return Loss{Temporal: true, Kind: LossNumberAsTime}, true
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
	if e.CodePageText && underCodePage(oldType, newType) {
		return Loss{Kind: LossCharacters}, true
	}
	if e.CodePageText && sqlservertype.TextInSessionLanguage(oldType, newType) {
		return Loss{Kind: LossTimeText}, true
	}
	return Loss{}, false
}

// underCodePage reports a national character type, nchar, nvarchar or ntext,
// under a character type without the national prefix.
func underCodePage(oldType, newType string) bool {
	national := func(name string) bool { return name == "nchar" || name == "nvarchar" || name == "ntext" }
	codePage := func(name string) bool {
		return name == "char" || name == "character" || name == "varchar" || name == "text"
	}
	old, updated := parseSpec(oldType), parseSpec(newType)
	return national(old.name) && codePage(updated.name)
}

// arrayElementOf is the element type of an array spelled with brackets or as
// ClickHouse's Array, the Tuple of ClickHouse's Nested ([nestedElement]), and
// raw itself for any other type.
func arrayElementOf(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if hasWrapper(trimmed, "array(") {
		return strings.TrimSpace(trimmed[len("array(") : len(trimmed)-1]), true
	}
	if hasWrapper(trimmed, "nested(") {
		return nestedElement(trimmed), true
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

// timeAsNumber reports a temporal or interval type under a number whose size
// the spelling or the engine states, on an engine that converts one in place
// ([Engine.ConvertsTimeToNumber]), and an integer on an engine no descriptor
// describes ([Engine.Undescribed]), where nothing says it refuses. Each engine
// that converts one stores a number of its own reckoning and rounds or cuts it
// without an error, so only the value says whether it survives. Measured on
// MySQL 26.10 and MariaDB 12.3, MODIFY stores a DATETIME(6) of 2024-01-01
// 10:00:01.123456 as 20240101100001.125 under DOUBLE and 20240101100001 under
// BIGINT, and a DATE of 2024-01-01 as 20240100 under FLOAT. Measured on
// ClickHouse 26.11, MODIFY COLUMN stores a DateTime of 2024-01-01 10:00:01 as
// 1704103168 under Float32, which it prints as 1704103200, and CAST reads a
// DateTime64(6) as whole seconds under Int64. The same server keeps a DateTime
// under Float64 and a Date under Float32, which the rows show. PostgreSQL 19
// and SQL Server 2025 convert no time to a number in place, and refuse the
// ALTER. Measured on YDB 26.2.1.14, CAST takes a Datetime to an Int64 and back
// and reads 1704103201 as itself, but takes no Float, Double or Decimal back to
// a time ([Engine.unreadTimeAndFraction]). [Engine.Loses] reads an array's
// element, so neither type is an array here.
func (e Engine) timeAsNumber(oldType, newType string) bool {
	if _, temporal := parseTemporal(oldType); !temporal {
		return false
	}
	return e.convertsNumber(newType, e.ConvertsTimeToNumber)
}

// numberAsTime reports a number under a temporal or interval type, on an
// engine that converts one in place ([Engine.ConvertsNumberToTime]) to that
// type ([Engine.NumberTimeTypes]), and an integer on an engine no descriptor
// describes. The server reads the number in its own reckoning and rounds or
// cuts what the time does not keep. Measured on MySQL 26.10, MODIFY stores
// 20240101100001.625 under DATETIME as 10:00:02, and MariaDB 12.3 as
// 10:00:01; MariaDB stores 20240101 of a FLOAT, which holds 20240100, as
// 2024-01-00 under DATE, and both refuse a number that is no date in a strict
// sql_mode. ClickHouse 26.11 reads a number as seconds since 1970 under
// DateTime and cuts the fraction. SQL Server 2025 reads one as days since 1900
// under datetime, storing 1.0000001 as 00:00:00.010, and under smalldatetime,
// which rounds to the minute; it refuses the ALTER to datetime2, date and
// time. PostgreSQL 19 converts no number to a time in place.
func (e Engine) numberAsTime(oldType, newType string) bool {
	updated, temporal := parseTemporal(newType)
	if !temporal {
		return false
	}
	converts := e.ConvertsNumberToTime && (len(e.NumberTimeTypes) == 0 || slices.Contains(e.NumberTimeTypes, updated.name))
	return e.convertsNumber(oldType, converts)
}

// convertsNumber reports whether typ is a number a conversion with a time
// rounds: any number whose size is stated where converts says the engine
// converts one, and an integer on an engine no descriptor describes, whose
// round trip the server can read back.
func (e Engine) convertsNumber(typ string, converts bool) bool {
	raw, _ := unwrappedType(typ)
	number, ok := numericOf(raw, parseSpec(raw), &e)
	switch {
	case !ok:
		return false
	case e.Undescribed:
		return number.kind == numericInteger
	default:
		return converts
	}
}

// unreadTimeAndFraction reports, on an engine no descriptor describes, a
// conversion between a temporal or interval type and a float or a decimal,
// read through the engine's readings. A provider states one round trip for
// every kind of change, and measured on YDB 26.2.1.14 it cannot read this one:
// CAST takes a Datetime to a Float but takes no Float, Double or Decimal to a
// time, and no time to a Decimal, so the condition fails before it reads a
// row.
func (e Engine) unreadTimeAndFraction(held, declared string) bool {
	if !e.Undescribed {
		return false
	}
	heldElement, _ := unwrappedType(e.Reading(held))
	declaredElement, _ := unwrappedType(e.Reading(declared))
	_, heldTime := parseTemporal(heldElement)
	_, declaredTime := parseTemporal(declaredElement)
	return heldTime && fractionalNumber(declaredElement) || declaredTime && fractionalNumber(heldElement)
}

// fractionalNumber reports a float or a decimal, sized or not.
func fractionalNumber(typ string) bool {
	s := parseSpec(typ)
	return s.kind == "decimal" || floatOfDigits(s) || slices.Contains(floatNames, s.name)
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
	old, oldOK := heldNumericOf(pair.oldRaw, pair.old, &e)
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
